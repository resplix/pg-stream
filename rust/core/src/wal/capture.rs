//! Experimental durable capture of a single PostgreSQL physical WAL timeline.

use std::{
    fs,
    io::{self, Read, Write},
    path::Path,
    time::Duration,
};

use pg_walstream::{CancellationToken, Lsn, connection::PgReplicationConnection, types::parse_lsn};
use serde::{Deserialize, Serialize};
use tracing::warn;
use wal_rs::{
    AppendOutcome, Writer,
    sentinel::{ShutdownSignals, StorageProbe},
};

const SLOW_SYNC_THRESHOLD: Duration = Duration::from_millis(250);

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

const FORMAT: &str = "pg-stream-physical-v1";

#[derive(Debug, Serialize, Deserialize)]
struct Origin {
    format: String,
    system_id: String,
    timeline: u32,
    slot: String,
    start: u64,
}

/// Captures native WAL into a local journal. Supply an initial LSN for a new
/// journal, or pass `None` to resume from its last confirmed byte.
pub async fn capture_physical_wal(
    source: &str,
    slot: &str,
    state_dir: &Path,
    start: Option<u64>,
    until: Option<u64>,
) -> Result<Lsn> {
    capture(source, slot, state_dir, start, until, None).await
}

#[derive(Clone)]
pub(super) struct CaptureProgress {
    pub system_id: String,
    pub timeline: u32,
    pub durable_end: u64,
}

pub(super) struct CaptureControl {
    pub progress: tokio::sync::watch::Sender<Option<CaptureProgress>>,
    pub stop: CancellationToken,
    pub segment_size: u64,
}

pub(super) async fn capture(
    source: &str,
    slot: &str,
    state_dir: &Path,
    start: Option<u64>,
    until: Option<u64>,
    control: Option<CaptureControl>,
) -> Result<Lsn> {
    if slot.is_empty() {
        return Err(invalid("a physical replication slot is required").into());
    }
    if start.is_none() && !state_dir.is_dir() {
        return Err(invalid("resume requires an existing state directory").into());
    }

    let dsn = if source.contains("://") {
        let separator = if source.contains('?') { '&' } else { '?' };
        format!("{source}{separator}replication=true")
    } else {
        format!("{source} replication=true")
    };
    let mut connection = PgReplicationConnection::connect_async(&dsn).await?;
    let identity = connection.identify_system_async().await?;
    let system_id = identity
        .get_value(0, 0)
        .ok_or_else(|| invalid("missing system ID"))?;
    let timeline: u32 = identity
        .get_value(0, 1)
        .ok_or_else(|| invalid("missing timeline"))?
        .parse()?;
    let server_end = parse_lsn(
        &identity
            .get_value(0, 2)
            .ok_or_else(|| invalid("missing server LSN"))?,
    )?;

    if let Some(job) = &control {
        let setting = connection.exec_async("SHOW wal_segment_size").await?;
        let configured = setting
            .get_value(0, 0)
            .ok_or_else(|| invalid("missing source WAL segment size"))?;
        if parse_segment_size(&configured)? != job.segment_size {
            return Err(invalid("requested segment size differs from the WAL source").into());
        }
    }

    let mut journal = Writer::open(state_dir)?;
    let shutdown = match ShutdownSignals::install() {
        Ok(signals) => {
            journal.watch_shutdown(signals);
            Some(signals)
        }
        Err(error) => {
            warn!(error = %error, "could not install Sentinel shutdown signal handler");
            None
        }
    };
    let (previous, mut chunk_index) = recover_head(
        &mut journal,
        start.is_none(),
        &system_id,
        timeline,
        slot,
        server_end,
    )?;
    let mut next = match (start, previous) {
        (Some(_), Some(_)) => return Err(invalid("state already exists; use --resume").into()),
        (None, None) => return Err(invalid("state has no durable physical capture header").into()),
        (None, Some((origin, next))) => {
            validate_origin(&origin, &system_id, timeline, slot)?;
            next
        }
        (Some(start), None) => {
            validate_limits(start, server_end, until)?;
            let origin = Origin {
                format: FORMAT.into(),
                system_id: system_id.clone(),
                timeline,
                slot: slot.into(),
                start,
            };
            commit(&mut journal, serde_json::to_vec(&origin)?)?;
            start
        }
    };
    validate_limits(next, server_end, until)?;
    if until == Some(next) {
        return Ok(Lsn::from(next));
    }

    connection.start_physical_replication(Some(slot), next, Some(timeline))?;
    let cancel = control
        .as_ref()
        .map(|job| job.stop.clone())
        .unwrap_or_default();
    let mut progress = CaptureProgress {
        system_id,
        timeline,
        durable_end: next,
    };
    if let Some(job) = &control {
        job.progress.send_replace(Some(progress.clone()));
    }
    loop {
        if let Some(signal) = shutdown.and_then(|signals| signals.received()) {
            warn!(signal = ?signal, "shutdown requested; stopping physical WAL capture cleanly");
            return Ok(Lsn::from(next));
        }
        let message = match connection.get_copy_data_async(&cancel).await {
            Ok(message) => message,
            Err(_) if cancel.is_cancelled() => return Ok(Lsn::from(next)),
            Err(error) => return Err(error.into()),
        };
        match message.first() {
            Some(b'w') if message.len() >= 25 => {
                let offset = read_u64(&message[1..9])?;
                let payload = &message[25..];
                if payload.is_empty() {
                    continue;
                }
                next = persist_chunk(
                    &mut journal,
                    &mut chunk_index,
                    next,
                    offset,
                    payload,
                    until,
                )?;
                // The sender's advertised WAL end can be ahead of this message.
                // Application replay into a standby is outside this receiver.
                connection
                    .send_standby_status_update(next, next, 0, false)
                    .await?;
                if let Some(job) = &control {
                    progress.durable_end = next;
                    job.progress.send_replace(Some(progress.clone()));
                }
                if until == Some(next) {
                    return Ok(Lsn::from(next));
                }
            }
            Some(b'k') => {
                let keepalive = pg_walstream::parse_keepalive_message(&message)?;
                if keepalive.reply_requested {
                    connection
                        .send_standby_status_update(next, next, 0, false)
                        .await?;
                }
            }
            _ => return Err(invalid("unexpected physical replication message").into()),
        }
    }
}

/// Writes a segment-aligned range of durable capture bytes as a PostgreSQL archive.
/// The output directory is published only after every segment has been written.
pub fn export_physical_wal(
    state_dir: &Path,
    output_dir: &Path,
    segment_size: u64,
    start: u64,
    end: u64,
) -> Result<u64> {
    if !(1 << 20..=1 << 30).contains(&segment_size) || !segment_size.is_power_of_two() {
        return Err(invalid("segment size must be a power of two from 1 MiB to 1 GiB").into());
    }
    if start >= end || !start.is_multiple_of(segment_size) || !end.is_multiple_of(segment_size) {
        return Err(invalid("export requires an increasing segment-aligned LSN range").into());
    }
    if output_dir.symlink_metadata().is_ok() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "archive output already exists",
        )
        .into());
    }
    // Open only an existing journal; Writer holds the lock while we replay it.
    wal_rs::Manifest::open(state_dir.join("MANIFEST"))?;
    let journal = Writer::open(state_dir)?;
    let (head, _, _) = read_head(&journal)?;
    let (origin, durable_end) =
        head.ok_or_else(|| invalid("journal has no durable capture header"))?;
    if start < origin.start || end > durable_end {
        return Err(invalid("export range is outside the durable WAL capture").into());
    }

    let parent = output_dir
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let staging = tempfile::tempdir_in(parent)?;
    let mut segment = None;
    walk_segments(
        &journal,
        start,
        end,
        segment_size,
        |position, bytes, last| {
            if position.is_multiple_of(segment_size) {
                let name = segment_name(origin.timeline, position, segment_size);
                segment = Some(fs::File::create_new(staging.path().join(name))?);
            }
            let file = segment
                .as_mut()
                .ok_or_else(|| invalid("archive segment is missing"))?;
            file.write_all(bytes)?;
            if last {
                file.sync_all()?;
                segment = None;
            }
            Ok(())
        },
    )?;
    #[cfg(unix)]
    fs::File::open(staging.path())?.sync_all()?;
    fs::rename(staging.path(), output_dir)?;
    #[cfg(unix)]
    fs::File::open(parent)?.sync_all()?;
    Ok((end - start) / segment_size)
}

pub(super) fn verify_physical_wal_archive(
    state_dir: &Path,
    archive: &Path,
    timeline: u32,
    segment_size: u64,
    start: u64,
    end: u64,
) -> Result<()> {
    if start >= end || !start.is_multiple_of(segment_size) || !end.is_multiple_of(segment_size) {
        return Err(invalid("invalid backup WAL archive range").into());
    }
    wal_rs::Manifest::open(state_dir.join("MANIFEST"))?;
    let journal = Writer::open(state_dir)?;
    let (head, _, _) = read_head(&journal)?;
    let (origin, durable_end) =
        head.ok_or_else(|| invalid("journal has no durable capture header"))?;
    if origin.timeline != timeline || start < origin.start || end > durable_end {
        return Err(invalid("archive range does not match the durable WAL capture").into());
    }
    let mut file = None;
    let mut actual = Vec::new();
    let mut name = String::new();
    walk_segments(
        &journal,
        start,
        end,
        segment_size,
        |position, expected, _| {
            if position.is_multiple_of(segment_size) {
                name = segment_name(timeline, position, segment_size);
                let path = archive.join(&name);
                let metadata = path.symlink_metadata()?;
                if !metadata.is_file() || metadata.len() != segment_size {
                    return Err(invalid("incomplete WAL archive segment").into());
                }
                file = Some(fs::File::open(path)?);
            }
            actual.resize(expected.len(), 0);
            file.as_mut()
                .ok_or_else(|| invalid("archive segment is missing"))?
                .read_exact(&mut actual)?;
            if actual != expected {
                return Err(io::Error::other(format!(
                    "WAL archive segment {name} differs from the durable journal"
                ))
                .into());
            }
            Ok(())
        },
    )
}

fn walk_segments(
    journal: &Writer,
    start: u64,
    end: u64,
    segment_size: u64,
    mut visit: impl FnMut(u64, &[u8], bool) -> Result<()>,
) -> Result<()> {
    let mut next = start;
    for frame in journal.replay().skip(1) {
        let frame = frame?;
        let (offset, payload) = unpack(&frame.payload)?;
        let frame_end = end_offset(offset, payload.len())?;
        if frame_end <= next {
            continue;
        }
        let first = usize::try_from(next - offset)?;
        let last = usize::try_from(frame_end.min(end) - offset)?;
        let mut bytes = &payload[first..last];
        while !bytes.is_empty() {
            let length = bytes
                .len()
                .min(usize::try_from(segment_size - next % segment_size)?);
            let after = next + length as u64;
            visit(next, &bytes[..length], after.is_multiple_of(segment_size))?;
            next = after;
            bytes = &bytes[length..];
        }
        if next == end {
            return Ok(());
        }
    }
    Err(invalid("durable WAL export ended before the requested LSN").into())
}

fn segment_name(timeline: u32, offset: u64, segment_size: u64) -> String {
    let log_id = offset >> 32;
    let segment_id = (offset & u32::MAX as u64) / segment_size;
    format!("{timeline:08X}{log_id:08X}{segment_id:08X}")
}

fn recover_head(
    journal: &mut Writer,
    resume: bool,
    system_id: &str,
    timeline: u32,
    slot: &str,
    server_end: u64,
) -> Result<(Option<(Origin, u64)>, Vec<(u64, u64, u64)>)> {
    let (mut head, durable_records, mut index) = read_head(journal)?;
    let complete_records = journal.next_sequence_id();
    if complete_records > durable_records {
        if !resume || complete_records - durable_records != 1 {
            return Err(invalid(
                "unexpected pending capture records; reopen the journal with --resume",
            )
            .into());
        }
        if let Some((origin, _)) = &head {
            validate_origin(origin, system_id, timeline, slot)?;
        }
        // Capture appends one validated frame at a time. If its complete,
        // checksum-valid frame survived, confirm it before starting the source
        // session. No source feedback can refer to it until this sync succeeds.
        sync(journal)?;
        (head, _, index) = read_head(journal)?;
        if let Some((origin, next)) = &head {
            validate_origin(origin, system_id, timeline, slot)?;
            validate_limits(*next, server_end, None)?;
        }
    }
    Ok((head, index))
}

fn validate_origin(origin: &Origin, system_id: &str, timeline: u32, slot: &str) -> Result<()> {
    if origin.system_id != system_id || origin.timeline != timeline || origin.slot != slot {
        return Err(invalid("source system, timeline, or slot does not match the journal").into());
    }
    Ok(())
}

fn read_head(journal: &Writer) -> Result<(Option<(Origin, u64)>, u64, Vec<(u64, u64, u64)>)> {
    let mut records = journal.replay();
    let Some(first) = records.next().transpose()? else {
        return Ok((None, 0, Vec::new()));
    };
    let origin: Origin = serde_json::from_slice(&first.payload)?;
    if origin.format != FORMAT {
        return Err(invalid("unrecognized physical capture journal format").into());
    }
    let mut next = origin.start;
    let mut count = 1;
    let mut index = Vec::new();
    for record in records {
        let record = record?;
        let (offset, payload) = unpack(&record.payload)?;
        if offset != next {
            return Err(invalid("noncontiguous WAL in journal").into());
        }
        next = end_offset(offset, payload.len())?;
        index.push((record.sequence_id, offset, next));
        count += 1;
    }
    Ok((Some((origin, next)), count, index))
}

fn persist_chunk(
    journal: &mut Writer,
    index: &mut Vec<(u64, u64, u64)>,
    next: u64,
    offset: u64,
    bytes: &[u8],
    until: Option<u64>,
) -> Result<u64> {
    if offset > next {
        return Err(invalid("physical WAL stream is missing bytes").into());
    }
    let end = end_offset(offset, bytes.len())?;
    let overlap = next.min(end) - offset;
    let overlap = usize::try_from(overlap)?;
    if overlap != 0 {
        verify_overlap(journal, index, offset, &bytes[..overlap])?;
    }
    let limit = until.unwrap_or(end).min(end);
    if limit <= next {
        return Ok(next);
    }
    let length = usize::try_from(limit - offset)?;
    let seq = journal.next_sequence_id();
    let mut record = next.to_be_bytes().to_vec();
    record.extend_from_slice(&bytes[overlap..length]);
    append(journal, record)?;
    #[cfg(feature = "physical-chaos")]
    barrier("before_sync")?;
    sync(journal)?;
    index.push((seq, next, limit));
    #[cfg(feature = "physical-chaos")]
    barrier("before_feedback")?;
    Ok(limit)
}

fn verify_overlap(
    journal: &Writer,
    index: &[(u64, u64, u64)],
    offset: u64,
    bytes: &[u8],
) -> Result<()> {
    let end = end_offset(offset, bytes.len())?;
    let mut compared = offset;
    let pos = index.partition_point(|&(_, _, chunk_end)| chunk_end <= offset);
    let start_seq = index
        .get(pos)
        .map(|&(seq, _, _)| seq)
        .ok_or_else(|| invalid("physical WAL replay overlaps bytes outside the journal"))?;
    for record in journal.replay_from(start_seq)? {
        let record = record?;
        let (start, payload) = unpack(&record.payload)?;
        let record_end = end_offset(start, payload.len())?;
        if record_end <= compared {
            continue;
        }
        if start > compared {
            break;
        }
        let stop = record_end.min(end);
        let received = &bytes[usize::try_from(compared - offset)?..usize::try_from(stop - offset)?];
        let stored = &payload[usize::try_from(compared - start)?..usize::try_from(stop - start)?];
        if received != stored {
            return Err(invalid("physical WAL replay conflicts with persisted bytes").into());
        }
        compared = stop;
        if compared == end {
            return Ok(());
        }
    }
    Err(invalid("physical WAL replay overlaps bytes outside the journal").into())
}

fn commit(journal: &mut Writer, record: Vec<u8>) -> Result<()> {
    append(journal, record)?;
    sync(journal)
}

pub(super) fn append(journal: &mut Writer, record: Vec<u8>) -> Result<()> {
    let appended = journal.append(record)?;
    if !matches!(appended, AppendOutcome::WrittenNotSynced) {
        return Err(io::Error::other(format!("capture append failed: {appended:?}")).into());
    }
    Ok(())
}

pub(super) fn sync(journal: &mut Writer) -> Result<()> {
    let probe = StorageProbe::new(SLOW_SYNC_THRESHOLD);
    let observation = journal.sync_observed(&probe)?;
    if let Some(event) = observation.event {
        warn!(event = ?event, "physical WAL sync telemetry event");
    }
    if !matches!(observation.outcome, AppendOutcome::Durable) {
        return Err(
            io::Error::other(format!("capture sync failed: {:?}", observation.outcome)).into(),
        );
    }
    Ok(())
}

fn parse_segment_size(value: &str) -> Result<u64> {
    let split = value
        .find(|c: char| !c.is_ascii_digit())
        .ok_or_else(|| invalid("source WAL segment size has no unit"))?;
    let (number, unit) = value.split_at(split);
    let factor = match unit.trim() {
        "kB" => 1 << 10,
        "MB" => 1 << 20,
        "GB" => 1 << 30,
        _ => return Err(invalid("source WAL segment size has an unsupported unit").into()),
    };
    number
        .parse::<u64>()?
        .checked_mul(factor)
        .ok_or_else(|| invalid("source WAL segment size overflows").into())
}

fn validate_limits(start: u64, server_end: u64, until: Option<u64>) -> Result<()> {
    if start == 0 || start > server_end || until.is_some_and(|limit| limit < start) {
        return Err(invalid("capture requires a nonzero start LSN at or below server flush and at or below the stop LSN").into());
    }
    Ok(())
}

fn unpack(payload: &[u8]) -> Result<(u64, &[u8])> {
    if payload.len() <= 8 {
        return Err(invalid("incomplete physical WAL record").into());
    }
    Ok((read_u64(&payload[..8])?, &payload[8..]))
}

fn read_u64(bytes: &[u8]) -> Result<u64> {
    Ok(u64::from_be_bytes(bytes.try_into()?))
}

fn end_offset(offset: u64, size: usize) -> Result<u64> {
    offset
        .checked_add(u64::try_from(size)?)
        .ok_or_else(|| invalid("physical WAL offset overflow").into())
}

#[cfg(feature = "physical-chaos")]
#[doc(hidden)]
pub fn barrier(phase: &str) -> io::Result<()> {
    if std::env::var("PG_STREAM_CHAOS_BARRIER").as_deref() == Ok(phase) {
        let mut stdout = io::stdout().lock();
        writeln!(stdout, "barrier={phase}")?;
        stdout.flush()?;
        drop(stdout);
        // The supervisor kills this process while it is parked here.
        io::stdin().read_line(&mut String::new())?;
        return Err(io::Error::other(
            "physical chaos barrier released without a crash",
        ));
    }
    Ok(())
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resumes_a_complete_frame_left_pending_by_a_crash() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let mut journal = Writer::open(directory.path())?;
        let origin = Origin {
            format: FORMAT.into(),
            system_id: "42".into(),
            timeline: 1,
            slot: "capture".into(),
            start: 4096,
        };
        commit(&mut journal, serde_json::to_vec(&origin)?)?;
        persist_chunk(&mut journal, 4096, 4096, b"abc", None)?;
        let mut pending = 4099u64.to_be_bytes().to_vec();
        pending.extend_from_slice(b"def");
        assert!(matches!(
            journal.append(pending)?,
            AppendOutcome::WrittenNotSynced
        ));
        drop(journal);

        let mut journal = Writer::open(directory.path())?;
        let (head, count, mut index) = read_head(&journal)?;
        assert_eq!(head.unwrap().1, 4099);
        assert_eq!(count, 2);
        assert!(recover_head(&mut journal, true, "other", 1, "capture", 4102).is_err());
        assert_eq!(read_head(&journal)?.1, 2);
        let (_, next) = recover_head(&mut journal, true, "42", 1, "capture", 4102)?.0.unwrap();
        assert_eq!(next, 4102);
        assert!(persist_chunk(&mut journal, &mut index, next, 4101, b"X", None).is_err());
        assert!(persist_chunk(&mut journal, &mut index, next, 4103, b"g", None).is_err());
        assert_eq!(
            persist_chunk(&mut journal, &mut index, next, 4100, b"efghi", Some(4103))?,
            4103
        );
        assert_eq!(read_head(&journal)?.0.unwrap().1, 4103);
        Ok(())
    }
}
