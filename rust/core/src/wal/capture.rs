//! Experimental durable capture of a single PostgreSQL physical WAL timeline.

use std::{io, path::Path};

use pg_walstream::{CancellationToken, Lsn, connection::PgReplicationConnection, types::parse_lsn};
use serde::{Deserialize, Serialize};
use wal_rs::{AppendOutcome, Writer};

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

    let mut journal = Writer::open(state_dir)?;
    let previous = recover_head(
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
                system_id,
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
    let cancel = CancellationToken::new();
    loop {
        let message = connection.get_copy_data_async(&cancel).await?;
        match message.first() {
            Some(b'w') if message.len() >= 25 => {
                let offset = read_u64(&message[1..9])?;
                let payload = &message[25..];
                if payload.is_empty() {
                    continue;
                }
                next = persist_chunk(&mut journal, next, offset, payload, until)?;
                // The sender's advertised WAL end can be ahead of this message.
                // Application replay into a standby is outside this receiver.
                connection
                    .send_standby_status_update(next, next, 0, false)
                    .await?;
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

fn recover_head(
    journal: &mut Writer,
    resume: bool,
    system_id: &str,
    timeline: u32,
    slot: &str,
    server_end: u64,
) -> Result<Option<(Origin, u64)>> {
    let (mut head, durable_records) = read_head(journal)?;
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
        (head, _) = read_head(journal)?;
        if let Some((origin, next)) = &head {
            validate_origin(origin, system_id, timeline, slot)?;
            validate_limits(*next, server_end, None)?;
        }
    }
    Ok(head)
}

fn validate_origin(origin: &Origin, system_id: &str, timeline: u32, slot: &str) -> Result<()> {
    if origin.system_id != system_id || origin.timeline != timeline || origin.slot != slot {
        return Err(invalid("source system, timeline, or slot does not match the journal").into());
    }
    Ok(())
}

fn read_head(journal: &Writer) -> Result<(Option<(Origin, u64)>, u64)> {
    let mut records = journal.replay();
    let Some(first) = records.next().transpose()? else {
        return Ok((None, 0));
    };
    let origin: Origin = serde_json::from_slice(&first.payload)?;
    if origin.format != FORMAT {
        return Err(invalid("unrecognized physical capture journal format").into());
    }
    let mut next = origin.start;
    let mut count = 1;
    for record in records {
        let record = record?;
        let (offset, payload) = unpack(&record.payload)?;
        if offset != next {
            return Err(invalid("noncontiguous WAL in journal").into());
        }
        next = end_offset(offset, payload.len())?;
        count += 1;
    }
    Ok((Some((origin, next)), count))
}

fn persist_chunk(
    journal: &mut Writer,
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
        verify_overlap(journal, offset, &bytes[..overlap])?;
    }
    let limit = until.unwrap_or(end).min(end);
    if limit <= next {
        return Ok(next);
    }
    let length = usize::try_from(limit - offset)?;
    let mut record = next.to_be_bytes().to_vec();
    record.extend_from_slice(&bytes[overlap..length]);
    append(journal, record)?;
    #[cfg(feature = "physical-chaos")]
    barrier("before_sync")?;
    sync(journal)?;
    #[cfg(feature = "physical-chaos")]
    barrier("before_feedback")?;
    Ok(limit)
}

fn verify_overlap(journal: &Writer, offset: u64, bytes: &[u8]) -> Result<()> {
    let end = end_offset(offset, bytes.len())?;
    let mut compared = offset;
    for record in journal.replay().skip(1) {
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

fn append(journal: &mut Writer, record: Vec<u8>) -> Result<()> {
    let appended = journal.append(record)?;
    if !matches!(appended, AppendOutcome::WrittenNotSynced) {
        return Err(io::Error::other(format!("capture append failed: {appended:?}")).into());
    }
    Ok(())
}

fn sync(journal: &mut Writer) -> Result<()> {
    let committed = journal.sync()?;
    if !matches!(committed, AppendOutcome::Durable) {
        return Err(io::Error::other(format!("capture sync failed: {committed:?}")).into());
    }
    Ok(())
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
fn barrier(phase: &str) -> io::Result<()> {
    use std::io::Write;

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
        let (head, count) = read_head(&journal)?;
        assert_eq!(head.unwrap().1, 4099);
        assert_eq!(count, 2);
        assert!(recover_head(&mut journal, true, "other", 1, "capture", 4102).is_err());
        assert_eq!(read_head(&journal)?.1, 2);
        let (_, next) = recover_head(&mut journal, true, "42", 1, "capture", 4102)?.unwrap();
        assert_eq!(next, 4102);
        assert!(persist_chunk(&mut journal, next, 4101, b"X", None).is_err());
        assert!(persist_chunk(&mut journal, next, 4103, b"g", None).is_err());
        assert_eq!(
            persist_chunk(&mut journal, next, 4100, b"efghi", Some(4103))?,
            4103
        );
        assert_eq!(read_head(&journal)?.0.unwrap().1, 4103);
        Ok(())
    }
}
