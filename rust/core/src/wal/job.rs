//! Coordination of a single-timeline base backup and its physical WAL archive.

use std::{
    fs,
    io::{self, Write},
    path::Path,
};

use pg_walstream::{CancellationToken, Lsn, types::parse_lsn};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use wal_rs::Writer;

use super::{
    backup::{stream_base_backup, verify_base_backup},
    capture::{
        CaptureControl, CaptureProgress, append, capture, export_physical_wal, sync,
        verify_physical_wal_archive,
    },
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupJob {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub slot: String,
    pub start_lsn: u64,
    pub segment_size: u64,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
pub struct ReadyBackup {
    pub timeline: u32,
    pub required_start: u64,
    pub required_end: u64,
    pub archive_start: u64,
    pub archive_end: u64,
}

#[derive(Deserialize)]
struct Manifest {
    #[serde(rename = "WAL-Ranges")]
    wal_ranges: Vec<WalRange>,
    #[serde(rename = "System-Identifier")]
    system_id: Option<u64>,
}

#[derive(Deserialize)]
struct WalRange {
    #[serde(rename = "Timeline")]
    timeline: u32,
    #[serde(rename = "Start-LSN")]
    start: String,
    #[serde(rename = "End-LSN")]
    end: String,
}

impl BackupJob {
    /// Runs or resumes a backup in a dedicated directory.
    pub async fn run(&self, directory: &Path, fast_checkpoint: bool) -> Result<ReadyBackup> {
        if !(1 << 20..=1 << 30).contains(&self.segment_size)
            || !self.segment_size.is_power_of_two()
            || self.start_lsn == 0
            || !self.start_lsn.is_multiple_of(self.segment_size)
        {
            return Err(invalid(
                "backup job needs a nonzero segment-aligned start LSN and valid WAL segment size",
            )
            .into());
        }

        // The job journal also holds an exclusive lock across backup and export.
        let mut job = Writer::open(directory.join("job"))?;
        let mut saved = job.replay().next().transpose()?;
        if saved.is_none() && job.next_sequence_id() == 1 {
            // A complete job header may survive a crash just before sync.
            sync(&mut job)?;
            saved = job.replay().next().transpose()?;
        }
        match saved {
            Some(frame) if serde_json::from_slice::<Self>(&frame.payload)? != *self => {
                return Err(invalid("backup job settings differ from the existing job").into());
            }
            Some(_) => {}
            None if job.next_sequence_id() == 0 => {
                append(&mut job, serde_json::to_vec(self)?)?;
                sync(&mut job)?;
            }
            None => return Err(invalid("backup job has no confirmed identity").into()),
        }

        let base = directory.join("base");
        let wal = directory.join("wal");
        let archive = directory.join("archive");
        let marker = directory.join("ready.json");
        if marker.try_exists()? {
            let ready: ReadyBackup = serde_json::from_reader(fs::File::open(marker)?)?;
            verify_base_backup(&base)?;
            let manifest: Manifest =
                serde_json::from_reader(fs::File::open(base.join("backup_manifest"))?)?;
            let expected = self.manifest_range(&manifest)?;
            if ready != expected {
                return Err(
                    invalid("ready record does not match the base backup WAL range").into(),
                );
            }
            verify_archive(&wal, &archive, &ready, self.segment_size)?;
            return Ok(ready);
        }

        let resume = if wal.join("MANIFEST").try_exists()? {
            Writer::open(&wal)?.next_sequence_id() != 0
        } else {
            false
        };
        let start = (!resume).then_some(self.start_lsn);
        let source = format!(
            "host={} port={} user={} connect_timeout=10",
            conn_value(&self.host),
            self.port,
            conn_value(&self.user),
        );
        let stop = CancellationToken::new();
        let (progress, mut status) = watch::channel(None);
        let capture = capture(
            &source,
            &self.slot,
            &wal,
            start,
            None,
            Some(CaptureControl {
                progress,
                stop: stop.clone(),
                segment_size: self.segment_size,
            }),
        );
        let prepare = async {
            let origin = status.wait_for(Option::is_some).await?.clone().unwrap();
            if !base.try_exists()? {
                stream_base_backup(&self.host, self.port, &self.user, &base, fast_checkpoint)
                    .await?;
            }
            verify_base_backup(&base)?;
            let manifest: Manifest =
                serde_json::from_reader(fs::File::open(base.join("backup_manifest"))?)?;
            let ready = self.required_range(manifest, &origin)?;
            #[cfg(feature = "physical-chaos")]
            super::capture::barrier("backup_job_before_ready")?;
            status
                .wait_for(|value| {
                    value
                        .as_ref()
                        .is_some_and(|p| p.durable_end >= ready.archive_end)
                })
                .await?;
            stop.cancel();
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(ready)
        };
        let (_, ready) = tokio::try_join!(capture, prepare)?;
        if !archive.try_exists()? {
            export_physical_wal(
                &wal,
                &archive,
                self.segment_size,
                ready.archive_start,
                ready.archive_end,
            )?;
        }
        verify_archive(&wal, &archive, &ready, self.segment_size)?;
        let mut staged = tempfile::NamedTempFile::new_in(directory)?;
        serde_json::to_writer_pretty(&mut staged, &ready)?;
        staged.write_all(b"\n")?;
        staged.as_file().sync_all()?;
        staged.persist_noclobber(marker)?;
        #[cfg(unix)]
        fs::File::open(directory)?.sync_all()?;
        Ok(ready)
    }

    fn required_range(&self, manifest: Manifest, origin: &CaptureProgress) -> Result<ReadyBackup> {
        let ready = self.manifest_range(&manifest)?;
        if ready.timeline != origin.timeline
            || manifest
                .system_id
                .is_some_and(|id| id.to_string() != origin.system_id)
        {
            return Err(invalid("base backup and WAL source identity differ").into());
        }
        Ok(ready)
    }

    fn manifest_range(&self, manifest: &Manifest) -> Result<ReadyBackup> {
        let [range] = manifest.wal_ranges.as_slice() else {
            return Err(invalid("backup must require WAL from exactly one timeline").into());
        };
        let start = parse_lsn(&range.start)?;
        let end = parse_lsn(&range.end)?;
        if start < self.start_lsn || end <= start {
            return Err(invalid("WAL capture started too late to cover the base backup").into());
        }
        let archive_end = end
            .div_ceil(self.segment_size)
            .checked_mul(self.segment_size)
            .ok_or_else(|| invalid("backup WAL range overflows"))?;
        Ok(ReadyBackup {
            timeline: range.timeline,
            required_start: start,
            required_end: end,
            archive_start: start - start % self.segment_size,
            archive_end,
        })
    }
}

fn verify_archive(wal: &Path, archive: &Path, ready: &ReadyBackup, size: u64) -> Result<()> {
    verify_physical_wal_archive(
        wal,
        archive,
        ready.timeline,
        size,
        ready.archive_start,
        ready.archive_end,
    )
}

fn conn_value(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

impl std::fmt::Display for ReadyBackup {
    fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            output,
            "ready_lsn={} archive_end={}",
            Lsn::from(self.required_end),
            Lsn::from(self.archive_end)
        )
    }
}
