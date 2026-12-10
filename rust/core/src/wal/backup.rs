//! PostgreSQL base-backup acquisition and resumable archive transfer.

use std::{
    fs::{self, File},
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
};

use serde::{Deserialize, Serialize};
use wal_rs::{Manifest, Writer};

use super::capture::{append, sync};

const FORMAT: &str = "pg-stream-backup-v1";
const CHUNK_BYTES: usize = 1024 * 1024;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Backup {
    format: String,
    bytes: u64,
    blake3: String,
}

/// Streams a PostgreSQL base backup into a new directory on the receiving host.
/// Required WAL is captured separately by the physical WAL receiver.
pub async fn stream_base_backup(
    host: &str,
    port: u16,
    user: &str,
    output: &Path,
    fast_checkpoint: bool,
) -> Result<()> {
    match output.symlink_metadata() {
        Ok(_) => {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "backup output already exists",
            )
            .into());
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let parent = output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let stage = tempfile::Builder::new()
        .prefix(".pg-stream-base-")
        .tempdir_in(parent)?;
    let mut backup = tokio::process::Command::new("pg_basebackup");
    backup
        .arg("--host")
        .arg(host)
        .arg("--port")
        .arg(port.to_string())
        .arg("--username")
        .arg(user)
        .arg("--pgdata")
        .arg(stage.path())
        .args(["--format=tar", "--wal-method=none", "--no-password"])
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true);
    if fast_checkpoint {
        backup.arg("--checkpoint=fast");
    }
    #[cfg(feature = "physical-chaos")]
    if std::env::var("PG_STREAM_BACKUP_SLOW").as_deref() == Ok("1") {
        backup.arg("--max-rate=32k");
    }
    let status = backup.status().await.map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("could not run pg_basebackup: {error}"),
        )
    })?;
    if !status.success() {
        return Err(io::Error::other(format!("pg_basebackup exited with {status}")).into());
    }
    for name in ["base.tar", "backup_manifest"] {
        if File::open(stage.path().join(name))?.metadata()?.len() == 0 {
            return Err(io::Error::other(format!("pg_basebackup produced an empty {name}")).into());
        }
    }
    let contents = backup_contents(stage.path())?;
    let mut seal = File::create_new(stage.path().join(INTEGRITY_FILE))?;
    serde_json::to_writer(&mut seal, &contents)?;
    seal.sync_all()?;
    sync_directory(stage.path())?;
    std::fs::rename(stage.path(), output)?;
    sync_directory(parent)?;
    Ok(())
}

const INTEGRITY_FILE: &str = "pg-stream-integrity.json";

pub(super) fn verify_base_backup(directory: &Path) -> Result<()> {
    let seal = File::open(directory.join(INTEGRITY_FILE)).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("base backup has no integrity record; take a new backup: {error}"),
        )
    })?;
    let expected: std::collections::BTreeMap<String, Backup> = serde_json::from_reader(seal)?;
    if expected != backup_contents(directory)? {
        return Err(
            io::Error::other("base backup files do not match their integrity record").into(),
        );
    }
    Ok(())
}

fn backup_contents(directory: &Path) -> Result<std::collections::BTreeMap<String, Backup>> {
    let mut contents = std::collections::BTreeMap::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| io::Error::other("invalid backup file name"))?;
        if name == INTEGRITY_FILE {
            continue;
        }
        if !entry.file_type()?.is_file() {
            return Err(io::Error::other("unexpected non-file in base backup").into());
        }
        contents.insert(name, fingerprint(&mut File::open(entry.path())?)?);
    }
    if !contents.contains_key("base.tar") || !contents.contains_key("backup_manifest") {
        return Err(io::Error::other("base backup files are missing").into());
    }
    Ok(contents)
}

/// Records chunk data in the journal before publishing a complete artifact.
/// Keep the source file immutable for the lifetime of the transfer, including
/// between invocations. A resumed transfer verifies that the source is identical.
pub fn transfer_backup(
    source: &Path,
    state_dir: &Path,
    output: &Path,
    resume: bool,
) -> Result<u64> {
    let mut input = File::open(source)?;
    if !input.metadata()?.is_file() {
        return Err(io::Error::other("backup source must be a regular file").into());
    }
    let expected = fingerprint(&mut input)?;
    if expected.bytes == 0 {
        return Err(io::Error::other("backup source is empty").into());
    }
    if resume {
        Manifest::open(state_dir.join("MANIFEST"))?;
    }
    let mut journal = Writer::open(state_dir)?;
    let mut progress = inspect(&journal, &expected)?;
    let complete = journal.next_sequence_id();
    if resume {
        if complete == 0 || complete - progress.frames > 1 {
            return Err(io::Error::other("invalid backup journal progress").into());
        }
        if complete > progress.frames {
            // A complete frame survived the interruption. Confirm it while
            // holding the journal lock before deriving the next source offset.
            sync(&mut journal)?;
            progress = inspect(&journal, &expected)?;
        }
    } else {
        if complete != 0 {
            return Err(io::Error::other("backup journal already exists; use --resume").into());
        }
        append(&mut journal, serde_json::to_vec(&expected)?)?;
        sync(&mut journal)?;
    }

    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    if output.symlink_metadata().is_ok() {
        if resume && progress.bytes == expected.bytes {
            let mut existing = File::open(output)?;
            if fingerprint(&mut existing)? == expected {
                existing.sync_all()?;
                sync_directory(parent)?;
                return Ok(expected.bytes);
            }
        }
        return Err(
            io::Error::new(io::ErrorKind::AlreadyExists, "backup output already exists").into(),
        );
    }

    input.seek(SeekFrom::Start(progress.bytes))?;
    while progress.bytes < expected.bytes {
        let length = chunk_len(expected.bytes - progress.bytes);
        let mut chunk = vec![0; length];
        input.read_exact(&mut chunk)?;
        append(&mut journal, chunk)?;
        #[cfg(feature = "physical-chaos")]
        super::capture::barrier("backup_before_sync")?;
        sync(&mut journal)?;
        #[cfg(feature = "physical-chaos")]
        super::capture::barrier("backup_after_sync")?;
        progress.bytes += length as u64;
    }

    let mut stage = tempfile::NamedTempFile::new_in(parent)?;
    let mut hash = blake3::Hasher::new();
    let mut bytes = 0;
    for frame in journal.replay().skip(1) {
        let frame = frame?;
        stage.write_all(&frame.payload)?;
        hash.update(&frame.payload);
        bytes += frame.payload.len() as u64;
    }
    if bytes != expected.bytes || hash.finalize().to_hex().as_str() != expected.blake3 {
        return Err(io::Error::other("backup journal digest does not match the source").into());
    }
    stage.as_file().sync_all()?;
    stage.persist_noclobber(output)?;
    sync_directory(parent)?;
    Ok(bytes)
}

#[derive(Default)]
struct Progress {
    bytes: u64,
    frames: u64,
}

fn inspect(journal: &Writer, expected: &Backup) -> Result<Progress> {
    let mut progress = Progress::default();
    let mut records = journal.replay();
    let Some(first) = records.next().transpose()? else {
        return Ok(progress);
    };
    let identity: Backup = serde_json::from_slice(&first.payload)?;
    if &identity != expected {
        return Err(io::Error::other("backup source does not match the journal").into());
    }
    progress.frames = 1;
    for record in records {
        let record = record?;
        let length = chunk_len(expected.bytes - progress.bytes);
        if length == 0 || record.payload.len() != length {
            return Err(io::Error::other("invalid backup journal chunk size").into());
        }
        progress.bytes += length as u64;
        progress.frames += 1;
    }
    Ok(progress)
}

fn fingerprint(file: &mut File) -> Result<Backup> {
    let mut hash = blake3::Hasher::new();
    let bytes = io::copy(file, &mut hash)?;
    Ok(Backup {
        format: FORMAT.into(),
        bytes,
        blake3: hash.finalize().to_hex().to_string(),
    })
}

fn sync_directory(_path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(_path)?.sync_all()?;
    Ok(())
}

fn chunk_len(remaining: u64) -> usize {
    remaining.min(CHUNK_BYTES as u64) as usize
}
