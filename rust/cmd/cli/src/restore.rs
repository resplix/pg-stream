use std::{
    fs::{self, File, OpenOptions},
    io,
    path::Path,
    process::Command,
};

use anyhow::{Context, Result, ensure};
use resplix_backup_relay::{BackupIdentity, Config, RestoreFile, relay_backup};

#[derive(serde::Deserialize)]
struct ReadyBackup {
    timeline: u32,
    required_start: u64,
    required_end: u64,
    archive_start: u64,
    archive_end: u64,
}

#[derive(serde::Deserialize)]
struct BackupManifest {
    #[serde(rename = "WAL-Ranges")]
    wal_ranges: Vec<ManifestWalRange>,
}

#[derive(serde::Deserialize)]
struct ManifestWalRange {
    #[serde(rename = "Timeline")]
    timeline: u32,
    #[serde(rename = "Start-LSN")]
    start: String,
    #[serde(rename = "End-LSN")]
    end: String,
}

/// Restore a coordinated PostgreSQL backup-job bundle into a new data directory.
/// Base and WAL files are relayed independently so each file resumes from its own
/// durable WAL offset. PostgreSQL performs WAL recovery when the operator starts it.
pub fn restore_backup_job(
    source: &Path,
    target: &Path,
    relay_dir: &Path,
    destination_dir: &Path,
    config: Config,
) -> Result<u64> {
    let source = source.canonicalize().context("resolve backup-job directory")?;
    ensure!(source.is_dir(), "source must be a coordinated backup-job directory");
    match fs::symlink_metadata(target) {
        Ok(_) => anyhow::bail!("restore target already exists"),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let parent = target
        .parent()
        .unwrap_or(Path::new("."))
        .canonicalize()
        .context("resolve restore target parent")?;
    ensure!(parent.is_dir(), "restore target parent must exist");
    let target_name = target.file_name().context("target needs a directory name")?;
    let final_target = parent.join(target_name);
    let stage = parent.join(format!(".{}.resplix-restore-stage", target_name.to_string_lossy()));
    let source_marker = source.as_os_str().as_encoded_bytes();
    match fs::symlink_metadata(&stage) {
        Ok(metadata) if metadata.is_dir() => {
            let marker = fs::read(stage.join("SOURCE"))
                .context("existing restore stage has no source binding")?;
            ensure!(marker == source_marker, "restore stage belongs to another source");
        }
        Ok(_) => anyhow::bail!("restore stage exists and is not a directory"),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            fs::create_dir(&stage).context("create restore stage")?;
            let mut marker = File::create_new(stage.join("SOURCE"))?;
            io::Write::write_all(&mut marker, source_marker)?;
            marker.sync_all()?;
            File::open(&stage)?.sync_all()?;
        }
        Err(error) => return Err(error.into()),
    }

    let base_source = source.join("base/base.tar");
    ensure!(base_source.is_file(), "backup-job is missing base/base.tar");
    let base_identity = relay_file(
        &base_source,
        &stage.join("base.tar"),
        &relay_dir.join("base"),
        &destination_dir.join("base"),
        config,
    )?;

    let ready: ReadyBackup = serde_json::from_reader(
        File::open(source.join("ready.json")).context("backup-job is missing ready.json")?,
    )?;
    let manifest: BackupManifest = serde_json::from_reader(
        File::open(source.join("base/backup_manifest"))
            .context("backup-job is missing base/backup_manifest")?,
    )?;
    let [range] = manifest.wal_ranges.as_slice() else {
        anyhow::bail!("base backup must require WAL from exactly one timeline")
    };
    ensure!(
        ready.required_start < ready.required_end
            && ready.archive_start <= ready.required_start
            && ready.required_end <= ready.archive_end
            && ready.archive_start < ready.archive_end
            && ready.timeline == range.timeline
            && ready.required_start == parse_lsn(&range.start)?
            && ready.required_end == parse_lsn(&range.end)?,
        "backup-job WAL range metadata is invalid"
    );
    let source_archive = source.join("archive");
    ensure!(source_archive.is_dir(), "backup-job is missing its WAL archive");
    let wal_stage = stage.join("archive");
    fs::create_dir_all(&wal_stage)?;
    let mut segments = fs::read_dir(&source_archive)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<io::Result<Vec<_>>>()?;
    segments.sort();
    ensure!(!segments.is_empty(), "backup-job WAL archive is empty");
    let first_size = fs::metadata(&segments[0])?.len();
    ensure!(
        first_size.is_power_of_two() && (1 << 20..=1 << 30).contains(&first_size),
        "WAL segment size is invalid"
    );
    ensure!(
        ready.archive_end - ready.archive_start == first_size * segments.len() as u64,
        "WAL archive segment count does not cover ready.json range"
    );
    let expected_count = (ready.archive_end - ready.archive_start) / first_size;
    ensure!(expected_count == segments.len() as u64, "WAL archive is incomplete");
    ensure!(
        ready.archive_start.is_multiple_of(first_size)
            && ready.archive_end.is_multiple_of(first_size),
        "WAL archive range is not segment-aligned"
    );
    let segments_per_log = (1u64 << 32) / first_size;
    let first_segment_number = ready.archive_start / first_size;
    let mut total_bytes = base_identity.bytes;
    let mut wal_total = 0u64;
    for (index, segment) in segments.into_iter().enumerate() {
        let name = segment.file_name().context("WAL segment has no filename")?;
        let name = name.to_string_lossy();
        ensure!(
            name.len() == 24 && name.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "WAL archive contains an invalid segment filename"
        );
        let segment_number = first_segment_number + index as u64;
        let expected_name = format!(
            "{:08X}{:08X}{:08X}",
            ready.timeline,
            segment_number / segments_per_log,
            segment_number % segments_per_log
        );
        ensure!(name.eq_ignore_ascii_case(&expected_name), "WAL archive is not contiguous with ready.json");
        ensure!(fs::metadata(&segment)?.len() == first_size, "WAL segment size mismatch");
        let output = wal_stage.join(name.as_ref());
        let segment_id = name.to_ascii_lowercase();
        let result = relay_file(
            &segment,
            &output,
            &relay_dir.join("wal").join(&segment_id),
            &destination_dir.join("wal").join(&segment_id),
            config,
        )?;
        wal_total = wal_total.checked_add(result.bytes).context("WAL byte count overflow")?;
        total_bytes = total_bytes.checked_add(result.bytes).context("restore byte count overflow")?;
    }
    ensure!(wal_total == ready.archive_end - ready.archive_start, "WAL archive byte count mismatch");

    let pgdata = stage.join("pgdata");
    if pgdata.exists() {
        fs::remove_dir_all(&pgdata).context("remove incomplete PostgreSQL extraction")?;
    }
    fs::create_dir(&pgdata)?;
    tar::Archive::new(File::open(stage.join("base.tar"))?)
        .unpack(&pgdata)
        .context("unpack PostgreSQL base backup")?;
    fs::copy(source.join("base/backup_manifest"), pgdata.join("backup_manifest"))
        .context("copy PostgreSQL backup manifest")?;
    ensure!(pgdata.join("PG_VERSION").is_file(), "base archive has no PG_VERSION");
    ensure!(pgdata.join("backup_manifest").is_file(), "base archive has no backup manifest");

    let verify = Command::new("pg_verifybackup")
        .arg("--no-parse-wal")
        .arg(&pgdata)
        .status()
        .context("run pg_verifybackup (install PostgreSQL client tools)")?;
    ensure!(verify.success(), "pg_verifybackup rejected the restored base backup");

    let final_wal = final_target.join("resplix-wal-archive");
    let pg_wal_archive = pgdata.join("resplix-wal-archive");
    fs::create_dir_all(&pg_wal_archive)?;
    for segment in fs::read_dir(&wal_stage)? {
        let segment = segment?.path();
        let name = segment.file_name().context("staged WAL segment has no filename")?;
        fs::copy(&segment, pg_wal_archive.join(name))?;
    }
    let shell_path = shell_quote(&final_wal.join("%f").to_string_lossy());
    let command = format!("cp -- {shell_path} %p");
    let conf = pgdata.join("postgresql.auto.conf");
    let mut options = OpenOptions::new();
    options.create(true).append(true);
    let mut conf = options.open(conf)?;
    use io::Write;
    writeln!(conf, "\nrestore_command = '{}'", command.replace('\'', "''"))?;
    writeln!(conf, "recovery_target = 'immediate'")?;
    writeln!(conf, "recovery_target_timeline = 'current'")?;
    writeln!(conf, "recovery_target_action = 'promote'")?;
    conf.sync_all()?;
    File::create(pgdata.join("recovery.signal"))?.sync_all()?;
    #[cfg(unix)]
    fs::set_permissions(
        &pgdata,
        fs::Permissions::from_mode(0o700),
    )?;
    sync_tree(&pgdata)?;
    fs::rename(&pgdata, &final_target).context("publish restored PostgreSQL data directory")?;
    File::open(parent)?.sync_all()?;
    let _ = fs::remove_dir_all(&stage);
    Ok(total_bytes)
}

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

fn relay_file(
    source: &Path,
    output: &Path,
    relay_dir: &Path,
    destination_dir: &Path,
    config: Config,
) -> Result<BackupIdentity> {
    ensure!(source.is_file(), "backup component must be a regular file");
    if let Some(parent) = output.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut sink = RestoreFile::open(output)?;
    Ok(relay_backup(source, relay_dir, destination_dir, config, &mut sink)?)
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

fn parse_lsn(value: &str) -> Result<u64> {
    let (high, low) = value.split_once('/').context("invalid LSN in backup manifest")?;
    let high = u32::from_str_radix(high, 16).context("invalid LSN high word")?;
    let low = u32::from_str_radix(low, 16).context("invalid LSN low word")?;
    Ok((u64::from(high) << 32) | u64::from(low))
}

fn sync_tree(path: &Path) -> io::Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_dir() {
        for entry in fs::read_dir(path)? {
            sync_tree(&entry?.path())?;
        }
        File::open(path)?.sync_all()?;
    } else if metadata.file_type().is_file() {
        File::open(path)?.sync_all()?;
    }
    Ok(())
}
