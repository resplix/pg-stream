use clap::{Parser, Subcommand, ValueEnum};
use tracing_subscriber::EnvFilter;

#[cfg(feature = "physical-chaos")]
mod relay_chaos;
mod restore;

#[derive(Parser)]
#[command(
    name = "pg-stream",
    about = "PostgreSQL snapshot migration, verification, and physical WAL capture"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Acquire a PostgreSQL base backup (and coordinated physical WAL when --slot is given).
    #[command(alias = "backup-stream")]
    Backup {
        #[arg(long, default_value = "localhost")]
        host: String,
        #[arg(long, default_value_t = 5432)]
        port: u16,
        #[arg(long)]
        user: String,
        #[arg(long)]
        output_dir: std::path::PathBuf,
        #[arg(long)]
        fast_checkpoint: bool,
        /// Physical replication slot for coordinated backup + WAL archival.
        #[arg(long, requires_all = ["start_lsn", "segment_size"])]
        slot: Option<String>,
        /// Segment-aligned start LSN retained by --slot.
        #[arg(long, requires = "slot")]
        start_lsn: Option<String>,
        /// Source PostgreSQL WAL segment size in bytes.
        #[arg(long, requires = "slot")]
        segment_size: Option<u64>,
    },
    /// Transfer an immutable backup artifact in archive or bounded relay mode.
    /// Use `--output -` in relay mode to stream verified bytes from `RestoreReader` (`io::Read`) to stdout.
    #[command(alias = "backup-transfer")]
    Transfer {
        #[arg(long)]
        source: std::path::PathBuf,
        #[arg(long = "spool-dir", alias = "state-dir")]
        state_dir: std::path::PathBuf,
        #[arg(long)]
        output: std::path::PathBuf,
        #[arg(long)]
        resume: bool,
        /// Archive keeps the full transfer journal. Relay bounds both spools.
        #[arg(long, value_enum, default_value = "archive")]
        mode: BackupTransferMode,
        /// Destination spool directory in relay mode.
        #[arg(long = "dest-spool-dir", alias = "destination-state-dir", required_if_eq("mode", "relay"))]
        destination_state_dir: Option<std::path::PathBuf>,
        /// Chunk payload size in bytes for bounded relay mode.
        #[arg(long, requires = "destination_state_dir")]
        chunk_bytes: Option<u32>,
        /// Encoded byte limit for the source-side WAL spool.
        #[arg(long = "spool-max-bytes", alias = "relay-max-bytes", requires = "destination_state_dir")]
        relay_max_bytes: Option<u64>,
        /// Encoded byte limit for the destination spool.
        #[arg(long = "dest-spool-max-bytes", alias = "destination-max-bytes", requires = "destination_state_dir")]
        destination_max_bytes: Option<u64>,
        /// Minimum free filesystem space to reserve at each spool.
        #[arg(long = "min-free-bytes", alias = "minimum-free-bytes", requires = "destination_state_dir")]
        minimum_free_bytes: Option<u64>,
    },
    /// Restore a coordinated backup-job bundle through bounded WAL spools.
    Restore {
        /// Source directory produced by `backup-job`.
        #[arg(long)]
        source: std::path::PathBuf,
        /// New, empty PostgreSQL data directory to prepare.
        #[arg(long)]
        target_dir: std::path::PathBuf,
        #[arg(long = "spool-dir", alias = "state-dir")]
        state_dir: std::path::PathBuf,
        #[arg(long = "dest-spool-dir", alias = "destination-state-dir")]
        destination_state_dir: std::path::PathBuf,
        #[arg(long)]
        chunk_bytes: Option<u32>,
        #[arg(long = "spool-max-bytes", alias = "relay-max-bytes")]
        relay_max_bytes: Option<u64>,
        #[arg(long = "dest-spool-max-bytes", alias = "destination-max-bytes")]
        destination_max_bytes: Option<u64>,
        #[arg(long = "min-free-bytes", alias = "minimum-free-bytes")]
        minimum_free_bytes: Option<u64>,
    },
    /// Capture physical PostgreSQL WAL into a durable local journal.
    #[command(alias = "wal-stream", alias = "physical-capture")]
    Cdc {
        #[arg(long)]
        source: String,
        #[arg(long)]
        slot: String,
        #[arg(long = "spool-dir", alias = "state-dir")]
        state_dir: std::path::PathBuf,
        #[arg(long, required_unless_present = "resume", conflicts_with = "resume")]
        start_lsn: Option<String>,
        #[arg(long)]
        resume: bool,
        #[arg(long)]
        until_lsn: Option<String>,
    },
    /// Compare row counts and checksums between source and target.
    Verify {
        #[arg(long, help = "source PostgreSQL DSN (required)")]
        source: String,
        #[arg(long, help = "target PostgreSQL DSN (required)")]
        target: String,
        #[arg(long, default_value = "public", help = "schema to verify")]
        schema: String,
    },
    /// Copy all tables from source to target using CTID sharding.
    Migrate {
        #[arg(long, help = "source PostgreSQL DSN (required)")]
        source: String,
        #[arg(long, help = "target PostgreSQL DSN (required)")]
        target: String,
        #[arg(long, default_value = "public", help = "schema to migrate")]
        schema: String,
        #[arg(long, default_value_t = 8, help = "number of shards per table")]
        shards: usize,
        #[arg(
            long,
            default_value_t = 0,
            help = "concurrent workers (default: same as --shards)"
        )]
        workers: usize,
        #[arg(
            long = "batch-blocks",
            default_value_t = 100,
            help = "heap blocks per checkpoint batch"
        )]
        batch_blocks: u32,
        #[arg(
            long = "checkpoint-dir",
            default_value = "./checkpoints",
            help = "checkpoint directory"
        )]
        checkpoint_dir: String,
        #[arg(long, help = "Use target receipts for this frozen-source migration ID")]
        migration_id: Option<String>,
    },
    /// Export complete captured PostgreSQL WAL segments for archive recovery.
    WalExport {
        #[arg(long = "spool-dir", alias = "state-dir", help = "Existing physical capture journal")]
        state_dir: std::path::PathBuf,
        #[arg(long, help = "New directory for exported segments")]
        output_dir: std::path::PathBuf,
        #[arg(long, help = "Source PostgreSQL WAL segment size in bytes")]
        segment_size: u64,
        #[arg(long, help = "First segment boundary to export")]
        start_lsn: String,
        #[arg(long, help = "Exclusive segment boundary to stop exporting")]
        until_lsn: String,
    },
    /// Legacy alias for coordinated `backup --slot ...`.
    #[command(hide = true, name = "backup-job")]
    BackupJob {
        #[arg(long, default_value = "localhost")]
        host: String,
        #[arg(long, default_value_t = 5432)]
        port: u16,
        #[arg(long)]
        user: String,
        #[arg(long)]
        slot: String,
        #[arg(long)]
        start_lsn: String,
        #[arg(long)]
        segment_size: u64,
        #[arg(long)]
        output_dir: std::path::PathBuf,
        #[arg(long)]
        fast_checkpoint: bool,
    },
    /// Seed the embedded deterministic chaotic ledger dataset via parallel PostgreSQL COPY.
    Seed {
        #[arg(long, help = "PostgreSQL DSN to populate")]
        target: String,
        #[arg(long, default_value = "public")]
        schema: String,
        #[arg(long, default_value_t = 42)]
        seed: u64,
        #[arg(long, default_value_t = 500)]
        rows: usize,
        #[arg(
            long,
            help = "Target dataset size (e.g. 64MB, 2GiB, 20GB); overrides --rows"
        )]
        size: Option<String>,
        #[arg(long, default_value = "ledger", help = "Shape profile: ledger|wide|skewed")]
        profile: String,
        #[arg(long, default_value_t = 4, help = "Concurrent COPY worker connections")]
        workers: usize,
        #[arg(long)]
        reset: bool,
    },
    /// Simulate live INSERT/UPDATE/DELETE mutations on the embedded dataset to exercise CDC.
    ChaosCdc {
        #[arg(long, help = "PostgreSQL DSN to mutate")]
        source: String,
        #[arg(long, default_value = "public")]
        schema: String,
        #[arg(long, default_value_t = 7)]
        seed: u64,
        #[arg(long, default_value_t = 60)]
        rounds: usize,
    },
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum BackupTransferMode {
    Archive,
    Relay,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Migrate {
            source,
            target,
            schema,
            shards,
            workers,
            batch_blocks,
            checkpoint_dir,
            migration_id,
        } => {
            let actual_workers = if workers == 0 { shards } else { workers };
            println!(
                "migrate: schema={} shards={} workers={} batch={} blocks",
                schema, shards, actual_workers, batch_blocks
            );

            let cfg = pg_stream_core::migrate::Config {
                source_dsn: source,
                target_dsn: target,
                schema,
                tables: Vec::new(),
                num_shards: shards,
                batch_blocks,
                checkpoint_dir,
                workers: actual_workers,
            };

            let results = match migration_id {
                Some(id) => pg_stream_core::migrate::migrate_with_receipts(cfg, id).await?,
                None => pg_stream_core::migrate::migrate(cfg).await?,
            };

            let mut total_rows = 0i64;
            let mut failures = 0;
            for r in &results {
                total_rows += r.rows_migrated;
                if r.error.is_some() {
                    failures += 1;
                }
            }

            println!(
                "migrate: complete — {} rows, {} shards, {} failures",
                total_rows,
                results.len(),
                failures
            );

            if failures > 0 {
                return Err(format!("migrate: {} shard(s) failed", failures).into());
            }
        }
        Commands::Restore {
            source,
            target_dir,
            state_dir,
            destination_state_dir,
            chunk_bytes,
            relay_max_bytes,
            destination_max_bytes,
            minimum_free_bytes,
        } => {
            let defaults = resplix_backup_relay::Config::default();
            let config = resplix_backup_relay::Config {
                chunk_bytes: chunk_bytes.unwrap_or(defaults.chunk_bytes),
                relay_bytes: relay_max_bytes.unwrap_or(defaults.relay_bytes),
                destination_bytes: destination_max_bytes.unwrap_or(defaults.destination_bytes),
                minimum_free_bytes: minimum_free_bytes.unwrap_or(defaults.minimum_free_bytes),
            };
            let target_for_output = target_dir.clone();
            let bytes = tokio::task::spawn_blocking(move || {
                restore::restore_backup_job(
                    &source,
                    &target_dir,
                    &state_dir,
                    &destination_state_dir,
                    config,
                )
            })
            .await??;
            println!(
                "restore_bytes={bytes} target={}",
                target_for_output.display()
            );
        }
        Commands::Cdc {
            source,
            slot,
            state_dir,
            start_lsn,
            resume: _,
            until_lsn,
        } => {
            let start_lsn = start_lsn
                .as_deref()
                .map(pg_walstream::types::parse_lsn)
                .transpose()?;
            let until_lsn = until_lsn
                .as_deref()
                .map(pg_walstream::types::parse_lsn)
                .transpose()?;
            let durable = pg_stream_core::wal::capture::capture_physical_wal(
                &source, &slot, &state_dir, start_lsn, until_lsn,
            )
            .await?;
            println!("durable_lsn={durable}");
        }
        Commands::WalExport {
            state_dir,
            output_dir,
            segment_size,
            start_lsn,
            until_lsn,
        } => {
            let count = pg_stream_core::wal::capture::export_physical_wal(
                &state_dir,
                &output_dir,
                segment_size,
                pg_walstream::types::parse_lsn(&start_lsn)?,
                pg_walstream::types::parse_lsn(&until_lsn)?,
            )?;
            println!("segments_exported={count}");
        }
        Commands::BackupJob {
            host,
            port,
            user,
            slot,
            start_lsn,
            segment_size,
            output_dir,
            fast_checkpoint,
        } => {
            let job = pg_stream_core::wal::job::BackupJob {
                host,
                port,
                user,
                slot,
                start_lsn: pg_walstream::types::parse_lsn(&start_lsn)?,
                segment_size,
            };
            let ready = job.run(&output_dir, fast_checkpoint).await?;
            println!("{ready}");
        }
        Commands::Backup {
            host,
            port,
            user,
            output_dir,
            fast_checkpoint,
            slot,
            start_lsn,
            segment_size,
        } => {
            if let Some(slot) = slot {
                let start_lsn = start_lsn.ok_or("coordinated backup requires --start-lsn")?;
                let segment_size =
                    segment_size.ok_or("coordinated backup requires --segment-size")?;
                let job = pg_stream_core::wal::job::BackupJob {
                    host,
                    port,
                    user,
                    slot,
                    start_lsn: pg_walstream::types::parse_lsn(&start_lsn)?,
                    segment_size,
                };
                let ready = job.run(&output_dir, fast_checkpoint).await?;
                println!("{ready}");
            } else {
                pg_stream_core::wal::backup::stream_base_backup(
                    &host,
                    port,
                    &user,
                    &output_dir,
                    fast_checkpoint,
                )
                .await?;
                println!("backup_dir={}", output_dir.display());
            }
        }
        Commands::Transfer {
            source,
            state_dir,
            output,
            resume,
            mode,
            destination_state_dir,
            chunk_bytes,
            relay_max_bytes,
            destination_max_bytes,
            minimum_free_bytes,
        } => {
            let bytes = match mode {
                BackupTransferMode::Archive => {
                    if destination_state_dir.is_some() {
                        return Err("--dest-spool-dir is available in relay mode".into());
                    }
                    pg_stream_core::wal::backup::transfer_backup(
                        &source, &state_dir, &output, resume,
                    )?
                }
                BackupTransferMode::Relay => {
                    let destination = destination_state_dir
                        .ok_or("relay mode requires --dest-spool-dir")?;
                    let defaults = resplix_backup_relay::Config::default();
                    let config = resplix_backup_relay::Config {
                        chunk_bytes: chunk_bytes.unwrap_or(defaults.chunk_bytes),
                        relay_bytes: relay_max_bytes.unwrap_or(defaults.relay_bytes),
                        destination_bytes: destination_max_bytes
                            .unwrap_or(defaults.destination_bytes),
                        minimum_free_bytes: minimum_free_bytes
                            .unwrap_or(defaults.minimum_free_bytes),
                    };
                    let relay_output = output.clone();
                    tokio::task::spawn_blocking(move || {
                        if relay_output.as_os_str() == "-" {
                            stream_to_stdout(&source, &state_dir, &destination, config)
                        } else {
                            let sink = resplix_backup_relay::RestoreFile::open(&relay_output)?;
                            #[cfg(feature = "physical-chaos")]
                            let mut sink = relay_chaos::CrashSink(sink);
                            #[cfg(not(feature = "physical-chaos"))]
                            let mut sink = sink;
                            resplix_backup_relay::relay_backup(
                                &source,
                                &state_dir,
                                &destination,
                                config,
                                &mut sink,
                            )
                        }
                    })
                    .await??
                    .bytes
                }
            };
            if output.as_os_str() != "-" {
                println!("backup_bytes={bytes}");
            }
        }
        Commands::Seed {
            target,
            schema,
            seed,
            rows,
            size,
            profile,
            workers,
            reset,
        } => {
            let profile: pg_stream_core::dataset::DatasetProfile = profile.parse()?;
            let seed_target = match size {
                Some(ref raw) => {
                    let bytes = pg_stream_core::dataset::parse_byte_size(raw)?;
                    pg_stream_core::dataset::SeedTarget::Bytes(bytes)
                }
                None => pg_stream_core::dataset::SeedTarget::Rows(rows),
            };
            let stats = pg_stream_core::dataset::seed_orders_copy(
                &target,
                &schema,
                seed,
                seed_target,
                workers,
                reset,
                profile,
            )
            .await?;
            let mb_s = if stats.elapsed_secs > 0.0 {
                (stats.approx_bytes as f64 / 1_000_000.0) / stats.elapsed_secs
            } else {
                0.0
            };
            println!(
                "seeded_rows={} approx_bytes={} elapsed_secs={:.2} throughput_mb_s={:.2}",
                stats.rows_inserted, stats.approx_bytes, stats.elapsed_secs, mb_s
            );
        }
        Commands::ChaosCdc {
            source,
            schema,
            seed,
            rounds,
        } => {
            let client = pg_stream_core::pg::connect(&source).await?;
            let (ins, upd, del) =
                pg_stream_core::dataset::run_cdc_mutations(&client, &schema, seed, rounds).await?;
            println!("cdc_mutations inserts={ins} updates={upd} deletes={del}");
        }
        Commands::Verify {
            source,
            target,
            schema,
        } => {
            let mut all_ok = true;
            println!(
                "{:<30} {:>10} {:>10} {:>8} {:>8}",
                "TABLE", "SRC_ROWS", "DST_ROWS", "ROWS_OK", "SUM_OK"
            );
            println!("{}", "-".repeat(71));

            let results = pg_stream_core::migrate::verify_all_tables_with_callback(
                &source,
                &target,
                &schema,
                |r| {
                    let rows_ok = if r.rows_match { "✓" } else { "✗" };
                    let sum_ok = if r.sum_match { "✓" } else { "✗" };
                    if !r.rows_match || !r.sum_match {
                        all_ok = false;
                    }
                    println!(
                        "{:<30} {:>10} {:>10} {:>8} {:>8}",
                        r.table, r.src_rows, r.dst_rows, rows_ok, sum_ok
                    );
                },
            )
            .await?;

            if results.is_empty() {
                println!("verify: no user tables found in schema {schema:?}");
                return Err("verify: nothing was checked".into());
            }

            if !all_ok {
                return Err("verify: one or more tables failed verification".into());
            }
            println!("verify: all {} tables OK", results.len());
        }
    }

    Ok(())
}

fn stream_to_stdout(
    source: &std::path::Path,
    relay_dir: &std::path::Path,
    destination_dir: &std::path::Path,
    config: resplix_backup_relay::Config,
) -> Result<resplix_backup_relay::BackupIdentity, resplix_backup_relay::RelayError> {
    use std::io::{self, Read, Write};
    resplix_backup_relay::relay_with_reader(
        &resplix_backup_relay::BackupFile(source),
        relay_dir,
        destination_dir,
        config,
        b"stdout-stream",
        |reader| {
            if reader.durable_offset() != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "stdout relay cannot resume from a nonzero checkpoint; pass a file path to --output",
                ));
            }
            reader.confirm_resume()?;
            let mut stdout = io::stdout().lock();
            let mut hasher = blake3::Hasher::new();
            let mut total = 0u64;
            while let Some(chunk) = reader.next_chunk()? {
                let mut buf = vec![0u8; chunk.bytes];
                reader.read_exact(&mut buf)?;
                stdout.write_all(&buf)?;
                stdout.flush()?;
                hasher.update(&buf);
                total += buf.len() as u64;
                reader.acknowledge()?;
            }
            reader.verify(resplix_backup_relay::BackupIdentity {
                bytes: total,
                blake3: *hasher.finalize().as_bytes(),
            })
        },
    )
}
