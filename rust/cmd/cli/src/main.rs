use clap::{Parser, Subcommand, ValueEnum};
use tracing_subscriber::EnvFilter;

#[cfg(feature = "physical-chaos")]
mod relay_chaos;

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
    /// Copy all tables from source to target using CTID sharding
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
    /// Stream raw PostgreSQL WAL into a durable local journal.
    #[command(name = "wal-stream", alias = "physical-capture")]
    WalStream {
        #[arg(long)]
        source: String,
        #[arg(long)]
        slot: String,
        #[arg(long)]
        state_dir: std::path::PathBuf,
        #[arg(long, required_unless_present = "resume", conflicts_with = "resume")]
        start_lsn: Option<String>,
        #[arg(long)]
        resume: bool,
        #[arg(long)]
        until_lsn: Option<String>,
    },
    /// Export complete captured PostgreSQL WAL segments for archive recovery.
    WalExport {
        #[arg(long, help = "Existing physical capture journal")]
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
    /// Acquire a base backup and archive the WAL required to recover it.
    BackupJob {
        #[arg(long, default_value = "localhost")]
        host: String,
        #[arg(long, default_value_t = 5432)]
        port: u16,
        #[arg(long)]
        user: String,
        #[arg(long)]
        slot: String,
        #[arg(
            long,
            help = "Segment-aligned start of WAL retained by the physical slot"
        )]
        start_lsn: String,
        #[arg(long, help = "Source WAL segment size in bytes")]
        segment_size: u64,
        #[arg(long)]
        output_dir: std::path::PathBuf,
        #[arg(long)]
        fast_checkpoint: bool,
    },
    /// Stream a PostgreSQL base backup into a new local archive directory.
    BackupStream {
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
    },
    /// Transfer an immutable base-backup archive with crash recovery.
    BackupTransfer {
        #[arg(long)]
        source: std::path::PathBuf,
        #[arg(long)]
        state_dir: std::path::PathBuf,
        #[arg(long)]
        output: std::path::PathBuf,
        #[arg(long)]
        resume: bool,
        /// Archive keeps the full transfer journal. Relay bounds both spools.
        #[arg(long, value_enum, default_value = "archive")]
        mode: BackupTransferMode,
        /// State directory for the destination spool in relay mode
        #[arg(long, required_if_eq("mode", "relay"))]
        destination_state_dir: Option<std::path::PathBuf>,
        /// Encoded byte limit for the source-side WAL spool
        #[arg(long, requires = "destination_state_dir")]
        relay_max_bytes: Option<u64>,
        /// Encoded byte limit for the destination spool
        #[arg(long, requires = "destination_state_dir")]
        destination_max_bytes: Option<u64>,
        /// Minimum free filesystem space to reserve at each spool
        #[arg(long, requires = "destination_state_dir")]
        minimum_free_bytes: Option<u64>,
    },
    /// Compare row counts and checksums between source and target
    Verify {
        #[arg(long, help = "source PostgreSQL DSN (required)")]
        source: String,
        #[arg(long, help = "target PostgreSQL DSN (required)")]
        target: String,
        #[arg(long, default_value = "public", help = "schema to verify")]
        schema: String,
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
        Commands::WalStream {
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
        Commands::BackupStream {
            host,
            port,
            user,
            output_dir,
            fast_checkpoint,
        } => {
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
        Commands::BackupTransfer {
            source,
            state_dir,
            output,
            resume,
            mode,
            destination_state_dir,
            relay_max_bytes,
            destination_max_bytes,
            minimum_free_bytes,
        } => {
            let bytes = match mode {
                BackupTransferMode::Archive => {
                    if destination_state_dir.is_some() {
                        return Err("--destination-state-dir is available in relay mode".into());
                    }
                    pg_stream_core::wal::backup::transfer_backup(
                        &source, &state_dir, &output, resume,
                    )?
                }
                BackupTransferMode::Relay => {
                    let destination = destination_state_dir
                        .ok_or("relay mode requires --destination-state-dir")?;
                    let defaults = resplix_backup_relay::Config::default();
                    let config = resplix_backup_relay::Config {
                        relay_bytes: relay_max_bytes.unwrap_or(defaults.relay_bytes),
                        destination_bytes: destination_max_bytes
                            .unwrap_or(defaults.destination_bytes),
                        minimum_free_bytes: minimum_free_bytes
                            .unwrap_or(defaults.minimum_free_bytes),
                        ..defaults
                    };
                    tokio::task::spawn_blocking(move || {
                        let sink = resplix_backup_relay::RestoreFile::open(&output)?;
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
                    })
                    .await??
                    .bytes
                }
            };
            println!("backup_bytes={bytes}");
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
