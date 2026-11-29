use clap::{Parser, Subcommand};
use pg_stream_core::wal::decoder::PgLsn;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "pg-stream",
    about = "Verifiable Change Data Capture for PostgreSQL — CTID-sharded snapshots and WAL streaming"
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
        #[arg(long, default_value_t = 0, help = "concurrent workers (default: same as --shards)")]
        workers: usize,
        #[arg(long = "batch-blocks", default_value_t = 100, help = "heap blocks per checkpoint batch")]
        batch_blocks: u32,
        #[arg(long = "checkpoint-dir", default_value = "./checkpoints", help = "checkpoint directory")]
        checkpoint_dir: String,
    },
    /// Stream WAL logical replication changes to stdout
    #[command(name = "wal-stream")]
    WalStream {
        #[arg(long, help = "source PostgreSQL DSN (required)")]
        source: String,
        #[arg(long, default_value = "pg_stream_slot", help = "replication slot name")]
        slot: String,
        #[arg(long, help = "publication name (required)")]
        publication: String,
        #[arg(long = "proto-version", default_value_t = 0, help = "force proto_version (0 = auto-negotiate)")]
        proto_version: u32,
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
        } => {
            let actual_workers = if workers == 0 { shards } else { workers };
            println!(
                "migrate: source={} target={} schema={} shards={} workers={} batch={} blocks",
                source, target, schema, shards, actual_workers, batch_blocks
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

            let results = pg_stream_core::migrate::migrate(cfg).await?;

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
            publication,
            proto_version,
        } => {
            let cfg = pg_stream_core::wal::decoder::Config {
                source_dsn: source,
                slot_name: slot.clone(),
                publication_names: vec![publication.clone()],
                proto_version,
                standby_timeout: std::time::Duration::from_secs(10),
            };

            let mut decoder = pg_stream_core::wal::decoder::Decoder::new(cfg);
            decoder.connect().await?;
            decoder.create_slot().await?;

            let (tx, mut rx) = tokio::sync::mpsc::channel::<pg_stream_core::wal::decoder::Change>(256);

            tokio::spawn(async move {
                while let Some(c) = rx.recv().await {
                    println!(
                        "[{}] {}.{} LSN={} cols={:?} new={:?}",
                        c.kind, c.schema, c.table, c.lsn, c.columns, c.new_values
                    );
                }
            });

            println!("wal-stream: streaming from slot \"{}\" (publication \"{}\")", slot, publication);
            decoder.start(PgLsn::from(0), tx).await?;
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
