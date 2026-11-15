use std::env;
use std::time::Instant;

use pg_stream_core::pg;
use pg_stream_core::snapshot;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args: Vec<String> = env::args().collect();
    if args.len() < 6 {
        eprintln!(
            "Usage: {} <db_url> <table_name> <snapshot_id> <start_block> <end_block>",
            args[0]
        );
        std::process::exit(1);
    }

    let db_url = &args[1];
    let table_name = &args[2];
    let snapshot_id = &args[3];
    let start_block: u32 = args[4].parse()?;
    let end_block: u32 = args[5].parse()?;

    println!(
        "Worker started | Table: {} | Snapshot: {} | Blocks: {}-{}",
        table_name, snapshot_id, start_block, end_block
    );

    let conn = pg::connect(db_url).await?;

    snapshot::set_snapshot(&conn, snapshot_id).await?;

    let query = format!(
        "SELECT * FROM {} WHERE ctid >= '({}, 0)'::tid AND ctid <= '({}, 65535)'::tid",
        table_name, start_block, end_block
    );

    let start = Instant::now();
    let rows = conn.query(&query, &[]).await?;
    let row_count = rows.len();

    let _ = snapshot::rollback(&conn).await;

    println!(
        "Worker completed | Blocks: {}-{} | Rows Scanned: {} | Time: {:?}",
        start_block,
        end_block,
        row_count,
        start.elapsed()
    );

    Ok(())
}
