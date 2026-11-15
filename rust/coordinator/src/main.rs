use std::env;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::sync::Arc;
use std::time::Instant;

use pg_stream_core::pg;
use pg_stream_core::scan;
use pg_stream_core::snapshot;
use tokio::sync::mpsc;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args: Vec<String> = env::args().collect();
    if args.len() < 3 {
        eprintln!("Usage: {} <db_url> <table_name>", args[0]);
        std::process::exit(1);
    }

    let db_url = &args[1];
    let table_name = &args[2];

    println!("Starting Coordinator...");
    let conn = pg::connect(db_url).await?;

    // 1. Export Snapshot
    let snapshot_id = snapshot::export_snapshot(&conn).await?;
    println!("Exported Snapshot ID: {}", snapshot_id);

    // 2. Plan Partitions
    let blocks_per_partition = 100u32;
    let partitions = scan::plan_partitions(&conn, table_name, blocks_per_partition).await?;
    println!(
        "Planned {} partitions (Blocks per partition: {})",
        partitions.len(),
        blocks_per_partition
    );

    // 3. Setup Streaming Pipeline
    let start = Instant::now();
    let out_file_path = format!("{}_backup.jsonl", table_name);
    let out_file = File::create(&out_file_path)?;
    let mut writer = BufWriter::new(out_file);

    let (results_tx, mut results_rx) = mpsc::channel::<Vec<u8>>(1000);

    let writer_task = tokio::spawn(async move {
        while let Some(bytes) = results_rx.recv().await {
            let _ = writer.write_all(&bytes);
            let _ = writer.write_all(b"\n");
        }
        let _ = writer.flush();
    });

    // 4. Dispatch Worker Tasks
    let mut worker_handles = Vec::new();
    let db_url = Arc::new(db_url.clone());
    let table_name = Arc::new(table_name.clone());
    let snapshot_id = Arc::new(snapshot_id.clone());

    for (i, part) in partitions.into_iter().enumerate() {
        let results_tx = results_tx.clone();
        let db_url = Arc::clone(&db_url);
        let table_name = Arc::clone(&table_name);
        let snapshot_id = Arc::clone(&snapshot_id);

        let handle = tokio::spawn(async move {
            println!(
                "Worker {} starting (Blocks {}-{})...",
                i, part.start_block, part.end_block
            );

            let w_conn = match pg::connect(&db_url).await {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("Worker {} failed to connect: {}", i, e);
                    return;
                }
            };

            if let Err(e) = snapshot::set_snapshot(&w_conn, &snapshot_id).await {
                eprintln!("Worker {} failed to set snapshot: {}", i, e);
                return;
            }

            let query = format!(
                "SELECT row_to_json(t)::text FROM (SELECT * FROM {} WHERE ctid >= '({}, 0)'::tid AND ctid <= '({}, 65535)'::tid) t",
                table_name, part.start_block, part.end_block
            );

            let rows = match w_conn.query(&query, &[]).await {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("Worker {} query failed: {}", i, e);
                    return;
                }
            };

            let row_count = rows.len();
            for row in rows {
                let json_text: String = row.get(0);
                if results_tx.send(json_text.into_bytes()).await.is_err() {
                    break;
                }
            }

            let _ = snapshot::rollback(&w_conn).await;
            println!("Worker {} completed: {} rows", i, row_count);
        });

        worker_handles.push(handle);
    }
    drop(results_tx);

    for h in worker_handles {
        let _ = h.await;
    }
    let _ = writer_task.await;

    // Rollback the export snapshot transaction
    let _ = snapshot::rollback(&conn).await;

    println!(
        "Coordinator completed backup to {} in {:?}",
        out_file_path,
        start.elapsed()
    );

    Ok(())
}
