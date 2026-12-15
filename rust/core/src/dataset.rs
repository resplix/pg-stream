//! Deterministic, human-readable "Resplix Commerce Ledger" dataset and
//! live CDC mutation generator for PostgreSQL testing without external downloads.

use std::fmt::Write as _;
use std::pin::pin;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use futures::SinkExt;
use serde_json::json;
use tokio::sync::mpsc;
use tokio_postgres::Client;

use crate::pg::{connect, quote_identifier};

/// Row shape profile used when seeding synthetic chaotic datasets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DatasetProfile {
    #[default]
    Ledger,
    WideBlob,
    Skewed,
}

impl FromStr for DatasetProfile {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "ledger" => Ok(Self::Ledger),
            "wide" | "wide-blob" | "toast" => Ok(Self::WideBlob),
            "skew" | "skewed" => Ok(Self::Skewed),
            other => Err(format!("unknown dataset profile '{other}' (expected ledger|wide|skewed)")),
        }
    }
}

/// Target size or row count for seeding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeedTarget {
    Rows(usize),
    Bytes(u64),
}

/// Summary statistics from a parallel `COPY` seeding run.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SeedStats {
    pub rows_inserted: u64,
    pub approx_bytes: u64,
    pub elapsed_secs: f64,
}

/// Parses human byte sizes such as `16MB`, `2GiB`, `512K`, or plain integer byte counts.
pub fn parse_byte_size(raw: &str) -> Result<u64, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("size string cannot be empty".into());
    }
    let split_idx = trimmed
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let (num_part, unit_part) = trimmed.split_at(split_idx);
    let value: u64 = num_part
        .parse()
        .map_err(|_| format!("invalid numeric prefix in size '{raw}'"))?;
    let unit = unit_part.trim().to_ascii_uppercase();
    let mult: u64 = match unit.as_str() {
        "" | "B" => 1,
        "K" | "KB" => 1_000,
        "KI" | "KIB" => 1_024,
        "M" | "MB" => 1_000_000,
        "MI" | "MIB" => 1_048_576,
        "G" | "GB" => 1_000_000_000,
        "GI" | "GIB" => 1_073_741_824,
        "T" | "TB" => 1_000_000_000_000,
        "TI" | "TIB" => 1_099_511_627_776,
        _ => return Err(format!("unknown byte suffix '{unit_part}' in '{raw}'")),
    };
    value
        .checked_mul(mult)
        .ok_or_else(|| format!("byte size '{raw}' overflows u64"))
}

/// One generated ledger order row covering Unicode, NULLs, JSONB, BYTEA, and skewed keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChaoticOrder {
    pub order_id: i64,
    pub customer_id: String,
    pub status: String,
    pub amount_cents: i64,
    pub currency: String,
    pub note: Option<String>,
    pub metadata_json: String,
    pub payload_blob: Vec<u8>,
}

/// Generates one deterministic chaotic ledger row at index `seq` from `seed` and `profile`.
pub fn generate_order_at(seed: u64, seq: usize, profile: DatasetProfile) -> ChaoticOrder {
    generate_order_with_id(seed, seq as i64 + 1, seq, profile)
}

fn generate_order_with_id(
    seed: u64,
    order_id: i64,
    seq: usize,
    profile: DatasetProfile,
) -> ChaoticOrder {
    let statuses = ["PENDING", "SETTLED", "DISPUTED", "CANCELLED"];
    let currencies = ["USD", "EUR", "KES", "JPY"];
    let notes = [
        Some("Standard settlement — José García 📦"),
        None,
        Some("Quote \"test\" \\ slash\nmultiline entry — 東京物流"),
        Some("Łukasz Żółć priority wire"),
    ];

    let state = splitmix64(seed ^ (seq as u64).wrapping_add(1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let customer_num = match profile {
        // Hot-key skew: 75% onto cust-000 to stress partition splitters.
        DatasetProfile::Skewed => {
            if seq % 4 < 3 {
                0
            } else {
                (state % 64) as usize + 1
            }
        }
        _ => {
            if seq % 5 < 2 {
                0
            } else {
                (state % 64) as usize + 1
            }
        }
    };
    let status = statuses[(state as usize) % statuses.len()].to_owned();
    let currency = currencies[((state >> 8) as usize) % currencies.len()].to_owned();
    let note = notes[((state >> 16) as usize) % notes.len()].map(str::to_owned);
    let amount_cents = match seq % 7 {
        0 => 0,
        1 => -((state % 50_000) as i64 + 1),
        _ => (state % 10_000_000) as i64 + 100,
    };
    let blob_len = match profile {
        DatasetProfile::WideBlob => {
            if seq % 8 == 0 {
                32_768
            } else {
                4_096
            }
        }
        _ => {
            if seq % 13 == 0 {
                4_096
            } else {
                24
            }
        }
    };
    let payload_blob = vec![((state >> 24) & 0xFF) as u8; blob_len];
    let metadata_json = json!({
        "source": "resplix-sim",
        "seq": seq,
        "profile": match profile {
            DatasetProfile::Ledger => "ledger",
            DatasetProfile::WideBlob => "wide",
            DatasetProfile::Skewed => "skewed",
        },
        "tags": ["ledger", status.to_lowercase(), "📦"],
        "nested": { "skew_bucket": customer_num == 0, "attempt": (seq % 3) + 1 },
    })
    .to_string();

    ChaoticOrder {
        order_id,
        customer_id: format!("cust-{customer_num:03}"),
        status,
        amount_cents,
        currency,
        note,
        metadata_json,
        payload_blob,
    }
}

/// Estimates serialized logical row footprint (column values + fixed tuple overhead) in bytes.
pub fn estimate_order_bytes(row: &ChaoticOrder) -> u64 {
    32 + row.customer_id.len() as u64
        + row.status.len() as u64
        + row.currency.len() as u64
        + row.note.as_ref().map_or(0, |n| n.len() as u64)
        + row.metadata_json.len() as u64
        + row.payload_blob.len() as u64
}

/// Generates a deterministic sequence of chaotic ledger rows from `seed`.
pub fn generate_orders(seed: u64, count: usize) -> Vec<ChaoticOrder> {
    (0..count)
        .map(|seq| generate_order_at(seed, seq, DatasetProfile::Ledger))
        .collect()
}

/// Generates deterministic rows until cumulative estimated bytes meet or exceed `target_bytes`.
pub fn generate_orders_for_bytes(
    seed: u64,
    target_bytes: u64,
    profile: DatasetProfile,
) -> Vec<ChaoticOrder> {
    let mut rows = Vec::new();
    let mut total = 0u64;
    let mut seq = 0usize;
    while total < target_bytes {
        let row = generate_order_at(seed, seq, profile);
        total = total.saturating_add(estimate_order_bytes(&row));
        rows.push(row);
        seq += 1;
    }
    rows
}

fn push_copy_escaped(out: &mut String, text: &str) {
    for ch in text.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            other => out.push(other),
        }
    }
}

/// Appends one PostgreSQL text `COPY ... FROM STDIN` line for `row`.
pub fn encode_copy_row(out: &mut String, row: &ChaoticOrder) {
    let _ = write!(out, "{}\t", row.order_id);
    push_copy_escaped(out, &row.customer_id);
    out.push('\t');
    push_copy_escaped(out, &row.status);
    let _ = write!(out, "\t{}\t", row.amount_cents);
    push_copy_escaped(out, &row.currency);
    out.push('\t');
    match &row.note {
        Some(note) => push_copy_escaped(out, note),
        None => out.push_str("\\N"),
    }
    out.push('\t');
    push_copy_escaped(out, &row.metadata_json);
    out.push_str("\t\\\\x");
    out.push_str(&hex::encode(&row.payload_blob));
    out.push('\n');
}

/// Ensures `schema.resplix_orders` exists and streams deterministic rows via parallel `COPY` workers.
pub async fn seed_orders_copy(
    target_dsn: &str,
    schema: &str,
    seed: u64,
    target: SeedTarget,
    workers: usize,
    reset: bool,
    profile: DatasetProfile,
) -> Result<SeedStats, Box<dyn std::error::Error + Send + Sync>> {
    let started = Instant::now();
    let workers = workers.max(1);
    let setup_client = connect(target_dsn).await?;
    let q_schema = quote_identifier(schema);
    let q_table = format!("{q_schema}.\"resplix_orders\"");
    setup_client
        .batch_execute(&format!("CREATE SCHEMA IF NOT EXISTS {q_schema};"))
        .await?;
    if reset {
        setup_client
            .batch_execute(&format!("DROP TABLE IF EXISTS {q_table};"))
            .await?;
    }
    setup_client
        .batch_execute(&format!(
            "CREATE TABLE IF NOT EXISTS {q_table} (
                order_id bigint PRIMARY KEY,
                customer_id text NOT NULL,
                status text NOT NULL,
                amount_cents bigint NOT NULL,
                currency text NOT NULL,
                note text,
                metadata jsonb NOT NULL,
                payload bytea NOT NULL,
                updated_at timestamptz NOT NULL DEFAULT now()
            );"
        ))
        .await?;

    let base_id: i64 = setup_client
        .query_one(
            &format!("SELECT COALESCE(MAX(order_id), 0) FROM {q_table}"),
            &[],
        )
        .await?
        .get(0);
    drop(setup_client);

    let copy_sql = format!(
        "COPY {q_table} (order_id, customer_id, status, amount_cents, currency, note, metadata, payload) FROM STDIN"
    );
    let (tx, rx) = mpsc::channel::<Bytes>(workers * 2);
    let rx = Arc::new(tokio::sync::Mutex::new(rx));
    let inserted_rows = Arc::new(AtomicU64::new(0));
    let inserted_bytes = Arc::new(AtomicU64::new(0));
    let producer_rows = Arc::clone(&inserted_rows);
    let producer_bytes = Arc::clone(&inserted_bytes);

    let producer = tokio::spawn(async move {
        let mut seq = 0usize;
        let mut total_bytes = 0u64;
        let mut batch = String::with_capacity(2 * 1024 * 1024);
        let mut batch_rows = 0u64;
        let mut batch_est_bytes = 0u64;
        const BATCH_FLUSH_BYTES: usize = 2 * 1024 * 1024;

        loop {
            let done = match target {
                SeedTarget::Rows(max_rows) => seq >= max_rows,
                SeedTarget::Bytes(max_bytes) => total_bytes >= max_bytes,
            };
            if done {
                break;
            }
            let row = generate_order_with_id(seed, base_id + seq as i64 + 1, seq, profile);
            let est = estimate_order_bytes(&row);
            encode_copy_row(&mut batch, &row);
            total_bytes = total_bytes.saturating_add(est);
            batch_est_bytes = batch_est_bytes.saturating_add(est);
            batch_rows += 1;
            seq += 1;

            if batch.len() >= BATCH_FLUSH_BYTES {
                let chunk = Bytes::from(std::mem::take(&mut batch));
                batch.reserve(BATCH_FLUSH_BYTES);
                producer_rows.fetch_add(batch_rows, Ordering::Relaxed);
                producer_bytes.fetch_add(batch_est_bytes, Ordering::Relaxed);
                batch_rows = 0;
                batch_est_bytes = 0;
                if tx.send(chunk).await.is_err() {
                    break;
                }
            }
        }
        if !batch.is_empty() {
            producer_rows.fetch_add(batch_rows, Ordering::Relaxed);
            producer_bytes.fetch_add(batch_est_bytes, Ordering::Relaxed);
            let _ = tx.send(Bytes::from(batch)).await;
        }
    });

    let mut handles = Vec::with_capacity(workers);
    for _ in 0..workers {
        let dsn = target_dsn.to_owned();
        let sql = copy_sql.clone();
        let rx = Arc::clone(&rx);
        handles.push(tokio::spawn(async move {
            let client = connect(&dsn).await?;
            loop {
                let maybe_chunk = {
                    let mut guard = rx.lock().await;
                    guard.recv().await
                };
                let Some(chunk) = maybe_chunk else {
                    break;
                };
                let sink = client.copy_in(&sql).await?;
                let mut sink = pin!(sink);
                sink.send(chunk).await?;
                sink.finish().await?;
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        }));
    }

    producer.await?;
    for handle in handles {
        handle.await??;
    }

    Ok(SeedStats {
        rows_inserted: inserted_rows.load(Ordering::Relaxed),
        approx_bytes: inserted_bytes.load(Ordering::Relaxed),
        elapsed_secs: started.elapsed().as_secs_f64(),
    })
}

/// Creates the `resplix_orders` table in `schema` and seeds `count` deterministic rows.
pub async fn seed_orders(
    client: &Client,
    schema: &str,
    seed: u64,
    count: usize,
    reset: bool,
) -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
    let q_schema = quote_identifier(schema);
    let q_table = format!("{q_schema}.\"resplix_orders\"");
    client
        .batch_execute(&format!("CREATE SCHEMA IF NOT EXISTS {q_schema};"))
        .await?;
    if reset {
        client
            .batch_execute(&format!("DROP TABLE IF EXISTS {q_table};"))
            .await?;
    }
    client
        .batch_execute(&format!(
            "CREATE TABLE IF NOT EXISTS {q_table} (
                order_id bigint PRIMARY KEY,
                customer_id text NOT NULL,
                status text NOT NULL,
                amount_cents bigint NOT NULL,
                currency text NOT NULL,
                note text,
                metadata jsonb NOT NULL,
                payload bytea NOT NULL,
                updated_at timestamptz NOT NULL DEFAULT now()
            );"
        ))
        .await?;

    let rows = generate_orders(seed, count);
    let insert_sql = format!(
        "INSERT INTO {q_table}
         (order_id, customer_id, status, amount_cents, currency, note, metadata, payload)
         VALUES ($1, $2, $3, $4, $5, $6, $7::text::jsonb, $8)
         ON CONFLICT (order_id) DO NOTHING"
    );
    let stmt = client.prepare(&insert_sql).await?;
    for row in &rows {
        client
            .execute(
                &stmt,
                &[
                    &row.order_id,
                    &row.customer_id,
                    &row.status,
                    &row.amount_cents,
                    &row.currency,
                    &row.note,
                    &row.metadata_json,
                    &row.payload_blob,
                ],
            )
            .await?;
    }
    Ok(rows.len())
}

/// Runs a deterministic mix of INSERT, UPDATE, and DELETE mutations to drive WAL/CDC capture.
pub async fn run_cdc_mutations(
    client: &Client,
    schema: &str,
    seed: u64,
    rounds: usize,
) -> Result<(usize, usize, usize), Box<dyn std::error::Error + Send + Sync>> {
    let q_table = format!("{}.\"resplix_orders\"", quote_identifier(schema));
    let base_id: i64 = client
        .query_one(
            &format!("SELECT COALESCE(MAX(order_id), 0) FROM {q_table}"),
            &[],
        )
        .await?
        .get(0);

    let (mut inserts, mut updates, mut deletes) = (0usize, 0usize, 0usize);
    let mut state = seed ^ 0xD1B5_4A32_D192_ED03;
    for step in 0..rounds {
        state = splitmix64(state);
        match step % 3 {
            0 => {
                let id = base_id + (inserts as i64) + 1;
                let note = format!("CDC insert #{step} — café 🚀");
                let meta = json!({"cdc_step": step, "op": "insert"}).to_string();
                client
                    .execute(
                        &format!(
                            "INSERT INTO {q_table}
                             (order_id, customer_id, status, amount_cents, currency, note, metadata, payload)
                             VALUES ($1, 'cust-cdc', 'PENDING', $2, 'USD', $3, $4::text::jsonb, $5)"
                        ),
                        &[
                            &id,
                            &((state % 50_000) as i64 + 1),
                            &note,
                            &meta,
                            &vec![0xABu8; 32],
                        ],
                    )
                    .await?;
                inserts += 1;
            }
            1 if base_id > 0 => {
                let target_id = ((state % base_id as u64) as i64) + 1;
                let meta = json!({"cdc_step": step, "op": "update"}).to_string();
                client
                    .execute(
                        &format!(
                            "UPDATE {q_table}
                             SET status = 'SETTLED', metadata = metadata || $2::text::jsonb, updated_at = now()
                             WHERE order_id = $1"
                        ),
                        &[&target_id, &meta],
                    )
                    .await?;
                updates += 1;
            }
            _ if base_id > 1 => {
                let target_id = ((state % base_id as u64) as i64) + 1;
                client
                    .execute(
                        &format!("DELETE FROM {q_table} WHERE order_id = $1"),
                        &[&target_id],
                    )
                    .await?;
                deletes += 1;
            }
            _ => {}
        }
    }
    Ok((inserts, updates, deletes))
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_deterministic_chaotic_orders() {
        let a = generate_orders(42, 32);
        let b = generate_orders(42, 32);
        assert_eq!(a, b);
        assert_ne!(a, generate_orders(43, 32));
        assert!(a.iter().any(|row| row.note.is_none()));
        assert!(a.iter().any(|row| row.amount_cents <= 0));
        assert!(a.iter().any(|row| row.payload_blob.len() == 4096));
        assert!(a.iter().filter(|row| row.customer_id == "cust-000").count() >= 12);
    }

    #[test]
    fn parses_human_byte_sizes_and_reaches_target_bytes() {
        assert_eq!(parse_byte_size("512").unwrap(), 512);
        assert_eq!(parse_byte_size("16MB").unwrap(), 16_000_000);
        assert_eq!(parse_byte_size("2MiB").unwrap(), 2 * 1024 * 1024);
        assert_eq!(parse_byte_size("20GB").unwrap(), 20_000_000_000);
        assert!(parse_byte_size("10XB").is_err());

        let sized = generate_orders_for_bytes(99, 64 * 1024, DatasetProfile::WideBlob);
        let total: u64 = sized.iter().map(estimate_order_bytes).sum();
        assert!(total >= 64 * 1024);
        assert!(!sized.is_empty());
    }

    #[test]
    fn encodes_copy_row_with_escapes_nulls_and_hex_bytea() {
        let rows = generate_orders(7, 4);
        let mut buf = String::new();
        for row in &rows {
            encode_copy_row(&mut buf, row);
        }
        assert!(buf.contains("\\N\t"));
        assert!(buf.contains("\\n"));
        assert!(buf.contains("\\\\ slash"));
        assert!(buf.contains("\t\\\\x"));
    }
}
