//! Deterministic, human-readable "Resplix Commerce Ledger" dataset and
//! live CDC mutation generator for PostgreSQL testing without external downloads.

use serde_json::json;
use tokio_postgres::Client;

use crate::pg::quote_identifier;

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

/// Generates a deterministic sequence of chaotic ledger rows from `seed`.
pub fn generate_orders(seed: u64, count: usize) -> Vec<ChaoticOrder> {
    let mut state = seed ^ 0x9E37_79B9_7F4A_7C15;
    let mut orders = Vec::with_capacity(count);
    let statuses = ["PENDING", "SETTLED", "DISPUTED", "CANCELLED"];
    let currencies = ["USD", "EUR", "KES", "JPY"];
    let notes = [
        Some("Standard settlement — José García 📦"),
        None,
        Some("Quote \"test\" \\ slash\nmultiline entry — 東京物流"),
        Some("Łukasz Żółć priority wire"),
    ];

    for idx in 0..count {
        state = splitmix64(state);
        // Skew 40% of rows onto hot customer `cust-000` to exercise partition skew.
        let customer_num = if idx % 5 < 2 { 0 } else { (state % 64) as usize + 1 };
        let status = statuses[(state as usize) % statuses.len()].to_owned();
        let currency = currencies[((state >> 8) as usize) % currencies.len()].to_owned();
        let note = notes[((state >> 16) as usize) % notes.len()].map(str::to_owned);
        // Mix negative adjustments, zero-amount holds, and large transfers.
        let amount_cents = match idx % 7 {
            0 => 0,
            1 => -((state % 50_000) as i64 + 1),
            _ => (state % 10_000_000) as i64 + 100,
        };
        let blob_len = if idx % 13 == 0 { 4096 } else { 24 };
        let payload_blob = vec![((state >> 24) & 0xFF) as u8; blob_len];
        let metadata_json = json!({
            "source": "resplix-sim",
            "seq": idx,
            "tags": ["ledger", status.to_lowercase(), "📦"],
            "nested": { "skew_bucket": customer_num == 0, "attempt": (idx % 3) + 1 },
        })
        .to_string();

        orders.push(ChaoticOrder {
            order_id: idx as i64 + 1,
            customer_id: format!("cust-{customer_num:03}"),
            status,
            amount_cents,
            currency,
            note,
            metadata_json,
            payload_blob,
        });
    }
    orders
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
}
