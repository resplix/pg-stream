use blake3;
use bytes::BytesMut;
use futures::{SinkExt, StreamExt};
use md5::{Digest as Md5Digest, Md5};
use std::io::Write;
use std::ops::RangeInclusive;
use std::path::Path;
use std::pin::pin;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio_postgres::{Client, IsolationLevel};

use crate::pg;
use crate::receipts::{Claim, Migration};
use crate::shard::{self, Checkpoint, STATUS_COMPLETE, Shard};
use crate::snapshot;

// ---------------------------------------------------------------------------
// Merkle tree & BatchHasher
// ---------------------------------------------------------------------------

pub fn hash_pair(left: &[u8], right: &[u8]) -> Vec<u8> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(left);
    hasher.update(right);
    hasher.finalize().as_bytes().to_vec()
}

pub fn merkle_root(mut hashes: Vec<Vec<u8>>) -> Vec<u8> {
    if hashes.is_empty() {
        return Vec::new();
    }
    while hashes.len() > 1 {
        if hashes.len() % 2 == 1 {
            let last = hashes.last().unwrap().clone();
            hashes.push(last);
        }
        let mut next = Vec::with_capacity(hashes.len() / 2);
        for chunk in hashes.chunks(2) {
            next.push(hash_pair(&chunk[0], &chunk[1]));
        }
        hashes = next;
    }
    hashes.into_iter().next().unwrap()
}

pub fn build_merkle_root_from_leaves(leaves: Vec<Vec<u8>>) -> String {
    if leaves.is_empty() {
        return String::new();
    }
    hex::encode(merkle_root(leaves))
}

#[derive(Debug, Default, Clone)]
pub struct BatchHasher {
    batch_roots: Vec<Vec<u8>>,
}

impl BatchHasher {
    pub fn new() -> Self {
        Self {
            batch_roots: Vec::new(),
        }
    }

    pub fn add(&mut self, hex_root: &str) {
        if hex_root.is_empty() {
            return;
        }
        match hex::decode(hex_root) {
            Ok(b) => self.batch_roots.push(b),
            Err(_) => {
                let mut hasher = blake3::Hasher::new();
                hasher.update(hex_root.as_bytes());
                self.batch_roots.push(hasher.finalize().as_bytes().to_vec());
            }
        }
    }

    pub fn root(&self) -> String {
        if self.batch_roots.is_empty() {
            return String::new();
        }
        hex::encode(merkle_root(self.batch_roots.clone()))
    }
}

// ---------------------------------------------------------------------------
// Migration types & configuration
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct Config {
    pub source_dsn: String,
    pub target_dsn: String,
    pub schema: String,
    pub tables: Vec<String>,
    pub num_shards: usize,
    pub batch_blocks: u32,
    pub checkpoint_dir: String,
    pub workers: usize,
}

#[derive(Debug, Clone)]
pub struct ShardResult {
    pub shard: Shard,
    pub rows_migrated: i64,
    pub error: Option<String>,
}

// ---------------------------------------------------------------------------
// Migration runner
// ---------------------------------------------------------------------------

pub async fn migrate(
    cfg: Config,
) -> Result<Vec<ShardResult>, Box<dyn std::error::Error + Send + Sync>> {
    let migration_id = local_migration_id(&cfg)?;
    run(cfg, migration_id).await
}

/// Streams batches to the target and commits an apply receipt with each batch.
/// The source tables must remain unchanged across attempts with the same ID.
pub async fn migrate_with_receipts(
    cfg: Config,
    migration_id: String,
) -> Result<Vec<ShardResult>, Box<dyn std::error::Error + Send + Sync>> {
    run(cfg, migration_id).await
}

fn local_migration_id(cfg: &Config) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let directory = Path::new(&cfg.checkpoint_dir);
    std::fs::create_dir_all(directory)?;
    let mut hasher = blake3::Hasher::new();
    let source_ep: tokio_postgres::Config = cfg.source_dsn.parse()?;
    let target_ep: tokio_postgres::Config = cfg.target_dsn.parse()?;
    let scope = serde_json::to_vec(&(
        format!("{:?}:{:?}", source_ep.get_hosts(), source_ep.get_ports()),
        format!("{:?}:{:?}", target_ep.get_hosts(), target_ep.get_ports()),
        &cfg.schema,
        &cfg.tables,
    ))?;
    hasher.update(&scope);
    let key = hasher.finalize().to_hex();
    let marker = directory.join(format!(".pg-stream-{key}.id"));
    match std::fs::read_to_string(&marker) {
        Ok(id) => return Ok(id),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    if directory.join(&cfg.schema).try_exists()? {
        return Err(std::io::Error::other(
            "legacy migration checkpoints cannot prove which batches committed; use a fresh target and checkpoint directory",
        ).into());
    }

    let mut stage = tempfile::Builder::new()
        .prefix("pg-stream-")
        .rand_bytes(20)
        .tempfile_in(directory)?;
    let id = stage
        .path()
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| std::io::Error::other("could not create migration ID"))?
        .to_owned();
    stage.write_all(id.as_bytes())?;
    stage.as_file().sync_all()?;
    match stage.persist_noclobber(&marker) {
        Ok(_) => {}
        Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.into()),
    }
    #[cfg(unix)]
    std::fs::File::open(directory)?.sync_all()?;
    Ok(std::fs::read_to_string(marker)?)
}

async fn run(
    mut cfg: Config,
    migration_id: String,
) -> Result<Vec<ShardResult>, Box<dyn std::error::Error + Send + Sync>> {
    if cfg.batch_blocks == 0 {
        cfg.batch_blocks = 100;
    }
    if cfg.num_shards < 1 {
        cfg.num_shards = 1;
    }
    let mut workers = cfg.workers;
    if workers < 1 {
        workers = cfg.num_shards;
    }

    // 1. Source connection for snapshot export and catalog queries.
    let src_conn = pg::connect(&cfg.source_dsn).await?;

    // 2. Export snapshot. Must remain open until all workers complete.
    let snapshot_id = snapshot::export_snapshot(&src_conn).await?;
    tracing::info!(snapshot = %snapshot_id, "migrate: snapshot exported");

    // 3. Determine tables.
    let tables = if cfg.tables.is_empty() {
        pg::list_user_tables(&src_conn, &cfg.schema).await?
    } else {
        cfg.tables.clone()
    };
    tracing::info!(count = tables.len(), schema = %cfg.schema, "migrate: table(s) found");

    // 4. Plan shards.
    let mut all_shards = Vec::new();
    for table in &tables {
        let cr = pg::get_ctid_range(&src_conn, &cfg.schema, table).await?;
        let shards = shard::plan(
            &cfg.schema,
            table,
            cr.min_block,
            cr.max_block,
            cfg.num_shards,
        );
        tracing::info!(
            table = %format!("{}.{}", cfg.schema, table),
            blocks = cr.total_blocks,
            shards = shards.len(),
            est_rows = cr.estimated_rows,
            "planned shards"
        );
        all_shards.extend(shards);
    }

    let migration = Migration::prepare(migration_id, &cfg, &src_conn, &tables, &all_shards).await?;

    // 5. Worker pool
    let total_shards = all_shards.len();
    let (tx, rx) = tokio::sync::mpsc::channel::<Shard>(total_shards.max(1));
    for s in all_shards {
        let _ = tx.send(s).await;
    }
    drop(tx);

    let rx = Arc::new(Mutex::new(rx));
    let (res_tx, mut res_rx) = tokio::sync::mpsc::channel::<ShardResult>(total_shards.max(1));

    let mut handles = Vec::new();
    for _ in 0..workers {
        let rx = Arc::clone(&rx);
        let res_tx = res_tx.clone();
        let cfg = cfg.clone();
        let snap_id = snapshot_id.clone();
        let migration = migration.clone();

        let handle = tokio::spawn(async move {
            loop {
                let s = {
                    let mut lock = rx.lock().await;
                    lock.recv().await
                };
                match s {
                    Some(shard) => {
                        let res =
                            migrate_one_shard(cfg.clone(), snap_id.clone(), shard, &migration)
                                .await;
                        let _ = res_tx.send(res).await;
                    }
                    None => break,
                }
            }
        });
        handles.push(handle);
    }
    drop(res_tx);

    for h in handles {
        h.await?;
    }

    // 6. Rollback snapshot transaction on source
    let _ = snapshot::rollback(&src_conn).await;

    let mut out = Vec::new();
    while let Some(r) = res_rx.recv().await {
        if let Some(ref err) = r.error {
            tracing::warn!("WARN: {} failed: {}", r.shard, err);
            eprintln!("WARN: {} failed: {}", r.shard, err);
        } else {
            tracing::info!("OK:   {} — {} rows", r.shard, r.rows_migrated);
            println!("OK:   {} — {} rows", r.shard, r.rows_migrated);
        }
        out.push(r);
    }

    Ok(out)
}

async fn migrate_one_shard(
    cfg: Config,
    snapshot_id: String,
    s: Shard,
    migration: &Migration,
) -> ShardResult {
    let mut cp = Checkpoint::new_from_shard(&s);

    // 2. Source connection with snapshot
    let src_conn = match pg::connect(&cfg.source_dsn).await {
        Ok(c) => c,
        Err(e) => {
            return ShardResult {
                shard: s,
                rows_migrated: cp.rows_migrated,
                error: Some(format!("connect source: {}", e)),
            };
        }
    };
    if let Err(e) = snapshot::set_snapshot(&src_conn, &snapshot_id).await {
        return ShardResult {
            shard: s,
            rows_migrated: cp.rows_migrated,
            error: Some(format!("set snapshot: {}", e)),
        };
    }

    // 3. Target connection
    let mut dst_conn = match pg::connect(&cfg.target_dsn).await {
        Ok(c) => c,
        Err(e) => {
            return ShardResult {
                shard: s,
                rows_migrated: cp.rows_migrated,
                error: Some(format!("connect target: {}", e)),
            };
        }
    };

    // Disable triggers and foreign keys for session to allow parallel load
    if let Err(e) = dst_conn
        .simple_query("SET session_replication_role = 'replica'")
        .await
    {
        return ShardResult {
            shard: s,
            rows_migrated: cp.rows_migrated,
            error: Some(format!("set session_replication_role: {}", e)),
        };
    }

    // 4. Get column names
    let cols = match pg::get_column_names(&src_conn, &s.schema, &s.table).await {
        Ok(cols) => cols,
        Err(e) => {
            return ShardResult {
                shard: s,
                rows_migrated: cp.rows_migrated,
                error: Some(format!("get column names: {}", e)),
            };
        }
    };

    // Destination receipts are authoritative, including on the first batch.
    let mut resume_block = s.start_block;
    while resume_block <= s.end_block {
        let batch_end = resume_block
            .saturating_add(cfg.batch_blocks - 1)
            .min(s.end_block);
        let range = resume_block..=batch_end;
        let batch = copy_with_receipt(&src_conn, &mut dst_conn, &s, &cols, range, migration).await;
        let n = match batch {
            Ok((n, _)) => n,
            Err(e) => {
                return ShardResult {
                    shard: s,
                    rows_migrated: cp.rows_migrated,
                    error: Some(format!("batch [{}-{}]: {}", resume_block, batch_end, e)),
                };
            }
        };

        cp.rows_migrated += n;
        if n > 0 {
            tracing::info!(
                "{}: batch [{}-{}] -> {} rows (cumulative {})",
                s,
                resume_block,
                batch_end,
                n,
                cp.rows_migrated
            );
        }
        if batch_end == s.end_block {
            break;
        }
        resume_block = batch_end + 1;
    }

    let _ = snapshot::rollback(&src_conn).await;

    ShardResult {
        shard: s,
        rows_migrated: cp.rows_migrated,
        error: None,
    }
}

async fn copy_with_receipt(
    source: &Client,
    target: &mut Client,
    shard: &Shard,
    columns: &[String],
    range: RangeInclusive<u32>,
    migration: &Migration,
) -> Result<(i64, String), Box<dyn std::error::Error + Send + Sync>> {
    let tx = target
        .build_transaction()
        .isolation_level(IsolationLevel::ReadCommitted)
        .start()
        .await?;
    // Wait for durable local WAL even if the target role defaults to async commit.
    tx.batch_execute("SET LOCAL synchronous_commit = on")
        .await?;
    match migration.claim(&tx, shard, &range).await? {
        Claim::Committed { rows, hash } => {
            tx.rollback().await?;
            Ok((rows, hash))
        }
        Claim::New => {
            let (rows, hash) = copy_batch(
                source,
                tx.client(),
                &shard.schema,
                &shard.table,
                columns,
                *range.start(),
                *range.end(),
            )
            .await?;
            migration.finish(&tx, shard, &range, rows, &hash).await?;
            #[cfg(feature = "physical-chaos")]
            crate::wal::capture::barrier("migration_before_commit")?;
            tx.commit().await?;
            #[cfg(feature = "physical-chaos")]
            crate::wal::capture::barrier("migration_after_commit")?;
            Ok((rows, hash))
        }
    }
}

/// Copies one block range from source to target using PostgreSQL COPY BINARY.
async fn copy_batch(
    src_conn: &Client,
    dst_conn: &Client,
    schema: &str,
    table: &str,
    cols: &[String],
    start_block: u32,
    end_block: u32,
) -> Result<(i64, String), Box<dyn std::error::Error + Send + Sync>> {
    let quoted_cols: Vec<String> = cols.iter().map(|c| pg::quote_identifier(c)).collect();
    let col_list = quoted_cols.join(", ");
    let relation = format!(
        "{}.{}",
        pg::quote_identifier(schema),
        pg::quote_identifier(table)
    );

    let src_query = format!(
        "COPY (SELECT {} FROM {} WHERE ctid >= '({},0)'::tid AND ctid <= '({},65535)'::tid) TO STDOUT (FORMAT BINARY)",
        col_list, relation, start_block, end_block
    );
    let dst_query = format!(
        "COPY {} ({}) FROM STDIN (FORMAT BINARY)",
        relation, col_list
    );

    let src_stream = src_conn.copy_out(&src_query).await?;
    let dst_sink = dst_conn.copy_in(&dst_query).await?;
    // Wrap both the stream and sink with `pin!`
    let mut src_stream = pin!(src_stream);
    let mut dst_sink = pin!(dst_sink);
    let mut buffer = BytesMut::new();

    while let Some(chunk_res) = src_stream.next().await {
        let chunk = chunk_res?;
        dst_sink.send(chunk.clone()).await?;
        buffer.extend_from_slice(&chunk);
    }
    let n = dst_sink.finish().await? as i64;

    if n == 0 || buffer.is_empty() {
        return Ok((0, String::new()));
    }

    // Extract rows from binary buffer to calculate Merkle root
    let row_slices = extract_binary_copy_rows(&buffer);
    let mut leaf_hashes = Vec::with_capacity(row_slices.len());
    for row in row_slices {
        let mut hasher = blake3::Hasher::new();
        hasher.update(row);
        leaf_hashes.push(hasher.finalize().as_bytes().to_vec());
    }

    let merkle_root_hex = if leaf_hashes.is_empty() {
        // Fallback: hash the batch buffer
        let mut hasher = blake3::Hasher::new();
        hasher.update(&buffer);
        hex::encode(hasher.finalize().as_bytes())
    } else {
        build_merkle_root_from_leaves(leaf_hashes)
    };

    Ok((n, merkle_root_hex))
}

fn extract_binary_copy_rows(data: &[u8]) -> Vec<&[u8]> {
    let mut rows = Vec::new();
    if data.len() < 19 {
        return rows;
    }
    if &data[0..11] != b"PGCOPY\n\xff\r\n\0" {
        return rows;
    }
    let ext_len = u32::from_be_bytes(data[15..19].try_into().unwrap()) as usize;
    let mut pos = 19 + ext_len;

    while pos + 2 <= data.len() {
        let field_count = i16::from_be_bytes(data[pos..pos + 2].try_into().unwrap());
        if field_count == -1 {
            break;
        }
        let row_start = pos;
        pos += 2;
        let mut valid = true;
        for _ in 0..field_count {
            if pos + 4 > data.len() {
                valid = false;
                break;
            }
            let field_len = i32::from_be_bytes(data[pos..pos + 4].try_into().unwrap());
            pos += 4;
            if field_len > 0 {
                let flen = field_len as usize;
                if pos + flen > data.len() {
                    valid = false;
                    break;
                }
                pos += flen;
            }
        }
        if !valid {
            break;
        }
        rows.push(&data[row_start..pos]);
    }
    rows
}

// ---------------------------------------------------------------------------
// Verification
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct VerifyResult {
    pub table: String,
    pub src_rows: i64,
    pub dst_rows: i64,
    pub rows_match: bool,
    pub src_checksum: String,
    pub dst_checksum: String,
    pub sum_match: bool,
}

pub async fn verify_all_tables(
    src_dsn: &str,
    dst_dsn: &str,
    schema: &str,
) -> Result<Vec<VerifyResult>, Box<dyn std::error::Error + Send + Sync>> {
    verify_all_tables_with_callback(src_dsn, dst_dsn, schema, |_| {}).await
}

/// Verify tables one at a time and invoke `on_result` as soon as each table is
/// checked. This lets command-line callers show useful output during long
/// verification runs without changing the result-collecting API.
pub async fn verify_all_tables_with_callback<F>(
    src_dsn: &str,
    dst_dsn: &str,
    schema: &str,
    mut on_result: F,
) -> Result<Vec<VerifyResult>, Box<dyn std::error::Error + Send + Sync>>
where
    F: FnMut(&VerifyResult),
{
    let src_conn = pg::connect(src_dsn).await?;
    let dst_conn = pg::connect(dst_dsn).await?;

    let tables = pg::list_user_tables(&src_conn, schema).await?;
    let mut results = Vec::new();

    for table in tables {
        let res = match verify_table(&src_conn, &dst_conn, schema, &table).await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!("verify table {} failed: {}", table, e);
                VerifyResult {
                    table: table.clone(),
                    src_rows: 0,
                    dst_rows: 0,
                    rows_match: false,
                    src_checksum: String::new(),
                    dst_checksum: String::new(),
                    sum_match: false,
                }
            }
        };
        on_result(&res);
        results.push(res);
    }

    Ok(results)
}

pub async fn verify_table(
    src_conn: &Client,
    dst_conn: &Client,
    schema: &str,
    table: &str,
) -> Result<VerifyResult, Box<dyn std::error::Error + Send + Sync>> {
    let src_count = row_count(src_conn, schema, table).await?;
    let dst_count = row_count(dst_conn, schema, table).await?;

    let src_sum = table_checksum(src_conn, schema, table).await?;
    let dst_sum = table_checksum(dst_conn, schema, table).await?;

    Ok(VerifyResult {
        table: table.to_string(),
        src_rows: src_count,
        dst_rows: dst_count,
        rows_match: src_count == dst_count,
        src_checksum: src_sum.clone(),
        dst_checksum: dst_sum.clone(),
        sum_match: src_sum == dst_sum,
    })
}

async fn row_count(
    client: &Client,
    schema: &str,
    table: &str,
) -> Result<i64, Box<dyn std::error::Error + Send + Sync>> {
    let relation = format!(
        "{}.{}",
        pg::quote_identifier(schema),
        pg::quote_identifier(table)
    );
    let query = format!("SELECT COUNT(*)::bigint FROM {relation}");
    let row = client.query_one(&query, &[]).await?;
    let count: i64 = row.get(0);
    Ok(count)
}

async fn table_checksum(
    client: &Client,
    schema: &str,
    table: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let cols = pg::get_column_names(client, schema, table).await?;
    if cols.is_empty() {
        return Err(format!("table {}.{} has no columns", schema, table).into());
    }
    let relation = format!(
        "{}.{}",
        pg::quote_identifier(schema),
        pg::quote_identifier(table)
    );
    // Order by row text rather than individual columns so types without `<`
    // (such as json, xml, or geometric types) still verify deterministically.
    let query = format!(
        "SELECT md5(row_text) FROM (SELECT t::text AS row_text FROM {relation} t) s ORDER BY row_text"
    );
    let rows = client.query(&query, &[]).await?;
    let mut hasher = Md5::new();
    for row in rows {
        let h: String = row.get(0);
        hasher.update(h.as_bytes());
    }
    Ok(hex::encode(hasher.finalize()))
}

pub fn verify_merkle_roots(
    checkpoint_dir: impl AsRef<Path>,
    schema: &str,
    table: &str,
    num_shards: usize,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    for i in 0..num_shards {
        let cp = Checkpoint::load(&checkpoint_dir, schema, table, i)?;
        if let Some(cp) = cp {
            if cp.status == STATUS_COMPLETE && cp.merkle_root.is_none() && cp.rows_migrated > 0 {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_batch_hasher() {
        let mut bh = BatchHasher::new();
        assert_eq!(bh.root(), "");
        bh.add("deadbeef");
        assert_eq!(bh.root(), "deadbeef");
        bh.add("cafebabe");
        assert_ne!(bh.root(), "deadbeef");
    }
}
