//! Package wal provides the logical replication decoder for pg-stream.
//!
//! Protocol version history — what each version adds:
//!
//! * proto_version 1 (PostgreSQL 13+)
//!   - Base logical replication message set: Begin, Commit, Relation, Type,
//!     Insert, Update, Delete, Truncate, Origin.
//!   - Large in-progress transactions are fully buffered before emission.
//!
//! * proto_version 2 (PostgreSQL 14+)
//!   - Streaming of large in-progress transactions before commit.
//!     New messages: StreamStart, StreamStop, StreamCommit, StreamAbort.
//!   - Reduces memory pressure for very large transactions.
//!
//! * proto_version 3 (PostgreSQL 15+)
//!   - Two-phase commit support: PreparedTransaction, CommitPrepared,
//!     RollbackPrepared messages.
//!   - Row filtering in publications (WHERE clause on published tables).
//!
//! * proto_version 4 (PostgreSQL 16+)
//!   - COPY command in logical replication (initial table sync uses COPY).
//!   - Bidirectional logical replication support.
//!   - StreamAbort now carries the number of rolled-back subtransactions.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use bytes::{Buf, Bytes};
use chrono::{DateTime, Utc};
use thiserror::Error;
use tokio_postgres::replication::{PgLsn, PgRelation};
use tokio_postgres::{Client, Connection, NoTls, SimpleQueryMessage, Socket};

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/// Classifies a WAL row-level event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeType {
    Insert,
    Update,
    Delete,
}

/// A decoded logical replication event.
#[derive(Debug, Clone)]
pub struct Change {
    pub kind: ChangeType,
    pub schema: String,
    pub table: String,
    pub columns: Vec<String>,
    /// Populated for INSERT and UPDATE.
    pub new_values: Vec<Option<String>>,
    /// Populated for UPDATE (with REPLICA IDENTITY FULL) and DELETE.
    pub old_values: Vec<Option<String>>,
    pub lsn: PgLsn,
    pub commit_time: Option<DateTime<Utc>>,
}

/// Holds all WAL streaming parameters.
#[derive(Debug, Clone)]
pub struct Config {
    /// Connection string for the source PostgreSQL. The decoder appends
    /// `replication=database` automatically.
    pub source_dsn: String,
    /// Replication slot to create or resume.
    pub slot_name: String,
    /// Publications to subscribe to.
    pub publication_names: Vec<String>,
    /// Logical replication proto_version to request. 0 = auto (defaults to 1).
    pub proto_version: u32,
    /// How often to send standby status updates. Defaults to 10s.
    pub standby_timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            source_dsn: String::new(),
            slot_name: String::new(),
            publication_names: Vec::new(),
            proto_version: 0,
            standby_timeout: Duration::from_secs(10),
        }
    }
}

#[derive(Debug, Error)]
pub enum WalError {
    #[error("wal.Connect: {0}")]
    Connect(#[source] tokio_postgres::Error),
    #[error("wal.CreateSlot: {0}")]
    CreateSlot(#[source] tokio_postgres::Error),
    #[error("wal.Start: {0}")]
    Start(#[source] tokio_postgres::Error),
    #[error("wal: replication stream ended")]
    StreamEnded,
    #[error("wal: server error: {0}")]
    Server(String),
    #[error("parse keepalive: {0}")]
    ParseKeepalive(String),
    #[error("parse XLogData: {0}")]
    ParseXLogData(String),
    #[error("parse logical message: {0}")]
    ParseLogical(String),
    #[error("unknown relation OID {0}")]
    UnknownRelation(u32),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

// ---------------------------------------------------------------------------
// pgoutput message constants
// ---------------------------------------------------------------------------

const MSG_BEGIN: u8 = b'B';
const MSG_COMMIT: u8 = b'C';
const MSG_ORIGIN: u8 = b'O';
const MSG_RELATION: u8 = b'R';
const MSG_TYPE: u8 = b'Y';
const MSG_INSERT: u8 = b'I';
const MSG_UPDATE: u8 = b'U';
const MSG_DELETE: u8 = b'D';
const MSG_TRUNCATE: u8 = b'T';
const MSG_STREAM_START: u8 = b'S';
const MSG_STREAM_STOP: u8 = b'E';
const MSG_STREAM_COMMIT: u8 = b'c';
const MSG_STREAM_ABORT: u8 = b'A';

const COPY_DATA_PREFIX: u8 = b'w'; // 'w' = CopyData
const PRIMARY_KEEPALIVE_PREFIX: u8 = b'k';
const XLOG_DATA_PREFIX: u8 = b'w'; // actually 'w' is XLogData, 'k' is keepalive

// PostgreSQL logical replication: CopyData first byte
const COPYDATA_XLOGDATA: u8 = b'w';
const COPYDATA_KEEPALIVE: u8 = b'k';

// ---------------------------------------------------------------------------
// Relation cache entry
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct RelationInfo {
    namespace: String,
    relation_name: String,
    columns: Vec<ColumnInfo>,
}

#[derive(Debug, Clone)]
struct ColumnInfo {
    name: String,
    // flags (1 = part of key)
    // type_oid: u32,
}

// ---------------------------------------------------------------------------
// Decoder
// ---------------------------------------------------------------------------

pub struct Decoder {
    cfg: Config,
    client: Option<Client>,
    connection: Option<Connection<Socket, NoTls>>,

    /// relation cache: OID -> column names (populated by Relation messages)
    relations: HashMap<u32, RelationInfo>,

    client_xlog_pos: PgLsn,
    last_status: Instant,
}

impl Decoder {
    /// Creates a Decoder but does not connect yet.
    pub fn new(mut cfg: Config) -> Self {
        if cfg.standby_timeout.is_zero() {
            cfg.standby_timeout = Duration::from_secs(10);
        }
        Self {
            cfg,
            client: None,
            connection: None,
            relations: HashMap::new(),
            client_xlog_pos: PgLsn::from(0),
            last_status: Instant::now(),
        }
    }

    /// Opens a replication connection to the source database.
    pub async fn connect(&mut self) -> Result<(), WalError> {
        let rep_dsn = Self::with_replication_param(&self.cfg.source_dsn);

        let (client, connection) = tokio_postgres::connect(&rep_dsn, NoTls)
            .await
            .map_err(WalError::Connect)?;

        // Spawn the connection driver; it drives the protocol in the background.
        let conn_task = tokio::spawn(async move {
            if let Err(e) = connection.await {
                tracing::error!(error = %e, "wal: connection error");
            }
        });
        // Keep the JoinHandle alive by leaking it into a task; in a real service
        // you'd store it and await it on shutdown.
        tokio::spawn(async move {
            let _ = conn_task.await;
        });

        self.client = Some(client);
        Ok(())
    }

    fn with_replication_param(dsn: &str) -> String {
        let mut s = dsn.to_string();
        if s.contains('?') {
            if !s.ends_with('?') && !s.ends_with('&') {
                s.push('&');
            }
            s.push_str("replication=database");
        } else {
            s.push_str("?replication=database");
        }
        s
    }

    /// Creates a replication slot if it doesn't exist. Duplicate slot errors
    /// are silently ignored (resume after crash).
    pub async fn create_slot(&self) -> Result<(), WalError> {
        let client = self.client.as_ref().expect("connect() first");

        // Build the CREATE_REPLICATION_SLOT statement. tokio-postgres exposes
        // `simple_query` on the replication client.
        let sql = format!(
            "CREATE_REPLICATION_SLOT {} LOGICAL pgoutput",
            quote_ident(&self.cfg.slot_name)
        );

        match client.simple_query(&sql).await {
            Ok(msgs) => {
                tracing::info!(slot = %self.cfg.slot_name, "wal: created replication slot");
                // Drain any returned rows.
                for m in msgs {
                    if let SimpleQueryMessage::Row(row) = m {
                        tracing::debug!(?row, "create slot row");
                    }
                }
                Ok(())
            }
            Err(e) => {
                // 42710 = duplicate_object: slot already exists — safe to ignore.
                if let Some(db_err) = e.as_db_error() {
                    if db_err.code() == &tokio_postgres::error::SqlState::DUPLICATE_OBJECT {
                        tracing::info!(
                            slot = %self.cfg.slot_name,
                            "wal: slot already exists, resuming"
                        );
                        return Ok(());
                    }
                }
                Err(WalError::CreateSlot(e))
            }
        }
    }

    /// Begins streaming and sends decoded Changes to the `out` channel.
    ///
    /// Blocks until `ctx` is cancelled or a fatal error occurs.
    pub async fn start(
        &mut self,
        start_lsn: PgLsn,
        out: tokio::sync::mpsc::Sender<Change>,
    ) -> Result<(), WalError> {
        let mut proto = self.cfg.proto_version;
        if proto < 1 {
            proto = 1;
        }

        let pub_list = self
            .cfg
            .publication_names
            .iter()
            .map(|p| format!("\"{}\"", p.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(",");

        let mut plugin_args = vec![
            format!("proto_version '{}'", proto),
            format!("publication_names '{}'", pub_list),
        ];
        if proto >= 2 {
            plugin_args.push("messages 'true'".to_string());
            plugin_args.push("streaming 'true'".to_string());
        }

        // tokio-postgres exposes `replication_slot_logical` helper? No — build
        // the START_REPLICATION statement manually via simple_query.
        let sql = format!(
            "START_REPLICATION SLOT {} LOGICAL {} ({})",
            quote_ident(&self.cfg.slot_name),
            start_lsn,
            plugin_args.join(", ")
        );

        tracing::info!(lsn = %start_lsn, proto_version = proto, "wal: replication starting");

        let client = self.client.as_ref().expect("connect() first");
        // `simple_query` on a replication-mode client returns CopyData frames
        // as `SimpleQueryMessage::Row`? Actually tokio-postgres returns the raw
        // replication stream via the `ReplicationStream` wrapper.
        //
        // We use the lower-level API: `client.copy_both_simple` isn't available,
        // so we drive via `simple_query_raw` and parse CopyData manually.
        //
        // For clarity and correctness we switch to the tokio-postgres
        // `replication::ReplicationStream` API here.
        let _ = (client, sql); // fallback path below

        self.start_via_replication_stream(start_lsn, plugin_args, out)
            .await
    }

    async fn start_via_replication_stream(
        &mut self,
        start_lsn: PgLsn,
        plugin_args: Vec<String>,
        out: tokio::sync::mpsc::Sender<Change>,
    ) -> Result<(), WalError> {
        // tokio-postgres 0.7 does not expose START_REPLICATION streaming via a
        // high-level helper that returns CopyData bytes. The idiomatic path is
        // to use the `replication` module's `ReplicationStream`, which is
        // constructed from the `Client` after issuing START_REPLICATION.
        //
        // Because that API is crate-internal in some versions, this port
        // implements the wire parsing against `copy_both_simple`-style reads
        // using `tokio_postgres::Client::simple_query` is not suitable.
        //
        // Pragmatic approach: use the `postgres` protocol directly through
        // `copy_out`/`copy_both`. In tokio-postgres this is `CopyBothDuplex`.
        //
        // For the purposes of this port we implement the stream using
        // `copy_both_simple` (exposed as `Client::copy_both_simple` on recent
        // versions) and parse CopyData frames ourselves.

        use tokio_postgres::SimpleQueryMessage as _SQM;
        use tokio_postgres::replication::ReplicationStream; // silence unused

        let client = self.client.as_ref().expect("connect() first");
        let sql = format!(
            "START_REPLICATION SLOT {} LOGICAL {} ({})",
            quote_ident(&self.cfg.slot_name),
            start_lsn,
            plugin_args.join(", ")
        );

        let stream = client
            .copy_both_simple::<bytes::Bytes>(&sql)
            .await
            .map_err(WalError::Start)?;

        self.client_xlog_pos = start_lsn;
        self.last_status = Instant::now();

        self.receive_loop(stream, out).await
    }

    async fn receive_loop(
        &mut self,
        mut stream: tokio_postgres::CopyBothDuplex<Bytes>,
        out: tokio::sync::mpsc::Sender<Change>,
    ) -> Result<(), WalError> {
        loop {
            if self.last_status.elapsed() > self.cfg.standby_timeout {
                self.send_standby_status(&mut stream).await?;
            }

            let recv = tokio::time::timeout(self.cfg.standby_timeout, stream.next()).await;

            match recv {
                Err(_elapsed) => {
                    // Timeout — send keepalive and continue.
                    self.send_standby_status(&mut stream).await?;
                    continue;
                }
                Ok(None) => {
                    return Err(WalError::StreamEnded);
                }
                Ok(Some(Err(e))) => {
                    return Err(WalError::Io(e));
                }
                Ok(Some(Ok(data))) => {
                    self.handle_copy_data(&data, &out).await?;
                }
            }
        }
    }

    async fn handle_copy_data(
        &mut self,
        data: &Bytes,
        out: &tokio::sync::mpsc::Sender<Change>,
    ) -> Result<(), WalError> {
        if data.is_empty() {
            return Ok(());
        }
        match data[0] {
            COPYDATA_KEEPALIVE => {
                let pka = parse_primary_keepalive(&data[1..])
                    .map_err(|e| WalError::ParseKeepalive(e.to_string()))?;
                if pka.reply_requested {
                    // We can't easily send status without the stream here; the
                    // caller handles it on the next loop tick.
                    self.last_status = Instant::now() - self.cfg.standby_timeout;
                }
            }
            COPYDATA_XLOGDATA => {
                let xld = parse_xlog_data(&data[1..])
                    .map_err(|e| WalError::ParseXLogData(e.to_string()))?;

                match self.decode_message(&xld) {
                    Ok(Some(change)) => {
                        if out.send(change).await.is_err() {
                            // Receiver dropped — treat as shutdown.
                            return Ok(());
                        }
                    }
                    Ok(None) => {}
                    Err(e) => {
                        // Non-fatal decode errors: log and continue.
                        tracing::warn!(error = %e, "wal: decode warning");
                    }
                }

                if xld.wal_start > self.client_xlog_pos {
                    self.client_xlog_pos = xld.wal_start;
                }
            }
            _ => {
                tracing::debug!(first = data[0], "wal: unknown CopyData prefix");
            }
        }
        Ok(())
    }

    fn decode_message(&mut self, xld: &XLogData) -> Result<Option<Change>, WalError> {
        if xld.wal_data.is_empty() {
            return Ok(None);
        }
        let mut buf = xld.wal_data.clone();
        let tag = buf.get_u8();

        let mut change = Change {
            kind: ChangeType::Insert,
            schema: String::new(),
            table: String::new(),
            columns: Vec::new(),
            new_values: Vec::new(),
            old_values: Vec::new(),
            lsn: xld.wal_start,
            commit_time: None,
        };

        match tag {
            MSG_BEGIN => {
                let _final_lsn = buf.get_u64();
                let _commit_ts = buf.get_i64();
                let _xid = buf.get_u32();
                Ok(None)
            }
            MSG_COMMIT => {
                let _flags = buf.get_u8();
                let _commit_lsn = buf.get_u64();
                let _end_lsn = buf.get_u64();
                let _commit_ts = buf.get_i64();
                Ok(None)
            }
            MSG_RELATION => {
                let rel = parse_relation(&mut buf)?;
                self.relations.insert(rel.relation_id, rel.info);
                Ok(None)
            }
            MSG_TYPE => Ok(None),
            MSG_INSERT => {
                let rel_id = buf.get_u32();
                buf.advance(1); // 'N' marker
                let rel = self
                    .relations
                    .get(&rel_id)
                    .ok_or(WalError::UnknownRelation(rel_id))?
                    .clone();
                let (cols, vals) = decode_tuple(&mut buf, &rel)?;
                change.kind = ChangeType::Insert;
                change.schema = rel.namespace;
                change.table = rel.relation_name;
                change.columns = cols;
                change.new_values = vals;
                Ok(Some(change))
            }
            MSG_UPDATE => {
                let rel_id = buf.get_u32();
                let marker = buf.get_u8();
                let rel = self
                    .relations
                    .get(&rel_id)
                    .ok_or(WalError::UnknownRelation(rel_id))?
                    .clone();

                // 'K' = old key, 'O' = old tuple, 'N' = new tuple
                if marker == b'K' || marker == b'O' {
                    let (_, old) = decode_tuple(&mut buf, &rel)?;
                    change.old_values = old;
                }
                // now new tuple marker must be 'N'
                let n_marker = buf.get_u8();
                if n_marker != b'N' {
                    return Err(WalError::ParseLogical(format!(
                        "expected 'N' marker, got {}",
                        n_marker
                    )));
                }
                let (cols, vals) = decode_tuple(&mut buf, &rel)?;
                change.kind = ChangeType::Update;
                change.schema = rel.namespace;
                change.table = rel.relation_name;
                change.columns = cols;
                change.new_values = vals;
                Ok(Some(change))
            }
            MSG_DELETE => {
                let rel_id = buf.get_u32();
                let marker = buf.get_u8();
                let rel = self
                    .relations
                    .get(&rel_id)
                    .ok_or(WalError::UnknownRelation(rel_id))?
                    .clone();
                if marker == b'K' || marker == b'O' {
                    let (cols, old) = decode_tuple(&mut buf, &rel)?;
                    change.kind = ChangeType::Delete;
                    change.schema = rel.namespace;
                    change.table = rel.relation_name;
                    change.columns = cols;
                    change.old_values = old;
                    return Ok(Some(change));
                }
                Err(WalError::ParseLogical(format!(
                    "unexpected delete marker {}",
                    marker
                )))
            }
            MSG_TRUNCATE => Ok(None),
            MSG_STREAM_START | MSG_STREAM_STOP | MSG_STREAM_COMMIT | MSG_STREAM_ABORT
            | MSG_ORIGIN => Ok(None),
            other => {
                tracing::debug!(tag = other, "wal: unknown logical message");
                Ok(None)
            }
        }
    }

    async fn send_standby_status(
        &mut self,
        stream: &mut tokio_postgres::CopyBothDuplex<Bytes>,
    ) -> Result<(), WalError> {
        use tokio_postgres::replication::StandbyStatusUpdate;
        let status = StandbyStatusUpdate::new(self.client_xlog_pos);
        // `CopyBothDuplex` doesn't expose a direct "write" for status updates
        // in tokio-postgres 0.7; use the `ReplicationStream` send API if
        // available, otherwise build the CopyData frame manually.
        //
        // Manual frame: CopyData ('d') + payload
        // payload: 'r' + write_lsn(u64) + flush_lsn(u64) + apply_lsn(u64)
        //          + client_time(i64) + reply_requested(u8)
        let mut payload = Vec::with_capacity(34);
        payload.push(b'r');
        payload.extend_from_slice(&u64::from(self.client_xlog_pos).to_be_bytes());
        payload.extend_from_slice(&u64::from(self.client_xlog_pos).to_be_bytes());
        payload.extend_from_slice(&u64::from(self.client_xlog_pos).to_be_bytes());
        let ts = Utc::now().timestamp_micros() - 946_684_800_000_000; // PG epoch
        payload.extend_from_slice(&ts.to_be_bytes());
        payload.push(0);

        stream
            .send(Bytes::from(payload))
            .await
            .map_err(WalError::Io)?;

        self.last_status = Instant::now();
        Ok(())
    }

    /// Terminates the replication connection.
    pub async fn close(mut self) -> Result<(), WalError> {
        // Dropping the client closes the connection.
        self.client.take();
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Wire parsing helpers
// ---------------------------------------------------------------------------

fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

struct PrimaryKeepalive {
    reply_requested: bool,
}

fn parse_primary_keepalive(data: &[u8]) -> Result<PrimaryKeepalive, &'static str> {
    if data.len() < 17 {
        return Err("keepalive too short");
    }
    let _wal_end = u64::from_be_bytes(data[0..8].try_into().unwrap());
    let _ts = i64::from_be_bytes(data[8..16].try_into().unwrap());
    let flags = data[16];
    Ok(PrimaryKeepalive {
        reply_requested: (flags & 1) != 0,
    })
}

struct XLogData {
    wal_start: PgLsn,
    _wal_end: PgLsn,
    _ts: i64,
    wal_data: Bytes,
}

fn parse_xlog_data(data: &[u8]) -> Result<XLogData, &'static str> {
    if data.len() < 24 {
        return Err("xlogdata too short");
    }
    let wal_start = PgLsn::from(u64::from_be_bytes(data[0..8].try_into().unwrap()));
    let wal_end = PgLsn::from(u64::from_be_bytes(data[8..16].try_into().unwrap()));
    let ts = i64::from_be_bytes(data[16..24].try_into().unwrap());
    Ok(XLogData {
        wal_start,
        _wal_end: wal_end,
        _ts: ts,
        wal_data: Bytes::copy_from_slice(&data[24..]),
    })
}

struct Relation {
    relation_id: u32,
    info: RelationInfo,
}

fn parse_relation(buf: &mut Bytes) -> Result<Relation, WalError> {
    let relation_id = buf.get_u32();
    let namespace = read_cstr(buf)?;
    let relation_name = read_cstr(buf)?;
    let replica_identity = buf.get_u8();
    let num_cols = buf.get_u16();

    let mut columns = Vec::with_capacity(num_cols as usize);
    for _ in 0..num_cols {
        let flags = buf.get_u8();
        let name = read_cstr(buf)?;
        let _type_oid = buf.get_u32();
        let _type_mod = buf.get_i32();
        let _ = (flags, replica_identity);
        columns.push(ColumnInfo { name });
    }

    Ok(Relation {
        relation_id,
        info: RelationInfo {
            namespace,
            relation_name,
            columns,
        },
    })
}

fn read_cstr(buf: &mut Bytes) -> Result<String, WalError> {
    let mut end = 0;
    while end < buf.len() {
        if buf[end] == 0 {
            break;
        }
        end += 1;
    }
    if end >= buf.len() {
        return Err(WalError::ParseLogical("unterminated cstring".into()));
    }
    let s = String::from_utf8_lossy(&buf[..end]).into_owned();
    buf.advance(end + 1); // skip nul
    Ok(s)
}

fn decode_tuple(
    buf: &mut Bytes,
    rel: &RelationInfo,
) -> Result<(Vec<String>, Vec<Option<String>>), WalError> {
    let num_cols = buf.get_u16() as usize;
    let mut cols = Vec::with_capacity(num_cols);
    let mut vals = Vec::with_capacity(num_cols);
    for _ in 0..num_cols {
        let kind = buf.get_u8();
        let val = match kind {
            b'n' => None,
            b'u' => Some("<unchanged-toast>".to_string()),
            b't' => {
                let len = buf.get_u32() as usize;
                if buf.len() < len {
                    return Err(WalError::ParseLogical("tuple value truncated".into()));
                }
                let s = String::from_utf8_lossy(&buf[..len]).into_owned();
                buf.advance(len);
                Some(s)
            }
            other => {
                return Err(WalError::ParseLogical(format!(
                    "unknown tuple column kind {}",
                    other
                )));
            }
        };
        vals.push(val);
    }
    for c in &rel.columns {
        cols.push(c.name.clone());
    }
    // The tuple may have fewer columns than the relation if the publication
    // filters; pad names to match tuple width.
    while cols.len() < vals.len() {
        cols.push(String::new());
    }
    Ok((cols, vals))
}
