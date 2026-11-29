//! Package wal provides the logical replication decoder for pg-stream
//! powered by `pg_walstream` (pure-Rust PostgreSQL replication protocol).
//!
//! Protocol version history:
//! * proto_version 1 (PostgreSQL 13+) - Base logical replication message set
//! * proto_version 2 (PostgreSQL 14+) - In-progress transaction streaming
//! * proto_version 3 (PostgreSQL 15+) - Two-phase commit (2PC)
//! * proto_version 4 (PostgreSQL 16+) - Parallel replication & COPY support

use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use futures::StreamExt;
use thiserror::Error;

/// PostgreSQL log sequence number, represented as its wire-format u64 value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct PgLsn(pub u64);

impl From<u64> for PgLsn {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl From<PgLsn> for u64 {
    fn from(value: PgLsn) -> Self {
        value.0
    }
}

impl From<pg_walstream::types::Lsn> for PgLsn {
    fn from(value: pg_walstream::types::Lsn) -> Self {
        Self(value.value())
    }
}

impl std::fmt::Display for PgLsn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:X}/{:X}", self.0 >> 32, self.0 as u32)
    }
}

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

impl std::fmt::Display for ChangeType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Insert => write!(f, "INSERT"),
            Self::Update => write!(f, "UPDATE"),
            Self::Delete => write!(f, "DELETE"),
        }
    }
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
    /// Connection string for the source PostgreSQL.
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
    Connect(String),
    #[error("wal.CreateSlot: {0}")]
    CreateSlot(String),
    #[error("wal.Start: {0}")]
    Start(String),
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
// Decoder
// ---------------------------------------------------------------------------

pub struct Decoder {
    cfg: Config,
    stream: Option<pg_walstream::LogicalReplicationStream>,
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
            stream: None,
            client_xlog_pos: PgLsn::from(0),
            last_status: Instant::now(),
        }
    }

    /// Opens a logical replication connection to the source database.
    pub async fn connect(&mut self) -> Result<(), WalError> {
        let pub_name = self
            .cfg
            .publication_names
            .first()
            .cloned()
            .unwrap_or_else(|| "pg_stream_pub".to_string());

        let mut builder = pg_walstream::ReplicationStreamConfig::builder(&self.cfg.slot_name, &pub_name);
        if self.cfg.proto_version > 0 {
            builder = builder.with_protocol_version(self.cfg.proto_version);
        }
        builder = builder.with_feedback_interval(self.cfg.standby_timeout);
        let stream_cfg = builder;

        let replication_dsn = replication_connection_dsn(&self.cfg.source_dsn);
        let stream = pg_walstream::LogicalReplicationStream::new(&replication_dsn, stream_cfg)
            .await
            .map_err(|e| WalError::Connect(e.to_string()))?;

        self.stream = Some(stream);
        Ok(())
    }

    /// Creates or ensures the replication slot exists. Duplicate slot errors
    /// are silently ignored (resume after crash).
    pub async fn create_slot(&mut self) -> Result<(), WalError> {
        let stream = self
            .stream
            .as_mut()
            .ok_or_else(|| WalError::CreateSlot("connect() must be called before create_slot()".to_string()))?;

        stream
            .ensure_replication_slot()
            .await
            .map_err(|e| WalError::CreateSlot(e.to_string()))?;

        tracing::info!(slot = %self.cfg.slot_name, "wal: replication slot verified or created");
        Ok(())
    }

    /// Begins streaming and sends decoded Changes to the `out` channel.
    /// Blocks until `out` is closed or a fatal error occurs.
    pub async fn start(
        &mut self,
        start_lsn: PgLsn,
        out: tokio::sync::mpsc::Sender<Change>,
    ) -> Result<(), WalError> {
        let mut stream = self
            .stream
            .take()
            .ok_or_else(|| WalError::Start("connect() must be called before start()".to_string()))?;

        let start_pos = if start_lsn.0 > 0 {
            Some(start_lsn.0)
        } else {
            None
        };

        stream
            .start(start_pos)
            .await
            .map_err(|e| WalError::Start(e.to_string()))?;

        self.client_xlog_pos = start_lsn;
        self.last_status = Instant::now();

        let cancel_token = pg_walstream::CancellationToken::new();
        let mut event_stream = stream.into_stream(cancel_token);

        while let Some(result) = event_stream.next().await {
            match result {
                Ok(event) => {
                    let lsn_val = event.lsn.value();
                    self.client_xlog_pos = PgLsn::from(lsn_val);

                    if let Some(change) = convert_change_event(&event) {
                        if out.send(change).await.is_err() {
                            return Ok(());
                        }
                    }

                    event_stream.update_applied_lsn(lsn_val);
                }
                Err(e) => {
                    tracing::warn!(error = %e, "wal: replication stream error");
                }
            }
        }

        Ok(())
    }

    /// Returns the current client XLOG / LSN position.
    pub fn current_lsn(&self) -> PgLsn {
        self.client_xlog_pos
    }

    /// Terminates the replication connection.
    pub async fn close(mut self) -> Result<(), WalError> {
        self.stream.take();
        Ok(())
    }
}

/// `pg_walstream` requires a replication-protocol startup connection, while
/// callers provide the ordinary PostgreSQL DSN used by the SQL client too.
fn replication_connection_dsn(dsn: &str) -> String {
    if dsn.contains("://") {
        let separator = if dsn.contains('?') { '&' } else { '?' };
        format!("{dsn}{separator}replication=database")
    } else {
        format!("{dsn} replication=database")
    }
}

// ---------------------------------------------------------------------------
// Conversion helper
// ---------------------------------------------------------------------------

fn convert_change_event(event: &pg_walstream::ChangeEvent) -> Option<Change> {
    let lsn = PgLsn::from(event.lsn.value());
    use pg_walstream::EventType;

    let (kind, schema, table, new_row, old_row) = match &event.event_type {
        EventType::Insert {
            schema,
            table,
            data,
            ..
        } => (ChangeType::Insert, schema, table, Some(data), None),
        EventType::Update {
            schema,
            table,
            old_data,
            new_data,
            ..
        } => (
            ChangeType::Update,
            schema,
            table,
            Some(new_data),
            old_data.as_ref(),
        ),
        EventType::Delete {
            schema,
            table,
            old_data,
            ..
        } => (ChangeType::Delete, schema, table, None, Some(old_data)),
        _ => return None,
    };

    let mut columns = Vec::new();
    let mut new_values = Vec::new();
    let mut old_values = Vec::new();

    if let Some(row) = new_row {
        for (name, value) in row.iter() {
            columns.push(name.to_string());
            new_values.push(column_value(value));
        }
    }
    if let Some(row) = old_row {
        old_values.extend(row.iter().map(|(_, value)| column_value(value)));
    }

    Some(Change {
        kind,
        schema: schema.to_string(),
        table: table.to_string(),
        columns,
        new_values,
        old_values,
        lsn,
        commit_time: None,
    })
}

fn column_value(value: &pg_walstream::ColumnValue) -> Option<String> {
    use pg_walstream::ColumnValue;

    match value {
        ColumnValue::Null => None,
        ColumnValue::Text(bytes) => Some(String::from_utf8_lossy(bytes).into_owned()),
        ColumnValue::Binary(bytes) => Some(hex::encode(bytes)),
    }
}

#[cfg(test)]
mod tests {
    use super::{ChangeType, convert_change_event, replication_connection_dsn};

    #[test]
    fn replication_dsn_adds_uri_parameter() {
        assert_eq!(
            replication_connection_dsn("postgres://user:pass@localhost/db"),
            "postgres://user:pass@localhost/db?replication=database"
        );
        assert_eq!(
            replication_connection_dsn("postgres://user@localhost/db?sslmode=require"),
            "postgres://user@localhost/db?sslmode=require&replication=database"
        );
    }

    #[test]
    fn replication_dsn_adds_keyword_parameter() {
        assert_eq!(
            replication_connection_dsn("host=localhost dbname=db user=user"),
            "host=localhost dbname=db user=user replication=database"
        );
    }

    #[test]
    fn decodes_insert_event_from_typed_event_variant() {
        use pg_walstream::{ChangeEvent, ColumnValue, Lsn, RowData};
        use std::sync::Arc;

        let mut row = RowData::new();
        row.push(Arc::from("first_name"), ColumnValue::text("RustWalTest"));
        row.push(Arc::from("last_name"), ColumnValue::text("Codex"));
        let event = ChangeEvent::insert("public", "actor", 42, row, Lsn::new(123));

        let change = convert_change_event(&event).expect("insert should decode");
        assert_eq!(change.kind, ChangeType::Insert);
        assert_eq!(change.schema, "public");
        assert_eq!(change.table, "actor");
        assert_eq!(change.columns, ["first_name", "last_name"]);
        assert_eq!(
            change.new_values,
            [Some("RustWalTest".into()), Some("Codex".into())]
        );
        assert_eq!(change.lsn, super::PgLsn::from(123));
    }
}
