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
        let stream_cfg = builder.build();

        let stream = pg_walstream::LogicalReplicationStream::new(&self.cfg.source_dsn, stream_cfg)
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

// ---------------------------------------------------------------------------
// Conversion helper
// ---------------------------------------------------------------------------

fn convert_change_event(event: &pg_walstream::ChangeEvent) -> Option<Change> {
    let lsn = PgLsn::from(event.lsn.value());

    // Serialize to generic json representation to extract columns and values
    // ChangeEvent implements serde::Serialize across pg_walstream versions.
    if let Ok(val) = serde_json::to_value(event) {
        let event_type_str = val
            .get("event_type")
            .and_then(|v| v.as_str())
            .or_else(|| val.get("type").and_then(|v| v.as_str()))
            .unwrap_or("");

        let (kind, is_change) = match event_type_str.to_uppercase().as_str() {
            "INSERT" => (ChangeType::Insert, true),
            "UPDATE" => (ChangeType::Update, true),
            "DELETE" => (ChangeType::Delete, true),
            _ => (ChangeType::Insert, false),
        };

        if is_change {
            let schema = val
                .get("schema")
                .and_then(|v| v.as_str())
                .unwrap_or("public")
                .to_string();
            let table = val
                .get("table")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();

            let mut columns = Vec::new();
            let mut new_values = Vec::new();
            let mut old_values = Vec::new();

            if let Some(row) = val
                .get("new_row")
                .or_else(|| val.get("row"))
                .or_else(|| val.get("tuple"))
            {
                if let Some(obj) = row.as_object() {
                    for (k, v) in obj {
                        columns.push(k.clone());
                        new_values.push(if v.is_null() {
                            None
                        } else {
                            Some(v.to_string().trim_matches('"').to_string())
                        });
                    }
                }
            }

            if let Some(row) = val.get("old_row").or_else(|| val.get("old_tuple")) {
                if let Some(obj) = row.as_object() {
                    for (_k, v) in obj {
                        old_values.push(if v.is_null() {
                            None
                        } else {
                            Some(v.to_string().trim_matches('"').to_string())
                        });
                    }
                }
            }

            return Some(Change {
                kind,
                schema,
                table,
                columns,
                new_values,
                old_values,
                lsn,
                commit_time: None,
            });
        }
    }

    None
}
