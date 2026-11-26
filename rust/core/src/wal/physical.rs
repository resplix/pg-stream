//! Package wal::physical provides physical streaming replication and base backup support.

use pg_walstream::sql_builder::build_start_physical_replication_sql;

/// Parameters for initiating a physical replication stream.
#[derive(Debug, Clone)]
pub struct PhysicalConfig {
    pub slot_name: Option<String>,
    pub start_lsn: u64,
    pub timeline_id: Option<u32>,
}

/// Builds the START_REPLICATION ... PHYSICAL command for PostgreSQL.
pub fn start_physical_replication_sql(
    cfg: &PhysicalConfig,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let sql = build_start_physical_replication_sql(
        cfg.slot_name.as_deref(),
        cfg.start_lsn,
        cfg.timeline_id,
    )
    .map_err(|e| format!("failed to build physical replication SQL: {e}"))?;
    Ok(sql)
}

/// Parameters for executing a BASE_BACKUP.
#[derive(Debug, Clone, Default)]
pub struct BaseBackupConfig {
    pub label: Option<String>,
    pub progress: bool,
    pub fast_checkpoint: bool,
    pub wal: bool,
    pub nowait: bool,
    pub max_rate: Option<u32>,
    pub tablespace_map: bool,
    pub manifest: Option<String>,
}

/// Builds the BASE_BACKUP command for PostgreSQL.
pub fn base_backup_sql(
    cfg: &BaseBackupConfig,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let mut options = Vec::new();
    if let Some(label) = &cfg.label {
        options.push(format!("LABEL '{}'", label.replace('\'', "''")));
    }
    if cfg.progress {
        options.push("PROGRESS".to_string());
    }
    if cfg.fast_checkpoint {
        options.push("CHECKPOINT 'fast'".to_string());
    }
    if cfg.wal {
        options.push("WAL".to_string());
    }
    if cfg.nowait {
        options.push("NOWAIT".to_string());
    }
    if let Some(rate) = cfg.max_rate {
        options.push(format!("MAX_RATE {}", rate));
    }
    if cfg.tablespace_map {
        options.push("TABLESPACE_MAP".to_string());
    }
    if let Some(manifest) = &cfg.manifest {
        options.push(format!("MANIFEST '{}'", manifest));
    }

    if options.is_empty() {
        Ok("BASE_BACKUP".to_string())
    } else {
        Ok(format!("BASE_BACKUP ({})", options.join(", ")))
    }
}
