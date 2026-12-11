use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

use crate::ctid::Ctid;

pub const STATUS_IN_PROGRESS: &str = "in_progress";
pub const STATUS_COMPLETE: &str = "complete";

/// Shard represents a contiguous range [start_block, end_block] of heap pages for a single table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shard {
    pub id: usize,
    pub schema: String,
    pub table: String,
    pub start_block: u32,
    pub end_block: u32,
}

impl Shard {
    pub fn start_ctid(&self) -> Ctid {
        Ctid::block_start(self.start_block)
    }

    pub fn end_ctid(&self) -> Ctid {
        Ctid::block_end(self.end_block)
    }
}

impl fmt::Display for Shard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "shard[{}] {}.{} blocks[{}-{}]",
            self.id, self.schema, self.table, self.start_block, self.end_block
        )
    }
}

/// Splits the block range [min_block, max_block] into at most `n` shards.
pub fn plan(
    schema: &str,
    table: &str,
    min_block: u32,
    mut max_block: u32,
    mut n: usize,
) -> Vec<Shard> {
    if n < 1 {
        n = 1;
    }
    if max_block < min_block {
        max_block = min_block;
    }

    let total_blocks = max_block - min_block + 1;
    let mut blocks_per_shard = total_blocks / (n as u32);
    if blocks_per_shard == 0 {
        blocks_per_shard = 1;
    }

    let mut shards = Vec::new();
    let mut cur = min_block;
    for i in 0..n {
        if cur > max_block {
            break;
        }
        let mut end = cur + blocks_per_shard - 1;
        if i == n - 1 || end >= max_block {
            end = max_block;
        }
        shards.push(Shard {
            id: i,
            schema: schema.to_string(),
            table: table.to_string(),
            start_block: cur,
            end_block: end,
        });
        cur = end + 1;
    }
    shards
}

/// Checkpoint records per-shard migration progress on disk.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Checkpoint {
    pub shard_id: usize,
    pub schema: String,
    pub table: String,
    pub start_block: u32,
    pub end_block: u32,
    pub last_block: u32,
    pub rows_migrated: i64,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merkle_root: Option<String>,
    pub last_updated: DateTime<Utc>,
}

impl Checkpoint {
    pub fn new_from_shard(s: &Shard) -> Self {
        Self {
            shard_id: s.id,
            schema: s.schema.clone(),
            table: s.table.clone(),
            start_block: s.start_block,
            end_block: s.end_block,
            last_block: s.start_block,
            rows_migrated: 0,
            status: STATUS_IN_PROGRESS.to_string(),
            merkle_root: None,
            last_updated: Utc::now(),
        }
    }

    pub fn checkpoint_path(
        dir: impl AsRef<Path>,
        schema: &str,
        table: &str,
        shard_id: usize,
    ) -> PathBuf {
        dir.as_ref()
            .join(schema)
            .join(table)
            .join(format!("{:05}.json", shard_id))
    }

    pub fn load(
        dir: impl AsRef<Path>,
        schema: &str,
        table: &str,
        shard_id: usize,
    ) -> Result<Option<Self>, Box<dyn std::error::Error + Send + Sync>> {
        let p = Self::checkpoint_path(dir, schema, table, shard_id);
        if !p.exists() {
            return Ok(None);
        }
        let data = fs::read_to_string(&p)?;
        let cp: Self = serde_json::from_str(&data)?;
        Ok(Some(cp))
    }

    pub fn save(
        &mut self,
        dir: impl AsRef<Path>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let p = Self::checkpoint_path(dir, &self.schema, &self.table, self.shard_id);
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent)?;
        }
        self.last_updated = Utc::now();
        let json_str = serde_json::to_string_pretty(self)?;
        let tmp = p.with_extension("json.tmp");
        fs::write(&tmp, json_str)?;
        fs::rename(tmp, p)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_plan_shards() {
        let shards = plan("public", "test", 0, 99, 4);
        assert_eq!(shards.len(), 4);
        assert_eq!(shards[0].start_block, 0);
        assert_eq!(shards[0].end_block, 24);
        assert_eq!(shards[3].start_block, 75);
        assert_eq!(shards[3].end_block, 99);
    }

    #[test]
    fn test_plan_single_block() {
        let shards = plan("public", "test", 0, 0, 5);
        assert_eq!(shards.len(), 1);
        assert_eq!(shards[0].start_block, 0);
        assert_eq!(shards[0].end_block, 0);
    }
}
