pub mod ctid;
pub mod dataset;
pub mod migrate;
pub mod pg;
mod receipts;
pub mod scan;
pub mod shard;
pub mod snapshot;
pub mod wal;

// Common error types and results
pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
