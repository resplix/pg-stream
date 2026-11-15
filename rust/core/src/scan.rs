use tokio_postgres::Client;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Partition {
    pub start_block: u32,
    pub end_block: u32,
}

/// Finds the size of the table and splits it into partitions of block size.
pub async fn plan_partitions(
    client: &Client,
    table_name: &str,
    blocks_per_partition: u32,
) -> Result<Vec<Partition>, Box<dyn std::error::Error + Send + Sync>> {
    let query = format!(
        "SELECT pg_relation_size('{}'), current_setting('block_size')::int",
        table_name
    );
    let row = client.query_one(&query, &[]).await?;
    let relation_size: i64 = row.get(0);
    let block_size: i32 = row.get(1);

    let total_blocks = (relation_size / (block_size as i64)) as u32;
    let mut partitions = Vec::new();

    let mut i = 0u32;
    while i < total_blocks {
        let mut end = i + blocks_per_partition - 1;
        if end >= total_blocks {
            end = total_blocks - 1;
        }
        partitions.push(Partition {
            start_block: i,
            end_block: end,
        });
        i += blocks_per_partition;
    }

    if partitions.is_empty() {
        partitions.push(Partition {
            start_block: 0,
            end_block: 0,
        });
    }

    Ok(partitions)
}
