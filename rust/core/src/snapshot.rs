use tokio_postgres::Client;

/// Starts a repeatable read, read-only transaction and exports its snapshot.
///
/// NOTE: The transaction on `client` must remain open until all workers
/// have imported the snapshot and completed their reads.
pub async fn export_snapshot(
    client: &Client,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    client
        .simple_query("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let rows = client.simple_query("SELECT pg_export_snapshot()").await?;
    for msg in rows {
        if let tokio_postgres::SimpleQueryMessage::Row(row) = msg {
            if let Some(snapshot_id) = row.get(0) {
                return Ok(snapshot_id.to_string());
            }
        }
    }
    Err("failed to export snapshot: no snapshot id returned".into())
}

/// Starts a repeatable read, read-only transaction and imports the given snapshot ID.
pub async fn set_snapshot(
    client: &Client,
    snapshot_id: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    client
        .simple_query("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let sql = format!("SET TRANSACTION SNAPSHOT '{}'", snapshot_id);
    client.simple_query(&sql).await?;
    Ok(())
}

/// Rolls back a transaction.
pub async fn rollback(client: &Client) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let _ = client.simple_query("ROLLBACK").await;
    Ok(())
}
