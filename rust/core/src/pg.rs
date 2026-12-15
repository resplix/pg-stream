use tokio_postgres::{Client, NoTls};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Connection {
    pub dsn: String,
}

pub fn new_connection(dsn: String) -> Connection {
    Connection { dsn }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Relation {
    pub schema: String,
    pub table: String,
}

pub fn new_relation(schema: String, table: String) -> Relation {
    Relation { schema, table }
}

/// Quotes a PostgreSQL identifier, escaping embedded double quotes.
pub fn quote_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

impl Relation {
    pub fn full_name(&self) -> String {
        if self.schema.is_empty() {
            return self.table.clone();
        }
        format!("{}.{}", self.schema, self.table)
    }
}

impl std::fmt::Display for Relation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.full_name())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationStats {
    pub relation: Relation,
    pub estimated_pages: i64,
    pub estimated_tuples: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CTIDRange {
    pub min_block: u32,
    pub max_block: u32,
    pub total_blocks: i64,
    pub estimated_rows: i64,
}

/// Connects to PostgreSQL using `tokio_postgres`.
pub async fn connect(dsn: &str) -> Result<Client, tokio_postgres::Error> {
    let (client, connection) = tokio_postgres::connect(dsn, NoTls).await?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            tracing::error!(error = %e, "pg: connection error");
        }
    });
    Ok(client)
}

/// Returns the physical block range of schema.table.
pub async fn get_ctid_range(
    client: &Client,
    schema: &str,
    table: &str,
) -> Result<CTIDRange, Box<dyn std::error::Error + Send + Sync>> {
    let q = r#"
        SELECT
            (pg_relation_size(c.oid) / current_setting('block_size')::bigint)::bigint AS total_blocks,
            c.reltuples::bigint AS estimated_rows
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1
          AND c.relname = $2
          AND c.relkind = 'r'
    "#;
    let row = client.query_one(q, &[&schema, &table]).await?;
    let mut total_blocks: i64 = row.get(0);
    let estimated_rows: i64 = row.get(1);

    if total_blocks <= 0 {
        total_blocks = 1;
    }
    let max_block = u32::try_from(total_blocks - 1)
        .map_err(|_| format!("table {schema}.{table} exceeds u32 CTID block range"))?;

    Ok(CTIDRange {
        min_block: 0,
        max_block,
        total_blocks,
        estimated_rows,
    })
}

/// Returns the names of all regular, non-partition-child tables in schema.
pub async fn list_user_tables(
    client: &Client,
    schema: &str,
) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>> {
    let q = r#"
        SELECT c.relname
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1
          AND c.relkind = 'r'
          AND NOT c.relispartition
        ORDER BY c.relname
    "#;
    let rows = client.query(q, &[&schema]).await?;
    let mut tables = Vec::with_capacity(rows.len());
    for row in rows {
        let name: String = row.get(0);
        tables.push(name);
    }
    Ok(tables)
}

/// Returns the ordered, non-dropped column names for schema.table.
pub async fn get_column_names(
    client: &Client,
    schema: &str,
    table: &str,
) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>> {
    let q = r#"
        SELECT a.attname
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1
          AND c.relname = $2
          AND a.attnum > 0
          AND NOT a.attisdropped
        ORDER BY a.attnum
    "#;
    let rows = client.query(q, &[&schema, &table]).await?;
    let mut cols = Vec::with_capacity(rows.len());
    for row in rows {
        let name: String = row.get(0);
        cols.push(name);
    }
    Ok(cols)
}

/// Returns the server version number (e.g. 160001 for PostgreSQL 16.1).
pub async fn server_version(
    client: &Client,
) -> Result<i32, Box<dyn std::error::Error + Send + Sync>> {
    let row = client
        .query_one("SELECT current_setting('server_version_num')::int", &[])
        .await?;
    let v: i32 = row.get(0);
    Ok(v)
}

/// Returns the compile-time block size in bytes (usually 8192).
pub async fn block_size(client: &Client) -> Result<i32, Box<dyn std::error::Error + Send + Sync>> {
    let row = client
        .query_one("SELECT current_setting('block_size')::int", &[])
        .await?;
    let v: i32 = row.get(0);
    Ok(v)
}

/// Returns the max_replication_slots setting.
pub async fn max_replication_slots(
    client: &Client,
) -> Result<i32, Box<dyn std::error::Error + Send + Sync>> {
    let row = client
        .query_one("SELECT current_setting('max_replication_slots')::int", &[])
        .await?;
    let v: i32 = row.get(0);
    Ok(v)
}
