use std::{io, ops::RangeInclusive};

use tokio_postgres::{Client, IsolationLevel, Transaction};

use crate::{migrate::Config, shard::Shard};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Clone)]
pub(crate) struct Migration {
    id: String,
}

pub(crate) enum Claim {
    New,
    Committed { rows: i64, hash: String },
}

impl Migration {
    pub(crate) async fn prepare(
        id: String,
        cfg: &Config,
        source: &Client,
        tables: &[String],
        shards: &[Shard],
    ) -> Result<Self> {
        if id.trim().is_empty() {
            return Err(io::Error::other("migration ID must not be empty").into());
        }
        if cfg.schema == "_pg_stream" {
            return Err(io::Error::other(
                "the _pg_stream schema is reserved for migration receipts",
            )
            .into());
        }
        let mut target = crate::pg::connect(&cfg.target_dsn).await?;
        let endpoint: tokio_postgres::Config = cfg.source_dsn.parse()?;
        // Bind the ID to the selected source and physical table layouts. A
        // stable layout alone does not establish that the source is frozen.
        let source_address = format!("{:?}:{:?}", endpoint.get_hosts(), endpoint.get_ports());
        let source_tables = table_identity(source, &cfg.schema, tables).await?;
        let target_tables = table_identity(&target, &cfg.schema, tables).await?;
        let plan = serde_json::to_vec(&(
            source_address,
            source_tables,
            target_tables,
            cfg.batch_blocks,
            shards,
        ))?;
        let digest = blake3::hash(&plan).to_hex().to_string();
        let tx = target
            .build_transaction()
            .isolation_level(IsolationLevel::ReadCommitted)
            .start()
            .await?;
        // Serialize first-time schema creation across migration processes.
        tx.query_one("SELECT pg_advisory_xact_lock(7392493389327701)", &[])
            .await?;
        tx.batch_execute(
            "CREATE SCHEMA IF NOT EXISTS _pg_stream;
             CREATE TABLE IF NOT EXISTS _pg_stream.migrations (
                 id text PRIMARY KEY, plan text NOT NULL
             );
             CREATE TABLE IF NOT EXISTS _pg_stream.batch_receipts (
                 migration_id text NOT NULL REFERENCES _pg_stream.migrations(id),
                 schema_name text NOT NULL,
                 table_name text NOT NULL,
                 first_block bigint NOT NULL,
                 last_block bigint NOT NULL,
                 row_count bigint NOT NULL DEFAULT 0,
                 batch_hash text NOT NULL DEFAULT '',
                 PRIMARY KEY (migration_id, schema_name, table_name, first_block, last_block)
             );",
        )
        .await?;
        tx.execute(
            "INSERT INTO _pg_stream.migrations (id, plan) VALUES ($1, $2) ON CONFLICT DO NOTHING",
            &[&id, &digest],
        )
        .await?;
        let recorded: String = tx
            .query_one(
                "SELECT plan FROM _pg_stream.migrations WHERE id = $1",
                &[&id],
            )
            .await?
            .get(0);
        if recorded != digest {
            return Err(io::Error::other("migration ID was already used with a different source, target layout, or batch plan").into());
        }
        tx.commit().await?;
        Ok(Self { id })
    }

    pub(crate) async fn claim(
        &self,
        tx: &Transaction<'_>,
        shard: &Shard,
        range: &RangeInclusive<u32>,
    ) -> Result<Claim> {
        let first = i64::from(*range.start());
        let last = i64::from(*range.end());
        let keys: &[&(dyn tokio_postgres::types::ToSql + Sync)] =
            &[&self.id, &shard.schema, &shard.table, &first, &last];
        let inserted = tx
            .execute(
                "INSERT INTO _pg_stream.batch_receipts
                (migration_id, schema_name, table_name, first_block, last_block)
             VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
                keys,
            )
            .await?;
        if inserted == 1 {
            return Ok(Claim::New);
        }
        let row = tx
            .query_one(
                "SELECT row_count, batch_hash FROM _pg_stream.batch_receipts
             WHERE migration_id = $1 AND schema_name = $2 AND table_name = $3
               AND first_block = $4 AND last_block = $5",
                keys,
            )
            .await?;
        Ok(Claim::Committed {
            rows: row.get(0),
            hash: row.get(1),
        })
    }

    pub(crate) async fn finish(
        &self,
        tx: &Transaction<'_>,
        shard: &Shard,
        range: &RangeInclusive<u32>,
        rows: i64,
        hash: &str,
    ) -> Result<()> {
        let first = i64::from(*range.start());
        let last = i64::from(*range.end());
        let updated = tx
            .execute(
                "UPDATE _pg_stream.batch_receipts SET row_count = $6, batch_hash = $7
             WHERE migration_id = $1 AND schema_name = $2 AND table_name = $3
               AND first_block = $4 AND last_block = $5",
                &[
                    &self.id,
                    &shard.schema,
                    &shard.table,
                    &first,
                    &last,
                    &rows,
                    &hash,
                ],
            )
            .await?;
        if updated != 1 {
            return Err(io::Error::other("migration batch claim disappeared").into());
        }
        Ok(())
    }
}

async fn table_identity(
    client: &Client,
    schema: &str,
    tables: &[String],
) -> Result<(String, Vec<(i64, i64)>)> {
    let database: String = client
        .query_one("SELECT current_database()::text", &[])
        .await?
        .get(0);
    let rows = client
        .query(
            "SELECT c.relname::text, c.oid::bigint, pg_relation_filenode(c.oid)::bigint
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = $1 AND c.relname::text = ANY($2) AND c.relkind = 'r'",
            &[&schema, &tables],
        )
        .await?;
    let identities: std::collections::HashMap<_, _> = rows
        .into_iter()
        .map(|row| {
            (
                row.get::<_, String>(0),
                (row.get::<_, i64>(1), row.get::<_, i64>(2)),
            )
        })
        .collect();
    let layout = tables
        .iter()
        .map(|table| {
            identities
                .get(table)
                .copied()
                .ok_or_else(|| io::Error::other(format!("missing ordinary table {schema}.{table}")))
        })
        .collect::<std::result::Result<_, _>>()?;
    Ok((database, layout))
}
