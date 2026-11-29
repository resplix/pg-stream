# Managed PostgreSQL provider compatibility notes

This document records questions and likely provider-specific heuristics before implementation. It is a research checklist, not a support claim. Validate each entry against current vendor documentation and real instances before adding an adapter.

## What should stay provider-independent

- `ctid` is PostgreSQL's tuple identifier system column. Querying it does not require provider-supplied metadata. It identifies a physical tuple location within a relation, not a stable key or a durable cursor across table rewrites, vacuum-related movement, restore, or relation replacement.
- Logical replication uses PostgreSQL replication connections, slots, WAL positions (LSNs), and an output plugin such as `pgoutput`. A managed service may expose these capabilities with restrictions; a provider adapter should configure and report capabilities while the core owns the protocol where feasible.
- An exported MVCC snapshot is short-lived and usable only while its exporting transaction remains open. Do not persist only a snapshot ID as a restart token.

## Capabilities to probe per endpoint

Record provider, service tier, engine version, endpoint kind (writer, reader, proxy), and region. Probe or request:

1. Ordinary SQL connectivity, TLS requirements, and supported authentication methods.
2. PostgreSQL major/minor version and `block_size`.
3. Access to system catalogs and `ctid` for ordinary tables; identify unsupported relation kinds such as views, foreign tables, and partitioned parents that need special handling.
4. Ability to export/import snapshots and any transaction/session limits that affect parallel workers.
5. Logical decoding availability, allowed output plugins, replication role requirements, publication support, slot creation/resumption, WAL sender/slot quotas, retention limits, and behavior across failover or promotion.
6. Whether a read endpoint can serve the required snapshot/replication operations. Do not infer this from ordinary query access.
7. Statement timeouts, connection limits, throttling, maximum message sizes, and network/proxy behavior.

Represent the result as explicit capability data with evidence/version, not implicit vendor-name branches. Fail early with actionable diagnostics when a required capability is absent.

## Provider investigation matrix

| Provider/service | Questions to validate before support |
| --- | --- |
| Self-managed PostgreSQL | Roles, `wal_level=logical`, `max_replication_slots`, `max_wal_senders`, `max_slot_wal_keep_size`, TLS, and major-version protocol support. |
| Google Cloud SQL for PostgreSQL | Logical-decoding flags and required roles; supported plugins; slot/sender quotas; connector enforcement and endpoint routing; read-replica restrictions by engine version; slot and WAL retention behavior. |
| Amazon RDS for PostgreSQL | `rds.logical_replication` and parameter group changes; required replication privileges/roles; supported slot/plugin operations; instance storage implications from retained WAL; failover and slot behavior. Evaluate Aurora PostgreSQL separately rather than assuming RDS instance behavior. |
| Neon | Validate current logical replication and slot support for the selected plan/compute/endpoint; branching, compute suspend/resume, failover, and connection-pooler implications for replication sessions and snapshot lifetime. Confirm exact support in current Neon documentation before implementation. |
| Other hosted PostgreSQL services | Repeat the capability probes. PostgreSQL wire compatibility alone does not guarantee replication-protocol or administrative-function support. |

## Heuristics to consider

- Prefer capability negotiation and a tested feature matrix over hard-coded provider detection. Provider identification may be useful for diagnostics, but should not be the source of truth.
- Distinguish `sql_snapshot_scan`, `logical_replication`, and `physical_replication` capabilities. The library needs only the first two for its intended path; never assume physical WAL access from a managed SQL endpoint.
- Treat slot retention as an operational budget. Surface current/restart LSN, retained WAL estimates, and configured limits; define alerting and cleanup behavior before running unattended.
- Couple resumable range checkpoints to source identity, relation identity/incarnation, snapshot or a formally defined restart protocol, schema fingerprint, and algorithm version. A CTID range alone is insufficient.
- Do not automatically change cloud instance parameters or create/drop durable replication slots without an explicit operator action and clear lifecycle policy.

## Validation plan before implementation

For each provider and supported version, run a disposable integration suite covering: capability discovery; exported snapshot with multiple workers; CTID range coverage under concurrent inserts/updates/deletes; logical slot creation and resume; LSN acknowledgements; network interruption; service failover/restart; slot retention limits; and cleanup. Record exact provider settings and failure messages in the compatibility matrix.

## Source documentation

- [Cloud SQL logical replication setup](https://docs.cloud.google.com/sql/docs/postgres/replication/configure-logical-replication)
- [Amazon RDS logical replication](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/PostgreSQL.Concepts.General.FeatureSupport.LogicalReplication.html)
- [PostgreSQL system information functions and system columns](https://www.postgresql.org/docs/current/ddl-system-columns.html)
- [PostgreSQL logical decoding concepts](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html)

Recheck vendor documents and supported feature limits at implementation time; they can change independently of PostgreSQL itself.
