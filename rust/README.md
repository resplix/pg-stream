# pg-stream (Rust)

PostgreSQL snapshot copy and physical WAL capture, with CTID-based
work partitioning and checkpoint/Merkle hashing prototypes.

## Status

The Rust implementation provides PostgreSQL snapshot migration, verification,
and physical WAL capture. CI runs workspace tests, the PostgreSQL 16 pgbench
physical capture integration, and a disposable PostgreSQL chaos campaign.

The verifier checks full-table row counts and MD5 fingerprints. Migration
checkpoints store batch Merkle roots, but verification does not recompute them
from the target. T2 generates pgbench traffic and checks that the CLI durably
captures raw WAL through the workload's ending LSN. The separate chaos campaign
verifies byte-for-byte recovery across a PostgreSQL segment boundary.

See the [physical WAL recovery tests](../README.md#physical-wal-recovery-tests)
for capture and resume behavior.

## Supported environment

| Component | Supported / verified |
| --- | --- |
| PostgreSQL | 16 for source and target; the Docker integration suite uses PostgreSQL 16 |
| Host platform | Linux x86_64 for the maintained CI integration run |
| Rust toolchain | Stable Rust; no minimum supported Rust version is declared yet |
| PostgreSQL 15/17 and macOS/Windows | Not currently claimed; Compose definitions or successful local builds alone do not establish support |

Physical capture requires WAL senders and a role that can use a physical
replication slot. Verify slot access and retention limits on the source.

## Build and test

See the [root CLI and Make reference](../README.md#cli-and-make-reference) for
migration, WAL capture and export, and backup command examples.

Requires a Rust toolchain and PostgreSQL for commands that connect to a
database.

```sh
make build
make test
```

Run the verifier against local source and target databases:

```sh
make verify SOURCE_DSN='postgres://user:pass@localhost:5432/source_db' \
  TARGET_DSN='postgres://user:pass@localhost:5433/target_db' SCHEMA=public
```

`make verify-rust` is an alias in the Rust directory. The repository root has
the Docker-backed integration targets (`make test-all` and `make test-t0` …
`make test-t4`). CI runs formatting, workspace tests, and `make test-t2` against
PostgreSQL 16. The CLI prints counts and match indicators for each source
table, then exits nonzero for mismatches, query errors, or an empty source
schema.

## Current components

- `core`: snapshot helpers, CTID range planning, parallel copy/checkpoint code,
  verifier, and physical WAL receiver.
- `cmd/cli`: `migrate`, `verify`, and `wal-stream` commands.
- `coordinator` and `worker`: early local prototypes, not a distributed
  scheduler/worker service.
- `cmd/testall`: a manual Docker-backed migration and verification harness.
  It uses the repository's root `test/` setup scripts and Docker Compose
  services; the root `make build-rust` target builds the required binaries.

## Integration boundary for a larger coordinator

The reusable direction is a data-plane API that accepts a source snapshot
context and emits planned work items and progress records. A work item should
carry stable relation identity (database/system identity, schema/table, and
relation incarnation), snapshot identity, block/CTID bounds, and an explicit
consistency epoch. Progress should expose completed ranges, row/byte counts,
content hashes, and WAL LSNs. Keep lease assignment, retries, worker placement,
global scheduling, and durable coordination state outside this library.

The present code is not that contract yet: shard planning and worker execution
are coupled inside `migrate`, and checkpoints are filesystem based. Exported
PostgreSQL snapshot IDs only remain usable while the exporting transaction is
alive. CTIDs identify tuple locations inside one relation state; they are not
durable cursors across vacuum, rewrites, or relation replacement. LSNs are
meaningful only in the source cluster's WAL timeline. A large-cluster planner
must track these identities and lifetimes rather than treating block positions
as globally interchangeable offsets.

## Managed PostgreSQL providers

CTID is a PostgreSQL system column; providers do not need to supply custom CTID
metadata. WAL access is a separate capability. Managed services commonly
require provider-specific configuration, roles, endpoint/proxy setup, and
limits for physical replication slots and WAL senders. Verify physical WAL
access on each provider and version before claiming support.

## Merkle proof extraction

The hash/tree implementation is already isolated near `BatchHasher`,
`build_merkle_root_from_leaves`, and `extract_binary_copy_rows` in
`core/src/migrate.rs`, but that file also owns migration orchestration. Extract
canonical row encoding and leaf hashing first into a small crate with explicit
algorithm/version identifiers and test vectors. Keep PostgreSQL COPY decoding
in an adapter, and let migration code call the proof crate through a narrow
trait or function boundary. That keeps proof format/versioning independent of
the scheduler and database connection code.
