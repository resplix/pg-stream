# pg-stream (Rust)

PostgreSQL snapshot copy and logical WAL streaming experiments, with CTID-based
work partitioning and checkpoint/Merkle hashing prototypes.

## Status

This Rust implementation is **not production ready yet**. The workspace builds
and its current unit tests pass, but it has no end-to-end PostgreSQL test suite
or published compatibility matrix. The verifier compares full-table row counts
and MD5 fingerprints; the migration path stores batch Merkle roots but does not
recompute them from the target during verification. Treat both as development
checks, not production integrity guarantees.

## Build and test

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

`make verify-rust` is an alias. The CLI prints counts and match indicators for
each source table, then exits nonzero for mismatches, query errors, or an empty
source schema.

## Current components

- `core`: snapshot helpers, CTID range planning, parallel copy/checkpoint code,
  verifier, and logical WAL decoder.
- `cmd/cli`: `migrate`, `verify`, and `wal-stream` commands.
- `coordinator` and `worker`: early local prototypes, not a distributed
  scheduler/worker service.
- `cmd/testall`: a PostgreSQL benchmark harness prototype; it currently assumes
  Docker containers, setup scripts, and a built `./pg-stream` binary that are
  not included in this Rust checkout. Its benchmark phases are not yet an
  end-to-end validation path here.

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
limits for logical replication slots, WAL senders, or supported plugins. Add
provider adapters for capability detection and setup, while keeping the actual
`pgoutput`/logical replication protocol handling in the core where possible.
Do not assume physical WAL access or superuser privileges from a managed
endpoint. Verify each provider and version before claiming support.

## Merkle proof extraction

The hash/tree implementation is already isolated near `BatchHasher`,
`build_merkle_root_from_leaves`, and `extract_binary_copy_rows` in
`core/src/migrate.rs`, but that file also owns migration orchestration. Extract
canonical row encoding and leaf hashing first into a small crate with explicit
algorithm/version identifiers and test vectors. Keep PostgreSQL COPY decoding
in an adapter, and let migration code call the proof crate through a narrow
trait or function boundary. That keeps proof format/versioning independent of
the scheduler and database connection code.
