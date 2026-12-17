# pg-stream

[![Resplix Engine](https://img.shields.io/badge/Resplix-Ecosystem-0A84FF?style=flat-square&logo=data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCAyNCAyNCIgZmlsbD0id2hpdGUiPjxwYXRoIGQ9Ik0xMiAyTDIgN3YxMGwxMCA1IDEwLTVWN0wxMiAybTggMTQuNWwtOCA0LTgtNHYtOC41bDgtNCA4IDR2OC41eiIvPjwvc3ZnPg==)](https://resplix.com)
[![PostgreSQL Sibling: pg-stream](https://img.shields.io/badge/PostgreSQL-pg--stream-336791?style=flat-square&logo=postgresql&logoColor=white)](https://github.com/resplix/pg-stream)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Built with Rust](https://img.shields.io/badge/Built%20with-Rust-orange?style=flat-square&logo=rust&logoColor=white)](https://www.rust-lang.org)

> Verifiable Change Data Capture for PostgreSQL: CTID-sharded snapshots,
> per-shard crash-resumable checkpoints, physical WAL capture, and cryptographic BLAKE3 Merkle
> integrity proofs. Written in Rust.


> **Part of the [Resplix](https://resplix.com) verifiable data ecosystem.**  
> Moving data across PostgreSQL? Use `pg-stream`. Moving data across MongoDB? Check out [`mongo-stream`](https://github.com/resplix/mongo-stream) for WiredTiger B-Tree chunk slicing.


> [!NOTE]
> **Go Prototype Branch**: The initial Go prototype has been moved to the [`go-prototype`](https://github.com/resplix/pg-stream/tree/go-prototype) branch. The `main` branch contains the Rust implementation, which is still being validated and is not production-ready.

## What This Is

`pg-stream` explores whether PostgreSQL storage primitives can be combined into a practical engine for large-scale backup, restore, and streaming workflows.

The core idea is simple: PostgreSQL already gives us MVCC snapshots, CTIDs, page layout, WAL, and replication protocols. The open question is whether those primitives can be composed into a faster, safer, more parallel data movement layer than the default table-oriented backup model.

This repository is developed in two phases across git branches:

* `go-prototype` branch: Houses the original Go Phase 1 working prototype, orchestration layer, and verification tests.
* `main` branch: Houses the active Rust implementation (`rust/`), focused on CTID-sharded copying, checkpoints, Merkle hashing, and physical WAL capture. Production readiness is not yet established.

## Why It Exists

The immediate motivation is enterprise backup and restore at TB scale.

Large PostgreSQL clusters tend to hit the same limits:

* `pg_dump` parallelizes by object, not by intra-table storage ranges
* large relations become the bottleneck
* restore time is often too slow for realistic recovery targets
* memory and streaming overhead become visible at scale

`pg-stream` is an attempt to build a cleaner primitive underneath that workflow:

> freeze a consistent snapshot, split a relation into safe physical partitions, scan those partitions in parallel, and later merge in WAL-backed changes where needed.

## Working Hypotheses

The current research model is:

* `CTID` is a useful experimental partition hint, but not a final correctness boundary
* heap pages are a stronger physical unit for partitioning
* exported snapshots are the consistency anchor
* WAL is the correctness and incremental-update layer

## Repository Layout (`main` branch)

```text
pg-stream/
├── README.md
├── docs/
│   └── postgres-internals.md
└── rust/
    ├── Cargo.toml
    ├── core/               # Sharding, CTID, checkpoints, Merkle tree, WAL replication
    ├── cli/                # CLI frontend: migrate, wal-stream, verify
    ├── coordinator/        # Standalone coordinator binary
    └── worker/             # Standalone worker binary
```
```text
*(Note: The Go prototype files described below are located on the `go-prototype` git branch).*

## Go Prototype Shape (`go-prototype` branch)

The Go scaffold was split into three responsibilities:
├── Makefile
├── docker/
│   └── docker-compose.yml        # PostgreSQL test containers
├── rust/
│   ├── Cargo.toml                # Workspace manifest
│   ├── core/                     # Shared library (CTID, sharding, snapshots, Merkle proofs, WAL replication)
│   ├── cli/                      # Unified CLI: migrate | wal-stream | verify
│   ├── coordinator/              # Coordinator binary
│   └── worker/                   # Shard worker binary
├── test/
│   ├── setup-dvdrental.sh        # Download and load dvdrental dataset
│   └── test-migration.sh         # End-to-end migration and validation scripts
└── docs/
    └── postgres-internals.md     # In-depth technical documentation
```

*Branch Note:* The original Go prototype code is preserved on the [`go-prototype`](https://github.com/resplix/pg-stream/tree/go-prototype) branch.

## Rust Architecture

The Rust workspace contains five crates: `core`, `cmd/cli`, `cmd/testall`,
`coordinator`, and `worker`. The coordinator and worker are local prototypes;
the Rust implementation is still under development.

## Research Questions

1. Can CTID-based slicing produce complete and duplicate-free scans under a fixed snapshot?
2. How do HOT updates affect physical partition boundaries?
3. When should the model switch from CTID ranges to page ranges?
4. How much speedup is realistic versus a single `COPY` or `pg_dump` path?
5. What is the first correctness failure mode under concurrent writes?
6. How should WAL be merged into the base snapshot stream?

## Current Status

Phase 1 (Go prototype) is complete on the `go-prototype` branch. A recorded
Docker-backed `make test-all` run reported migrations of about 22.5 million rows
with zero shard failures and matching count/fingerprint checks for 28 tables.
The same run logged PostgreSQL schema-restore errors, which the harness did not
previously make fatal, and its CDC child was left running after the workload.
The harness now stops on restore SQL errors and manages that child; rerun it to
confirm the changes. This local result does not establish production readiness
for concurrent-write correctness, distributed coordination, or managed
providers. Verification checks counts and fingerprints; migration Merkle roots
are not recomputed from the target. See [the Rust status and integration
notes](rust/README.md) and [dataset sizes and PostgreSQL physical
sizing](docs/dataset-sizing.md).

---

## Quickstart — Phase 1 (Go Prototype on `go-prototype` branch)

To run the Go prototype, switch to the `go-prototype` branch:
```bash
git checkout go-prototype
```
* **`pg-stream-core`**: Core engine containing:
  - `ctid`: Block and offset formatting and parsing.
  - `shard`: Block-range partitioning and per-shard atomic JSON checkpoints.
  - `snapshot`: MVCC snapshot export and synchronization.
  - `migrate`: High-throughput parallel row copy and streaming Merkle tree batch hashing.
  - `wal`: Physical replication receiver that persists contiguous PostgreSQL WAL bytes in a local journal.
  - `pg`: Connection helpers and system catalog inspection.
* **`pg-stream-cli`**: Unified CLI application with commands for `migrate`, `verify`, and `wal-stream`.
* **`pg-stream-coordinator`**: Plans snapshots, slices tables into CTID partitions, and assigns shard ranges to workers.
* **`pg-stream-worker`**: Receives an exported snapshot and block range to execute fast physical scans.

---

## Quickstart (Rust)

### Prerequisites

- Docker + Docker Compose
- Current stable Rust and Cargo
- `psql`, `pg_isready`, `curl` (for dataset setup; `pg_restore` and `pg_dump`
  run inside the PostgreSQL source container)
- `make`

### 1. Start Infrastructure & Load Dataset

```bash
# Start PostgreSQL containers (source on 5432, target on 5433)
make db-start

# Download and load dvdrental dataset into source DB
make dataset
```

### 2. Build Rust Binaries

```bash
make build-rust
# or directly with Cargo:
cargo build --release --manifest-path rust/Cargo.toml
```

### 3. Run Migration & Verification

```bash
# Run CTID-sharded migration with 10 shards
make migrate-rust

# Verify row counts and MD5 hashes across source and target
make verify-rust

# Run visual SQL side-by-side verification
make sql-verify-all
```

### 4. Capture physical WAL

Create a physical slot with WAL reserved on the source, and use the LSN it returns
to start the capture. Supply the connection and authentication for your source
through `SOURCE_DSN` and the usual PostgreSQL connection settings. The source must
allow your replication role to connect to the `replication` entry in
`pg_hba.conf`. The Compose source initializes that rule on new volumes.

```sh
psql "$SOURCE_DSN" -c "SELECT * FROM pg_create_physical_replication_slot('pg_stream_physical', true);"
make wal-stream-rust WAL_START_LSN=0/1234568 # replace with the returned LSN
# Restart using the same slot and state directory.
make wal-stream-rust WAL_RESUME=1
```

### 5. Cleanup

```bash
make db-reset     # Stop containers and delete all volumes
```

---

## Prototype Results

The Phase 1 prototype successfully migrated the dvdrental dataset in parallel, recovered from simulated crashes, and verified exact row counts.

**End-to-End Output:**
```text
  ✓ Checkpoint files were saved before crash
  [INFO]  Resuming migration from checkpoints...
03:05:15.600603 OK:   shard[0] public.address blocks[0-0] — 86 rows
03:05:15.600610 OK:   shard[2] public.film_actor blocks[8-11] — 740 rows
03:05:15.601604 migrate: complete — 44820 rows, 85 shards, 0 failures
  ✓ Resumption complete — all tables verified (no duplicates, no missing rows)

════════════════════════════════════════
  PASS: 3   FAIL: 0
════════════════════════════════════════
```

**Target SQL Verification:**
```text
NOTICE:  actor                : 200 rows
NOTICE:  store                : 2 rows
NOTICE:  address              : 603 rows
NOTICE:  category             : 16 rows
NOTICE:  city                 : 600 rows
NOTICE:  country              : 109 rows
NOTICE:  customer             : 599 rows
NOTICE:  film_actor           : 5462 rows
NOTICE:  film_category        : 1000 rows
NOTICE:  inventory            : 4581 rows
NOTICE:  language             : 6 rows
NOTICE:  rental               : 16044 rows
NOTICE:  staff                : 2 rows
NOTICE:  payment              : 14596 rows
NOTICE:  film                 : 1000 rows
```

---

## Repository Layout (Branch Structure)

### `main` (Rust Production Workspace)
```
pg-stream/
├── README.md
├── docs/
│   └── postgres-internals.md     # CTID, WAL, proto_version matrix, compatibility
└── rust/
    ├── Cargo.toml                # Workspace definition
    ├── core/                     # CTID, sharding, checkpoints, Merkle tree, WAL replication
    ├── cli/                      # CLI binary: migrate, wal-stream, verify
    ├── coordinator/              # Coordinator binary
    └── worker/                   # Worker binary
```

### `go-prototype` (Archived Go Validation Prototype)
```
pg-stream/
├── docker/
│   └── docker-compose.yml        # source (5432) + target (5433) PostgreSQL 16
├── go/
│   ├── cmd/                      # Coordinator & CLI
│   ├── internal/                 # Snapshot, scan, ctid, shard, wal
│   └── go.mod
└── test/
    ├── setup-dvdrental.sh        # download + load dvdrental
    └── test-migration.sh         # end-to-end: migrate → verify → crash resume
```

---

## Key Design Decisions

| Decision | Rationale |
|---|---|
| CTID sharding (not row-id) | Physical I/O locality; no index required |
| MVCC snapshot export | All shards see the same consistent state |
| Per-shard JSON checkpoints | Atomic write-rename; crash → resume in O(last_batch) |
| BLAKE3 Merkle tree | Tamper-evident batch proofs without re-reading source |
| `pg-walstream` for WAL | Physical replication protocol, keepalives, and standby feedback |

---

## Documentation

[`docs/postgres-internals.md`](docs/postgres-internals.md) covers:

- **CTID** - format, physical storage, UPDATE/VACUUM behaviour, petabyte scale math
- **WAL** - LSN, segments, logical decoding pipeline
- **Logical Replication Protocol** - proto_version 1–4 message types, slot lifecycle
- **Version Compatibility Matrix** - feature availability per PG version, backup/restore rules (physical vs logical vs pg-stream)
- **Checkpointing** - atomic write model, failure recovery walkthrough
- **Merkle Verification** - tree construction, BatchHasher, planned target-side verification


## CLI and Make reference

Run the commands directly with `pg-stream <command>`, or use the equivalent
Make target from the repository root. Make runs the CLI from the checkout via
Cargo. Set `PG_STREAM_BIN=/path/to/pg-stream` to use an existing binary.
Run `make help` for the target list or `pg-stream <command> --help` for CLI flags.

| CLI command | Make target | Purpose |
| --- | --- | --- |
| `migrate` | `make migrate` | Copy rows to a running target and resume from transactional batch receipts. |
| `verify` | `make verify` | Compare source and target row counts and checksums. |
| `wal-stream` | `make wal-stream` | Capture physical WAL and resume from a durable LSN. |
| `wal-export` | `make wal-export` | Export a complete segment-aligned WAL range. |
| `backup-stream` | `make backup-stream` | Stream a base backup into a new archive directory. |
| `backup-job` | `make backup-job` | Acquire a base backup and archive the WAL required to recover it. |
| `backup-transfer` | `make backup-transfer` | Transfer a completed archive through a resumable journal. This command is experimental. |

The previous `migrate-rust`, `verify-rust`, and `wal-stream-rust` targets are
available as aliases.

## Resume a direct database migration

`pg-stream migrate` streams rows into a running target and commits each batch
and its receipt in one target transaction. The checkpoint directory stores the
automatically generated job ID. Use `--migration-id ID` to supply the ID explicitly. Prepare the
target tables first. The target role must be able to create and use the
`_pg_stream` receipt schema. Retry with the same checkpoint directory or explicit ID, source, target, and
shard and batch options. Legacy filesystem checkpoints require a fresh target
and checkpoint directory because they cannot prove what the target committed. This mode reads progress from the target receipts.

Keep the source tables unchanged between attempts. An interrupted process
cannot continue using the previous process's PostgreSQL snapshot. Retain the
target tables and receipts while a migration can still resume. The receipt
prevents a committed batch from being applied twice.

```sh
pg-stream migrate --source "$SOURCE_DSN" --target "$TARGET_DSN" --schema public \
  --shards 10 --workers 4 --batch-blocks 100 --checkpoint-dir ./checkpoints/copy-001
pg-stream verify --source "$SOURCE_DSN" --target "$TARGET_DSN" --schema public

make migrate SOURCE_DSN="$SOURCE_DSN" TARGET_DSN="$TARGET_DSN" \
  SCHEMA=public SHARDS=10 WORKERS=4 BATCH_BLOCKS=100 CHECKPOINT_DIR=./checkpoints/copy-001
make verify SOURCE_DSN="$SOURCE_DSN" TARGET_DSN="$TARGET_DSN" SCHEMA=public
```

Set `MIGRATION_ID` in Make to pass an explicit `--migration-id`. Reuse the same
settings and ID or checkpoint directory on restart. Without DSN overrides,
Make uses the local Compose `dvdrental` databases for migration and verification.

## Stream a base backup

`backup-stream` uses `pg_basebackup` from `PATH` and writes `base.tar` and its
backup manifest into a new directory. Provide a replication role and use
libpq authentication settings such as `PGPASSFILE`. Create the parent of
the output directory first. Retain the required WAL separately for recovery,
or use the coordinated backup job below.

```sh
pg-stream backup-stream --host db.example.com --port 5432 --user backup \
  --output-dir ./backups/base-001
make backup-stream BACKUP_HOST=db.example.com BACKUP_PORT=5432 \
  BACKUP_USER=backup BACKUP_OUTPUT_DIR=./backups/base-001
```

If acquisition is interrupted, rerun the backup from the beginning. Add
`--fast-checkpoint` or `BACKUP_FAST_CHECKPOINT=1` to request a fast checkpoint.

## Transfer a completed backup archive

The experimental `backup-transfer` command journals the bytes of an immutable
archive. Keep the original file unchanged until the transfer completes. Use
the same source, state directory, and output when resuming.

```sh
pg-stream backup-transfer --source ./backups/base-001/base.tar \
  --state-dir ./checkpoints/transfer-001 --output ./base-copy.tar
pg-stream backup-transfer --source ./backups/base-001/base.tar \
  --state-dir ./checkpoints/transfer-001 --output ./base-copy.tar --resume

make backup-transfer BACKUP_SOURCE=./backups/base-001/base.tar \
  BACKUP_STATE_DIR=./checkpoints/transfer-001 BACKUP_OUTPUT=./base-copy.tar
make backup-transfer BACKUP_SOURCE=./backups/base-001/base.tar \
  BACKUP_STATE_DIR=./checkpoints/transfer-001 BACKUP_OUTPUT=./base-copy.tar BACKUP_RESUME=1
```

Keep the original backup manifest and any separate tablespace archives with
the transferred artifact for verification and recovery.

### Relay mode

Use `--mode relay` to transfer a completed backup through two bounded WAL spools. A background worker writes the verified restore file on the target filesystem. Keep the source immutable and rerun the same command with the same paths after an interruption. Use the restore file after the command succeeds.

```sh
pg-stream backup-transfer --mode relay --source ./backups/base-001/base.tar \
  --state-dir ./checkpoints/relay-001 \
  --destination-state-dir /restore/state/001 --output /restore/base-001.tar

make backup-relay BACKUP_SOURCE=./backups/base-001/base.tar \
  BACKUP_RELAY_STATE_DIR=./checkpoints/relay-001 \
  BACKUP_DESTINATION_STATE_DIR=/restore/state/001 BACKUP_OUTPUT=/restore/base-001.tar
```

The relay and destination directories can be on separate mounted filesystems accessible to the CLI. Each spool defaults to 64 MiB and can be set with `--relay-max-bytes` and `--destination-max-bytes`. Use `--minimum-free-bytes` to change the 32 MiB filesystem reserve. The target still needs room for the restored backup. Use PostgreSQL's restore procedure after transfer completes.

#### What the two spool directories contain

`--state-dir` (or `BACKUP_RELAY_STATE_DIR` with Make) is the **relay WAL spool**. It stores source chunks durably received but not yet safely handed off to the destination spool. `--destination-state-dir` (or `BACKUP_DESTINATION_STATE_DIR`) is the **destination WAL spool**. It stores handed-off chunks until the restore worker writes and syncs them to the output file; its `RESTORE` checkpoint records the durable byte offset. Each spool has its own `chunks/` WAL and job binding state. A full destination spool applies backpressure; the relay pauses source reads when its own bounded spool also fills.

The output path, such as `/restore/base-001.tar`, is the separate **restore artifact**, not the destination spool. It must have room for the complete backup even though each WAL spool is bounded. Keep the immutable source, both spool paths, output path, and chunk size unchanged when resuming. The relay verifies the completed file's byte count and BLAKE3 identity before PostgreSQL recovery uses it. `make test-recovery` exercises interruption and resumption of this relay path, then restores PostgreSQL from the backup and exported WAL. `make test-fault` exercises the separate row-migration path.

## Run a coordinated backup job

`backup-job` starts the physical WAL receiver before acquiring the base backup.
Keep a dedicated physical replication slot and supply a segment-aligned
`--start-lsn` whose segment the slot retains, plus the source WAL segment size
in bytes. Use the same settings and output directory to restart a failed job.

```sh
pg-stream backup-job --host db.example.com --user backup --slot backup_job \
  --start-lsn 0/02000000 --segment-size 16777216 --output-dir ./backups/backup-001

make backup-job BACKUP_HOST=db.example.com BACKUP_PORT=5432 BACKUP_USER=backup \
  WAL_SLOT=backup_job WAL_START_LSN=0/02000000 WAL_SEGMENT_SIZE=16777216 \
  BACKUP_OUTPUT_DIR=./backups/backup-001
```

The output directory holds the completed backup in `base/`, the capture journal
in `wal/`, and full PostgreSQL WAL segments in `archive/`. The job publishes
`ready.json` after comparing the full required archive range with the durable
WAL journal and verifying the base backup's integrity record. Leave both the
journal and the integrity record in place to revalidate a completed job.
Backups created before integrity records were added need a new acquisition. It reuses a completed base backup after interruption and
restarts an incomplete acquisition. WAL capture resumes from the last durable
source position. The job supports a single timeline and may wait for the last
required segment to finish. [PostgreSQL backup manifest WAL ranges](https://www.postgresql.org/docs/18/backup-manifest-wal-ranges.html)

### Restore a coordinated backup

`restore` relays `base/base.tar` and each required WAL segment through bounded
WAL spools, checks the bundle ranges against `backup_manifest`, runs
`pg_verifybackup`, and prepares a new data directory with a local WAL
`restore_command`. It does not replace an existing data directory or start the
server. Keep the source bundle and both spool paths unchanged to resume.

```sh
pg-stream restore --source ./backups/backup-001 \
  --target-dir /restore/pgdata \
  --spool-dir /restore/state/relay \
  --dest-spool-dir /restore/state/destination

pg_ctl -D /restore/pgdata start
```

PostgreSQL replays the archived WAL to the backup's consistent recovery point
and promotes the restored instance. The restore area needs room for the
extracted data directory and its WAL archive; the two spool limits only bound
in-flight chunks.

## Capture and export physical WAL

The CLI's `wal-stream` command captures raw PostgreSQL WAL from a precreated
physical replication slot into a local `wal-rs` journal. Use `--start-lsn`
for a new journal and `--resume` with the same source, slot, and
`--state-dir` for a restart. Use `--until-lsn` for a bounded capture.
Resume validates the source system identifier and timeline before streaming,
and feedback advances only when the corresponding contiguous bytes are durable.

```sh
pg-stream wal-stream --source "$SOURCE_DSN" --slot pg_stream_physical \
  --state-dir ./checkpoints/physical-wal --start-lsn 0/02000000
pg-stream wal-stream --source "$SOURCE_DSN" --slot pg_stream_physical \
  --state-dir ./checkpoints/physical-wal --resume

make wal-stream SOURCE_DSN="$SOURCE_DSN" WAL_SLOT=pg_stream_physical \
  WAL_STATE_DIR=./checkpoints/physical-wal WAL_START_LSN=0/02000000
make wal-stream SOURCE_DSN="$SOURCE_DSN" WAL_SLOT=pg_stream_physical \
  WAL_STATE_DIR=./checkpoints/physical-wal WAL_RESUME=1
```

Use `--until-lsn` or `WAL_UNTIL_LSN` to stop at a specific LSN. The examples
assume the source slot retains the requested start position.

Use `wal-export` to turn a durable, segment-aligned range into a PostgreSQL
archive. Set `--segment-size` to the source's `wal_segment_size` in bytes.
The output directory must be new, and `--until-lsn` is exclusive.

```sh
pg-stream wal-export --state-dir ./checkpoints/physical-wal \
  --output-dir ./wal-archive --segment-size 16777216 \
  --start-lsn 0/02000000 --until-lsn 0/04000000

make wal-export WAL_STATE_DIR=./checkpoints/physical-wal WAL_OUTPUT_DIR=./wal-archive \
  WAL_SEGMENT_SIZE=16777216 WAL_START_LSN=0/02000000 WAL_UNTIL_LSN=0/04000000
```

Use the archive with a compatible base backup of the same PostgreSQL cluster
and an unbroken WAL range covering the backup and recovery target. Configure
PostgreSQL's `restore_command`, `recovery_target_lsn`, and `recovery.signal`
on the backup copy. PostgreSQL performs recovery. The capture and export
commands cover one timeline. [PostgreSQL archive recovery](https://www.postgresql.org/docs/18/continuous-archiving.html)

## Physical WAL recovery tests

Run the disposable PostgreSQL campaign on Linux with PostgreSQL tools on
`PATH` and Python installed:

```sh
make test-recovery
```

The equivalent Cargo and Python commands are:

```sh
cargo build --locked --manifest-path rust/Cargo.toml -p pg-stream-cli --features physical-chaos
cargo build --locked --manifest-path rust/Cargo.toml -p pg-stream-tests --example recovery_fault_proxy
python3 test/test-physical-resume.py rust/target/debug/pg-stream rust/target/debug/examples/recovery_fault_proxy
```

The test disconnects the receiver from disposable PostgreSQL and kills it at
two barriers, one before journal sync and one after sync but before feedback.
It compares the recovered bytes to the original WAL across a segment boundary.
It takes a base backup without bundled WAL and packages it as an immutable
archive. The test kills the experimental `backup-transfer` command before
and after a chunk sync, resumes the transfer from its `wal-rs` journal, and
verifies the completed archive byte for byte. In relay mode it kills the CLI after the destination spool commits and after the worker syncs the restore file. It resumes the transfer and verifies both spool limits. It then stops the source and
checks that PostgreSQL restores the transferred backup from exported WAL to
the selected LSN. Rows committed after the target are absent.

`backup-transfer` resumes transfer of a completed, immutable backup artifact.
An interrupted live `pg_basebackup` session still has to be rerun.
The test-only feature enables those barriers. `make test-recovery` also builds the TCP proxy helper from the pinned `fault-harness` test dependency. A standalone checkout can build it with Cargo and network access. Set `FAULT_PROXY` to an absolute path to use a different compatible proxy executable.

```sh
make test-recovery FAULT_PROXY=/path/to/tcp_proxy
```

---

## License

Apache 2.0
