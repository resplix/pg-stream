# pg-stream

> Verifiable Change Data Capture for PostgreSQL — CTID-sharded snapshots,
> per-shard crash-resumable checkpoints, WAL logical replication, and Merkle
> integrity proofs.  Go prototype → Rust production port.

## What This Is

`pg-stream` explores whether PostgreSQL storage primitives can be combined into a practical engine for large-scale backup, restore, and streaming workflows.

The core idea is simple: PostgreSQL already gives us MVCC snapshots, CTIDs, page layout, WAL, and replication protocols. The open question is whether those primitives can be composed into a faster, safer, more parallel data movement layer than the default table-oriented backup model.

This repository is intentionally split into two tracks:

* `go/` for the first working prototype and orchestration layer
* `rust/` for later high-throughput parsing and streaming experiments

## Why It Exists

The immediate motivation is enterprise backup and restore at TB scale.

Large PostgreSQL clusters tend to hit the same limits:

* `pg_dump` parallelizes by object, not by intra-table storage ranges
* large relations become the bottleneck
* restore time is often too slow for realistic recovery targets
* memory and streaming overhead become visible at scale

`pg-stream` is an attempt to build a cleaner primitive underneath that workflow:

> freeze a consistent snapshot, split a relation into safe physical partitions, scan those partitions in parallel, and later merge in WAL-backed changes where needed.

## MVP Direction

The first prototype should prove one thing before anything else:

**Can a single PostgreSQL table be decomposed into snapshot-consistent page or CTID ranges and scanned in parallel without missing or duplicating rows?**

If that works, the project can expand into:

* parallel export
* deterministic restore
* WAL integration
* CDC bootstrap
* distributed worker coordination

## Working Hypotheses

The current research model is:

* `CTID` is a useful experimental partition hint, but not a final correctness boundary
* heap pages are a stronger physical unit for partitioning
* exported snapshots are the consistency anchor
* WAL is the correctness and incremental-update layer

## Repository Layout

```text
pg-stream/
├── README.md
├── go/
│   ├── cmd/
│   │   ├── coordinator/
│   │   └── worker/
│   ├── internal/
│   │   ├── pg/
│   │   ├── scan/
│   │   └── snapshot/
│   └── go.mod
└── rust/
```

## Go Prototype Shape

The Go scaffold is split into three responsibilities:

* `cmd/coordinator`: plans a snapshot, builds partitions, and assigns work
* `cmd/worker`: receives a partition and executes the scan
* `internal/*`: shared types for PostgreSQL metadata, snapshot state, and scan partitioning

This keeps the first implementation small enough to validate the idea before adding WAL replay, restore orchestration, or distributed coordination.

## Research Questions

1. Can CTID-based slicing produce complete and duplicate-free scans under a fixed snapshot?
2. How do HOT updates affect physical partition boundaries?
3. When should the model switch from CTID ranges to page ranges?
4. How much speedup is realistic versus a single `COPY` or `pg_dump` path?
5. What is the first correctness failure mode under concurrent writes?
6. How should WAL be merged into the base snapshot stream?

## Current Status

This repository is in the research-and-prototype phase.

The goal is to document the architecture, prove the first scanning primitive in Go, and only then expand into restore and streaming work.

---

## Quickstart — Phase 1 (Go Prototype)

### Prerequisites

- Docker + Docker Compose
- Go 1.21+
- `pg_restore`, `psql`, `curl` (for dataset setup)

### 1. Start source + target PostgreSQL

```bash
cd docker
docker compose up -d
```

This starts two PostgreSQL 16 instances:
- `pg-source` on port **5432** — logical replication enabled (`wal_level=logical`)
- `pg-target` on port **5433** — migration destination

### 2. Load the dvdrental dataset

```bash
bash test/setup-dvdrental.sh
```

Downloads the dvdrental sample database (~3 MB), restores it into `pg-source`,
creates a publication for WAL streaming, and mirrors the schema to `pg-target`.

### 3. Run the migration

```bash
cd go
go run ./cmd/pg-stream migrate \
  --source "postgres://postgres:test@localhost:5432/dvdrental" \
  --target "postgres://postgres:test@localhost:5433/dvdrental" \
  --shards 10 \
  --workers 4 \
  --checkpoint-dir ./checkpoints
```

### 4. Verify data integrity

```bash
go run ./cmd/pg-stream verify \
  --source "postgres://postgres:test@localhost:5432/dvdrental" \
  --target "postgres://postgres:test@localhost:5433/dvdrental"
```

Expected output:
```
TABLE                           SRC_ROWS   DST_ROWS  ROWS_OK   SUM_OK
-----------------------------------------------------------------------
actor                               200        200       ✓         ✓
address                             603        603       ✓         ✓
category                             16         16       ✓         ✓
city                                600        600       ✓         ✓
...
```

### 5. Stream WAL changes

```bash
go run ./cmd/pg-stream wal-stream \
  --source "postgres://postgres:test@localhost:5432/dvdrental" \
  --publication dvdrental_pub \
  --slot pg_stream_slot
```

### 6. Run unit tests (no database required)

```bash
cd go
go test ./internal/... -v
```

### 7. Run the full end-to-end test

```bash
cd go && go build -o pg-stream ./cmd/pg-stream
cd ..
bash test/test-migration.sh ./go/pg-stream
```

---

## Repository Layout

```
pg-stream/
├── README.md
├── docker/
│   └── docker-compose.yml        # source (5432) + target (5433) PostgreSQL 16
├── go/
│   ├── cmd/
│   │   ├── coordinator/          # original prototype (reference)
│   │   └── pg-stream/            # Phase 1 CLI: migrate | wal-stream | verify
│   ├── internal/
│   │   ├── ctid/                 # CTID type, Parse/String, block range helpers
│   │   ├── shard/                # Shard planner + atomic JSON checkpoints
│   │   ├── migrate/              # Migrator, verifier, SHA-256 Merkle tree
│   │   ├── wal/                  # Logical replication decoder (pglogrepl)
│   │   ├── pg/                   # Connection helpers + system catalog queries
│   │   └── snapshot/             # MVCC snapshot export/import
│   └── go.mod
├── test/
│   ├── setup-dvdrental.sh        # download + load dvdrental
│   └── test-migration.sh         # end-to-end: migrate → verify → crash resume
└── docs/
    └── postgres-internals.md     # CTID, WAL, proto_version matrix, compatibility
```

---

## Key Design Decisions

| Decision | Rationale |
|---|---|
| CTID sharding (not row-id) | Physical I/O locality; no index required |
| MVCC snapshot export | All shards see the same consistent state |
| Per-shard JSON checkpoints | Atomic write-rename; crash → resume in O(last_batch) |
| SHA-256 Merkle tree | Tamper-evident batch proofs without re-reading source |
| `pglogrepl` for WAL | Native Go, proto_version 1–4, keepalive handling |
| proto_version auto-negotiation | Supports PG 13–17 out of the box |

---

## Documentation

[`docs/postgres-internals.md`](docs/postgres-internals.md) covers:

- **CTID** — format, physical storage, UPDATE/VACUUM behaviour, petabyte scale math
- **WAL** — LSN, segments, logical decoding pipeline
- **Logical Replication Protocol** — proto_version 1–4 message types, slot lifecycle
- **Version Compatibility Matrix** — feature availability per PG version, backup/restore rules (physical vs logical vs pg-stream)
- **Checkpointing** — atomic write model, failure recovery walkthrough
- **Merkle Verification** — tree construction, BatchHasher, planned target-side verification

---

## License

MIT
