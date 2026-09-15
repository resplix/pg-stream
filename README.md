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

## Running and Testing Locally

If you are using WSL or Linux, you can easily spin up a local PostgreSQL instance and test the Go streaming prototype.

### 1. Start the Database
We provide a `docker-compose` setup that stands up a Postgres 16 instance and automatically seeds it with 100,000 rows of test data.

```bash
cd docker
docker compose up -d
```

### 2. Run the Go Prototype
Once the database is ready, navigate to the `go` directory, fetch the dependencies, and run the coordinator.

```bash
cd ../go
go mod tidy
go run ./cmd/coordinator "postgres://stream_user:stream_password@localhost:5432/stream_db" test_data
```

You should see the coordinator dynamically slice the `test_data` table into page-range partitions, spin up worker goroutines, and stream the snapshot-consistent rows directly into a `test_data_backup.jsonl` file on disk.

## License

MIT
