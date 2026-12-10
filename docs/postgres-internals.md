# PostgreSQL Internals Reference for pg-stream

> **Purpose**: This document is the authoritative engineering reference for the
> PostgreSQL primitives that pg-stream is built on top of.  Every design decision
> in the codebase traces back to something explained here.  Read this before
> touching the code.

---

## Table of Contents

1. [CTID — Tuple Identifier](#1-ctid--tuple-identifier)
2. [WAL — Write-Ahead Log](#2-wal--write-ahead-log)
3. [Logical Replication Protocol](#3-logical-replication-protocol)
4. [PostgreSQL Version Compatibility Matrix](#4-postgresql-version-compatibility-matrix)
5. [Checkpointing Model](#5-checkpointing-model)
6. [Merkle Verification](#6-merkle-verification)
7. [Research Questions Answered](#7-research-questions-answered)

---

## 1. CTID — Tuple Identifier

### What is a CTID?

Every heap tuple (row) in PostgreSQL has a system column called `ctid` of type
`tid` (Tuple Identifier).  It encodes the **physical location** of the row in the
relation's heap file:

```
ctid = (block_number, item_number)
       ─────────────  ───────────
       uint32         uint16
       0-indexed      1-indexed
```

- **block_number** — the heap page number, starting at 0.  Each page is
  `current_setting('block_size')` bytes wide (default: **8,192 bytes**).
- **item_number** — the slot within the page's item pointer array (1-indexed).

```sql
-- Inspect CTIDs directly:
SELECT ctid, * FROM film LIMIT 5;
--  ctid  | film_id | title
-- -------+---------+-------
--  (0,1) |       1 | Academy Dinosaur
--  (0,2) |       2 | Ace Goldfinger
```

### Physical Storage Layout

A PostgreSQL heap file is a sequence of 8 KB pages:

```
Heap file (relation.heap)
┌──────────┬──────────┬──────────┬──────────┐
│  Page 0  │  Page 1  │  Page 2  │  ...     │  ← block_number
│ ┌──┬──┐  │ ┌──┬──┐  │          │          │
│ │t1│t2│  │ │t3│t4│  │          │          │  ← item_number (slots)
│ └──┴──┘  │ └──┴──┘  │          │          │
└──────────┴──────────┴──────────┴──────────┘
```

### Maximum CTID Range (Physical Scale)

```
block_number: uint32  →  max 4,294,967,295 pages
page size:    8,192 bytes

Max table size = 4,294,967,295 × 8,192 ≈ 32 TB per heap file

PostgreSQL splits heap files into 1 GB segments internally, but the ctid
block counter spans all segments continuously — so a 32 TB table has
block numbers from 0 to ~4,194,304,000.
```

> **For petabyte-scale tables**: PostgreSQL supports tablespaces across
> multiple volumes, but a single relation's heap is still addressed by the
> same uint32 block counter.  Petabyte tables require PostgreSQL partitioning
> (multiple relations, each with its own ctid space).

### Why CTID is Ideal for Sharding

| Property | Benefit |
|---|---|
| Physical location | Maps 1:1 to sequential I/O; no index traversal |
| No index required | Shard planning uses `pg_relation_size()`, not queries |
| Range-scannable | `WHERE ctid BETWEEN '(0,0)'::tid AND '(999,65535)'::tid` |
| Stable within snapshot | Under an MVCC snapshot, a ctid does not move |
| Deterministic | Given a snapshot, each ctid uniquely addresses one row |

### Querying by CTID Range

```sql
-- All rows in blocks 0–99 (shard 0 of a 10-shard plan):
SELECT * FROM film
WHERE ctid >= '(0,0)'::tid
  AND ctid <= '(99,65535)'::tid;
```

The `::tid` cast is **required** — PostgreSQL does not coerce text literals to
tid implicitly in a WHERE clause.

### How CTID Behaves on UPDATE

This is the most important limitation for CDC correctness:

```
Before UPDATE:   ctid = (5, 12)   ← old tuple, marked dead
After  UPDATE:   ctid = (7, 3)    ← new tuple, new physical location
```

PostgreSQL never updates a tuple in-place (MVCC).  Every UPDATE:
1. Creates a new tuple at a new ctid
2. Marks the old tuple's `xmax` with the updating transaction's XID
3. The old ctid is "dead" and invisible after the transaction commits

**HOT Update exception**: If the new tuple fits on the same page and no
indexed column changed, PostgreSQL uses a HOT (Heap-Only Tuple) chain.
The new tuple still gets a new offset (`(5, 14)` instead of `(5, 12)`),
but stays in the same block.  Index entries still point to the old item
pointer, which chains to the new one.

**Implication for pg-stream**: pg-stream always exports a snapshot before
sharding.  Within a fixed snapshot, ctids are stable — a ctid you read
during shard planning refers to exactly the same tuple for the lifetime of
the transaction.

### How VACUUM Affects CTIDs

`VACUUM` (non-full) marks dead tuples as reusable but does **not** move
live tuples.  CTIDs of live rows are preserved.

`VACUUM FULL` rewrites the entire heap, compacting pages.  **All CTIDs
change.**  This is why pg-stream must complete before any `VACUUM FULL` runs
on the source, or use the snapshot to guard against it.

`AUTOVACUUM` runs regular VACUUM (non-full) by default.  It is safe to run
concurrently with pg-stream's MVCC-snapshot-based scan.

---

## 2. WAL — Write-Ahead Log

### What is WAL?

The Write-Ahead Log is PostgreSQL's durability mechanism.  Before any data
page is modified on disk, the change is first recorded in the WAL.  This
guarantees that on crash, the database can replay WAL records to restore
a consistent state.

### WAL Segments

WAL is stored in `$PGDATA/pg_wal/` as 16 MB segment files named with a
24-hex-character LSN:

```
pg_wal/
  000000010000000000000001   ← segment 1
  000000010000000000000002   ← segment 2
  ...
```

Segment size can be changed at `initdb` time (`--wal-segsize`).  The
default of 16 MB is appropriate for most workloads.

### LSN — Log Sequence Number

An LSN (Log Sequence Number) is a **64-bit monotonically increasing offset**
into the WAL stream.  It is displayed in hex as `high32/low32`:

```
SELECT pg_current_wal_lsn();
-- 0/3A2B10F8

-- Arithmetic:
SELECT pg_current_wal_lsn() - '0/3A000000'::pg_lsn;
-- 2838776  (bytes since that LSN)
```

LSNs are used to:
- Track replication progress (subscriber's `flush_lsn`)
- Mark checkpoints
- Identify exactly where in the WAL a change occurred

### Physical vs Logical Replication

| | Physical | Logical |
|---|---|---|
| **Unit** | Raw WAL bytes (page-level) | Decoded row-level changes |
| **Receiver** | Standby PostgreSQL (same major version) | Any consumer (same or newer PG version) |
| **Output** | Block images + WAL records | INSERT / UPDATE / DELETE events |
| **Tool** | `pg_basebackup`, streaming replication | `pg_logical`, `pgoutput`, `wal2json` |
| **Schema required on target** | No (byte copy) | Yes |
| **Cross-version** | No (must match major version) | Yes (publisher ≤ subscriber) |

### WAL Levels

```sql
ALTER SYSTEM SET wal_level = 'replica';  -- sufficient for pg-stream physical capture
-- Options: minimal < replica < logical
```

- **minimal** — enough WAL to recover from crash only
- **replica** — physical streaming replication
- **logical** — logical decoding enabled; required for publication/subscription

### How Logical Decoding Works

```
WAL stream (binary)
     │
     ▼
Output Plugin (pgoutput)
     │  ← transforms WAL records into logical messages
     ▼
Replication Slot
     │  ← holds LSN progress; WAL is retained until client ACKs
     ▼
Logical subscriber
     │
     ▼
Decoded Changes (BEGIN, INSERT, UPDATE, DELETE, COMMIT)
```

PostgreSQL retains WAL segments until **all active replication slots** have
confirmed (via `flush_lsn`) that they have received them.  An inactive slot
that falls too far behind causes **WAL accumulation** and eventual disk fill.

> **pg-stream operational note**: Always delete replication slots when they
> are no longer needed.  Monitor `pg_replication_slots.lag_bytes`.

---

## 3. Logical Replication Protocol

### Output Plugins

PostgreSQL 10+ ships `pgoutput` built-in.  Third-party plugins:
- `wal2json` — JSON output (useful for debugging)
- `decoderbufs` — Protocol Buffers (used by Debezium)
- `pgoutput` — PostgreSQL native, used by pg-stream

pg-stream uses **pgoutput exclusively** via the `pglogrepl` Go library.

### Publications and Subscriptions

```sql
-- Source: create a publication
CREATE PUBLICATION dvdrental_pub FOR ALL TABLES;
-- Or selectively:
CREATE PUBLICATION orders_pub FOR TABLE orders, order_items;

-- Target: create a subscription (built-in logical replication)
CREATE SUBSCRIPTION dvdrental_sub
  CONNECTION 'host=source user=postgres dbname=dvdrental'
  PUBLICATION dvdrental_pub;
```

pg-stream bypasses the built-in subscription machinery and connects
directly to the replication slot, giving full control over processing and
checkpointing.

### Message Types (proto_version 1)

| Byte | Message | Description |
|---|---|---|
| `B` | Begin | Start of a transaction |
| `C` | Commit | Transaction successfully committed |
| `R` | Relation | Schema of a table (sent before first row change) |
| `T` | Type | Custom type definition |
| `O` | Origin | Replication origin information |
| `I` | Insert | New row inserted |
| `U` | Update | Existing row updated |
| `D` | Delete | Row deleted |
| `Y` | Type | (alias for T in some contexts) |

### Replication Slot Lifecycle

```sql
-- Create:
SELECT pg_create_logical_replication_slot('my_slot', 'pgoutput');

-- Inspect:
SELECT slot_name, confirmed_flush_lsn, wal_status, lag_bytes
FROM pg_replication_slots;

-- Advance (mark WAL as consumed):
SELECT pg_replication_slot_advance('my_slot', pg_current_wal_lsn());

-- Drop (release WAL retention):
SELECT pg_drop_replication_slot('my_slot');
```

---

## 4. PostgreSQL Version Compatibility Matrix

### What Each proto_version Adds

| proto_version | Min PG Version | New Messages | New Capabilities |
|---|---|---|---|
| **1** | 13.0 | `B C R T I U D Y O` (full base set) | Large transactions buffered to disk before send |
| **2** | 14.0 | `S` StreamStart, `E` StreamStop, `c` StreamCommit, `A` StreamAbort | Large transactions streamed before commit; lower memory usage |
| **3** | 15.0 | `P` PreparedXact, `f` CommitPrepared, `r` RollbackPrepared | Two-phase commit (2PC) decoding; row filtering in publications |
| **4** | 16.0 | COPY protocol messages | COPY-based initial table sync; bidirectional replication; binary value encoding |

### Feature Availability by PostgreSQL Version

| Feature | PG 9.4 | PG 10 | PG 11 | PG 12 | PG 13 | PG 14 | PG 15 | PG 16 | PG 17 |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| `wal_level=logical` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `pgoutput` plugin | — | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| Publications / Subscriptions | — | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| proto_version 1 | — | — | — | — | ✓ | ✓ | ✓ | ✓ | ✓ |
| proto_version 2 | — | — | — | — | — | ✓ | ✓ | ✓ | ✓ |
| proto_version 3 | — | — | — | — | — | — | ✓ | ✓ | ✓ |
| proto_version 4 | — | — | — | — | — | — | — | ✓ | ✓ |
| Row filtering in publications | — | — | — | — | — | — | ✓ | ✓ | ✓ |
| Column filtering in publications | — | — | — | — | — | — | — | ✓ | ✓ |
| Incremental backup | — | — | — | — | — | — | — | — | ✓ |
| Slot synchronisation | — | — | — | — | — | — | — | — | ✓ |
| Bidirectional logical replication | — | — | — | — | — | — | — | ✓ | ✓ |

### Backup and Restore Compatibility Matrix

This is the table that answers: *"I backed up on PG X — can I restore on PG Y?"*

#### Physical Backup (pg_basebackup, streaming replication)

Physical backups are **byte-for-byte copies** of the data directory.
They are tied to the **exact major version** (and sometimes minor version
for specific WAL format changes).

| Backup PG | Restore PG | Compatible? | Notes |
|---|---|:---:|---|
| 15 | 15 | ✅ | Same major version — always safe |
| 15 | 16 | ❌ | Heap/WAL format incompatible; use `pg_upgrade` |
| 15 | 14 | ❌ | Downgrade is never supported |
| 16 | 17 | ❌ | Must use `pg_upgrade` for major version transition |

> **Rule**: Physical backup = same major version, period.  Use `pg_upgrade`
> to cross major versions.  Minor versions within the same major (e.g.
> 15.3 → 15.6) are always compatible.

#### Logical Backup (pg_dump / pg_restore)

`pg_dump` produces SQL or custom-format dumps.  These are **forward-compatible**
within limits:

| Dump PG | Restore PG | Compatible? | Notes |
|---|---|:---:|---|
| 13 | 16 | ✅ | Forward-compatible; data types and SQL are stable |
| 15 | 16 | ✅ | Standard forward migration |
| 16 | 15 | ⚠️ | May fail if dump uses PG16-only features (e.g. new data types) |
| 16 | 12 | ❌ | Large version gap; likely incompatible syntax/features |
| 14 | 17 | ✅ | 3 major versions forward — works for standard schemas |

> **Rule**: `pg_dump` dumps are generally safe to restore **forward** by
> 1–3 major versions.  Dumps that rely on new system catalog structures,
> new types, or new functions may fail on older versions.  Always test.

#### Logical Replication (pgoutput)

Logical replication can span major versions, but only in the **forward direction**:

| Publisher PG | Subscriber PG | Compatible? | Notes |
|---|---|:---:|---|
| 13 | 16 | ✅ | Publisher ≤ subscriber: supported |
| 15 | 16 | ✅ | Standard production upgrade path |
| 16 | 15 | ❌ | Publisher > subscriber: not supported |
| 16 | 16 | ✅ | Same version: always works |
| 10 | 16 | ⚠️ | Technically works; proto negotiation uses v1; test carefully |

> **Rule**: In logical replication, publisher version MUST be ≤ subscriber
> version.  The client negotiates the proto_version down to the server's
> maximum — so a PG16 subscriber connecting to a PG13 publisher will use
> proto_version 1.

#### pg-stream CTID Sharding Compatibility

pg-stream's CTID-based snapshot scanning is pure SQL (`SELECT * WHERE ctid
BETWEEN ...`) with no internal format dependencies.

| Source PG | Target PG | Compatible? | Notes |
|---|---|:---:|---|
| 13 | 16 | ✅ | SQL + COPY; no version coupling |
| 16 | 13 | ⚠️ | Reverse migration: fine if schema is compatible |
| Any | Any | ✅ | pg-stream is version-agnostic for the data plane |

The **schema** (DDL) must be compatible between source and target.  pg-stream
does not migrate schema — use `pg_dump --schema-only` or a migration tool.

### pg_upgrade — The Cross-Version Migration Tool

When a physical migration is needed across major versions:

```bash
# Typical pg_upgrade workflow
pg_upgrade \
  --old-datadir /var/lib/postgresql/15/main \
  --new-datadir /var/lib/postgresql/16/main \
  --old-bindir  /usr/lib/postgresql/15/bin \
  --new-bindir  /usr/lib/postgresql/16/bin \
  --check   # dry run first
```

`pg_upgrade` rewrites the catalog and (optionally) hard-links data files,
making it O(1) in data size for the link mode (`--link`).

> **pg-stream vs pg_upgrade**: pg-stream is not a replacement for
> `pg_upgrade`.  pg-stream targets **parallel data movement** and **CDC**,
> not schema or system-catalog migration.  For a full major-version upgrade,
> use `pg_upgrade` or logical replication.

---

## 5. Checkpointing Model

### Why Per-Shard Checkpoints?

A naive migration aborts entirely on failure.  pg-stream's checkpointing
guarantees **exactly-once delivery per block range**:

- Each shard saves progress to a JSON file after every batch.
- On restart, the worker reads the checkpoint and resumes from `last_block + 1`.
- Completed shards (`status: "complete"`) are skipped entirely.

### Checkpoint Format

```json
{
  "shard_id": 3,
  "schema": "public",
  "table": "film",
  "start_block": 300,
  "end_block": 399,
  "last_block": 342,
  "rows_migrated": 4821,
  "status": "in_progress",
  "merkle_root": "a1b2c3d4e5f6...",
  "last_updated": "2026-03-15T14:32:01Z"
}
```

### Checkpoint File Layout

```
checkpoints/
└── public/
    └── film/
        ├── 00000.json   ← shard 0
        ├── 00001.json   ← shard 1
        └── ...
```

### Atomic Write Protocol

```
1. Marshal JSON to bytes
2. Write to <path>.tmp   ← if crash here, old file is intact
3. rename(<path>.tmp, <path>)   ← atomic on Linux (same filesystem)
```

`rename(2)` is POSIX-atomic: the file is either the old version or the
new version — never a partial write.

### Failure Recovery Walkthrough

```
Normal:     [shard 3] block 300→342 → checkpoint saved → block 343→399 → complete
Crash:      [shard 3] block 300→342 → checkpoint saved → CRASH at block 375
Restart:    Load checkpoint: last_block=342, rows_migrated=4821
            Resume:  SELECT * WHERE ctid >= '(343,0)' AND ctid <= '(399,65535)'
            Note:    Blocks 300–342 are NOT re-processed (no duplicates)
```

### Deduplication Guarantee

The batch query uses `ctid >= start AND ctid <= end` within the exported
MVCC snapshot.  Because the snapshot is frozen at export time, and because
COPY on the target is the only writer, there can be no duplicates as long
as the target is not modified out-of-band.

---

## 6. Merkle Verification

### Purpose

After migrating a shard, pg-stream computes a Merkle root from the rows
it wrote.  This root is stored in the checkpoint.  A verifier can replay
the target rows through the same tree construction and confirm they match —
proving the data is intact without re-reading the source.

### Tree Construction

```
Rows:  R1  R2  R3  R4  R5  R6

Leaves (SHA-256 of each row's JSON):
  h1 = SHA256(JSON(R1))
  h2 = SHA256(JSON(R2))
  ...
  h6 = SHA256(JSON(R6))

If leaf count is odd, the last leaf is duplicated:
  Layer 0:  h1  h2  h3  h4  h5  h6
  Layer 1:  H12=SHA256(h1||h2)  H34=SHA256(h3||h4)  H56=SHA256(h5||h6)
  Layer 2:  H1234=SHA256(H12||H34)  H5656=SHA256(H56||H56)
  Root:     SHA256(H1234 || H5656)
```

### Shard-Level Root (BatchHasher)

Processing a shard in batches:

```
Batch 0 rows → Merkle root B0
Batch 1 rows → Merkle root B1
Batch 2 rows → Merkle root B2

Shard root = Merkle([B0, B1, B2])
```

The `BatchHasher` accumulates batch roots incrementally, so the full shard
root can be computed without holding all rows in memory.

### Verification Flow

```
1. On source:  compute Merkle root of rows (already done during migration)
2. On target:  query same rows in same order, compute root
3. Compare:    source_root == target_root  →  data integrity confirmed
```

> **Limitation**: The current implementation computes the Merkle root per
> shard during migration.  Full proof verification (target-side recomputation)
> is planned as a follow-up.  The groundwork (BatchHasher, checkpoint storage)
> is already in place.

---

## 7. Research Questions Answered

### Q: How does CTID behave on UPDATE?

The old tuple's ctid becomes invalid (dead) and a new ctid is assigned at
a new physical location.  pg-stream is immune because it scans under a
fixed MVCC snapshot — the snapshot sees the pre-UPDATE state of every row.

### Q: How does VACUUM affect CTID ranges?

Regular VACUUM marks dead tuples as reusable but does not compact live
tuples.  VACUUM FULL rewrites the entire heap and reassigns all CTIDs.
pg-stream should not run concurrently with VACUUM FULL on the source table.

### Q: How does logical replication handle schema changes?

`pgoutput` sends a `Relation` message whenever a table's schema changes
(new column, dropped column, type change).  The decoder must re-read and
update its relation cache.  pg-stream's decoder maintains a relation cache
keyed by OID.  DDL changes during streaming will refresh the cache
automatically.

### Q: What is the maximum CTID range for a petabyte table?

At 8 KB/page:
```
1 PB = 1,099,511,627,776 bytes
blocks = 1,099,511,627,776 / 8,192 = 134,217,728 blocks

max block_number (uint32) = 4,294,967,295

Therefore: a single relation can address up to ~32 TB.
Petabyte-scale requires PostgreSQL table partitioning.
Each partition has its own ctid space starting at (0,1).
```

### Q: How does proto_version negotiation work?

The client sends `proto_version 'N'` as a plugin option when starting
replication.  If the server does not support N, it returns an error.
pg-stream queries `server_version_num` and calls `wal.Negotiate()` to
cap the requested version at the server's maximum.

### Q: How do you handle TOAST tables?

TOAST (The Oversized-Attribute Storage Technique) stores large column
values in a separate `pg_toast_<oid>` relation.  In logical replication:
- pgoutput decompresses TOAST values automatically before sending them.
- For proto_version 1/2, an unchanged TOAST value is marked with `'u'`
  (unchanged) in the column data type byte.
- pg-stream's decoder emits `"<unchanged-toast>"` for these values.

For CTID-based snapshot scanning, `SELECT *` with pgx automatically
materialises TOAST values — no special handling is needed.

### Q: How do you handle partitioned tables?

PostgreSQL partitioned tables (`PARTITION BY`) have a parent relation and
child partitions.  For CTID scanning:
- The parent is typically empty (rows are routed to children).
- pg-stream's `ListUserTables` excludes partition children and includes
  only regular tables (`relkind = 'r'`, `NOT relispartition`).
- Each partition is treated as an independent table with its own shard plan.

For logical replication:
- A publication on the parent table (`FOR TABLE parent`) automatically
  includes changes from all partitions (PG 13+).
- proto_version 1 sends `Relation` messages for each partition as rows
  arrive, so the decoder must handle multiple relation OIDs for the same
  logical table.
