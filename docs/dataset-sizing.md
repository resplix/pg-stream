# Dataset sizes and PostgreSQL physical sizing

This note records the fixture scale used by the local PostgreSQL test stack and
connects logical row counts to PostgreSQL's physical storage units. The measured
sizes below came from the `pg-source` PostgreSQL 16 container on 2026-11-29,
after the Rust `make test-all` run. They describe that populated test database,
not an independent pristine copy of each upstream dataset.

## Measured fixture footprint

The database uses an 8 KiB (`8192` byte) PostgreSQL block size. These are sums
of `pg_total_relation_size` over public tables grouped by fixture. This includes
table storage, TOAST storage and indexes; it excludes unrelated database
catalogs and WAL files.

| Fixture group | Tables | Main heap bytes | Table bytes including TOAST | Index bytes | Total relation bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| dvdrental tables present (`customer` was replaced by TPC-H) | 14 | 3.39 MiB | 3.74 MiB | 2.87 MiB | **6.62 MiB** |
| pgbench scale 10 | 4 | 131.30 MiB | 131.45 MiB | 21.48 MiB | **152.93 MiB** |
| IMDb fixtures | 2 | 1.442 GiB | 1.442 GiB | 384.44 MiB | **1.818 GiB** |
| TPC-H scale 1 (includes the shared-name `customer` table) | 8 | 1.253 GiB | 1.254 GiB | 185.85 MiB | **1.435 GiB** |
| **All public fixture relations** | **28** | **about 2.827 GiB** | **about 2.829 GiB** | **about 0.581 GiB** | **about 3.409 GiB** |

The whole `dvdrental` database measured **3,669,113,879 bytes (about 3.417
GiB)**. The difference between this and summed user-table relation sizes is
database metadata and other database-local objects. This database-size figure
does not include `pg_wal`, other databases, or filesystem-level overhead.

The completed test run reported **22,512,933 rows migrated across 316 shards,
with zero shard failures**. Its verifier output showed matching row counts and
checksums. Relation-size measurements are from PostgreSQL catalogs at the time
of querying; `pg_class.reltuples` is an estimate, not an exact count. Exact
counts should come from the test verifier or `COUNT(*)`.

### Fixture caveats

- The test harness loads all fixtures into the same `dvdrental` database and
  `public` schema. TPC-H and dvdrental both use a relation named `customer`;
  the TPC-H setup replaces the dvdrental table. Therefore this measured state
  does not contain an independent copy of all 15 dvdrental relations.
- The measured IMDb `title_basics` heap is about 1.44 GiB and its indexes about
  384 MiB. The `name_basics` table exists but had no stored rows in the measured
  run. Do not interpret this as a full IMDb name dataset size.
- Table-size statistics are useful workload baselines, not portable constants.
  Dataset revisions, PostgreSQL major versions, column values, vacuum state,
  fillfactor and index definitions all affect the physical result.

## From rows to heap pages

For the standard 8 KiB block size, a heap relation is a sequence of 8192-byte
pages. A tuple is not just its visible column payload: a heap page has a page
header (24 bytes on standard builds), each tuple has a header (23 bytes before
alignment and optional null bitmap), and each tuple slot consumes a 4-byte item
pointer. Values have type-specific widths, alignment, and variable-length
headers. Large values can be compressed or moved into a TOAST relation.

Let:

- `N` be the live row count,
- `W` be average in-row column payload bytes per row,
- `H` be the aligned tuple header plus null-bitmap overhead,
- `L = 4` bytes be the heap line-pointer cost per tuple,
- `P = 8192` bytes be the page size, and
- `u` be the average fraction of each page occupied by tuple data and pointers.

A first-order estimate is:

```text
estimated tuple footprint per row ≈ W + H + L
estimated heap pages              ≈ ceil(N × (W + H + L) / (P × u))
estimated main-heap bytes         ≈ estimated heap pages × P
```

This is a planning estimate only. `u` changes with inserts, updates, dead
tuples, fillfactor, page splits and vacuum. `W` also changes with nulls,
varlena values, alignment, compression and TOAST. Indexes and TOAST relations
must be added separately to estimate total relation storage. Multiplying row
count by a single average row width will usually understate actual disk use if
it omits tuple/page overhead, indexes, TOAST, or free space.

For a relation already loaded, prefer direct measurements:

```sql
SELECT
    c.relname,
    c.reltuples::bigint AS estimated_rows,
    c.relpages AS estimated_heap_pages,
    pg_relation_size(c.oid) AS main_fork_bytes,
    pg_table_size(c.oid) AS table_including_toast_bytes,
    pg_indexes_size(c.oid) AS index_bytes,
    pg_total_relation_size(c.oid) AS total_relation_bytes
FROM pg_class AS c
JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = 'public'
  AND c.relkind IN ('r', 'p')
ORDER BY pg_total_relation_size(c.oid) DESC;

SELECT pg_database_size(current_database());
SHOW block_size;
```

`pg_relation_size` with no fork argument reports the main fork (the heap for a
table); `pg_table_size` includes its auxiliary and TOAST storage but excludes
indexes; `pg_total_relation_size` adds indexes. `relpages` and `reltuples` are
planner statistics and can be stale until `ANALYZE`; the size functions report
allocated relation storage directly.

## CTID and range planning

A tuple's `ctid` is `(block_number, item_offset)`. The block number identifies
the 8 KiB heap page within one relation; the item offset identifies a line
pointer on that page. It is **not** a byte offset, primary key, global row
number, or stable cursor. Many rows can share one block, and variable-width
rows mean equal block ranges do not imply equal row counts or equal bytes.

For a heap with `B` main-fork pages and `S` approximately equal physical
shards, a simple page-boundary plan partitions `[0, B)` into ranges of roughly
`ceil(B / S)` blocks. CTID predicates then bound tuples by block and offset.
This gives locality and a useful unit of parallel work, but not an exact
throughput balance: sparse pages, wide/TOASTed rows, visibility checks and
index access can make ranges cost different amounts. Adaptive planners should
use measured bytes, elapsed time and rows per completed range to refine future
work sizes.

All ranges must be read under the same exported MVCC snapshot for a consistent
base copy. A relation rewrite can replace its physical layout, and CTIDs are
local to that relation incarnation. Persisted work therefore needs source and
relation identity, a schema fingerprint, and a valid snapshot/restart protocol
alongside block bounds. A CTID range alone is not a safe distributed checkpoint.

## Why the test run is large

The local fixture mix combines approximately 3.4 GiB of user-table physical
relations and 22.5 million migrated rows. The largest contributors are
`title_basics` (~1.82 GiB including indexes) and TPC-H scale 1 (~1.44 GiB total
relations); `lineitem` alone accounts for about 0.99 GiB. This explains why a
20-shard migration can take many minutes even though the test uses a local
Docker network. The test is measuring physical scanning and copy behavior, not
just parsing a small SQL fixture.

The data fixtures are intentionally mixed for stress coverage. For clean,
per-dataset benchmarks, load each fixture into its own database or schema so
same-named tables such as `customer` cannot overwrite one another.
