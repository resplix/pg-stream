# pg-stream

> Exploring massively parallel PostgreSQL snapshot extraction, streaming, and restore using MVCC primitives.

## Overview

`pg-stream` is an experimental systems engineering project investigating whether PostgreSQL's internal storage primitives can be leveraged to build a highly parallel backup, restore, and streaming engine.

Traditional PostgreSQL backup approaches are constrained by logical table-level processing and limited parallelization opportunities. While PostgreSQL provides excellent consistency guarantees through MVCC, there is no native byte-offset abstraction equivalent to filesystem-based partitioning.

This project explores whether physical tuple identifiers (CTIDs), MVCC snapshots, WAL streams, and distributed worker coordination can be combined to enable:

* Parallel snapshot extraction
* Deterministic data partitioning
* Incremental change streaming
* Fault-tolerant restore pipelines
* Distributed execution models
* High-throughput data movement across PostgreSQL clusters

---

## Motivation

Large PostgreSQL deployments often encounter challenges when:

* Backing up multi-terabyte tables
* Restoring large datasets
* Migrating data between clusters
* Building high-throughput CDC pipelines
* Replaying data across distributed environments

Current tooling is robust and battle-tested, but there is still room to explore whether lower-level storage primitives can unlock new parallelization strategies.

The central question of this project is:

> Can PostgreSQL's storage internals be used as a foundation for a snapshot-consistent, massively parallel data movement engine without modifying PostgreSQL itself?

---

## Research Areas

### MVCC Snapshot Consistency

Investigating how multiple workers can operate concurrently while observing the same consistent database snapshot.

Topics:

* Snapshot isolation
* Transaction visibility
* xmin / xmax semantics
* Consistent reads across workers

### CTID-Based Partitioning

Exploring whether CTIDs can act as a physical partitioning primitive.

Topics:

* Heap page traversal
* Tuple locality
* CTID ranges
* Worker partition boundaries

### WAL Integration

Investigating how snapshot extraction can be combined with WAL replay to create continuous streaming pipelines.

Topics:

* Logical decoding
* WAL boundaries
* Incremental synchronization
* Change capture

### Parallel Restore

Researching methods for rebuilding datasets in parallel while preserving consistency guarantees.

Topics:

* Worker scheduling
* Dependency ordering
* Failure recovery
* Validation strategies

### Distributed Coordination

Long-term exploration of distributed execution models.

Topics:

* Worker leasing
* Checkpointing
* Fault tolerance
* Consensus mechanisms

---

## Architecture (Conceptual)

```text
                 PostgreSQL Cluster
                         │
                         ▼
                MVCC Snapshot (T0)
                         │
        ┌────────────────┼────────────────┐
        │                │                │
        ▼                ▼                ▼
    Worker 1         Worker 2         Worker N
  CTID Range A    CTID Range B    CTID Range N
        │                │                │
        └────────────────┼────────────────┘
                         │
                         ▼
                 Stream Aggregator
                         │
                         ▼
                  Storage / Network
                         │
                         ▼
                  Restore Pipeline
```

---

## Initial Research Questions

1. Can CTIDs act as stable partitioning boundaries?

2. How do HOT updates affect CTID-based extraction?

3. Can heap pages be scanned independently while preserving snapshot consistency?

4. What are the visibility guarantees required across workers?

5. How can WAL records be merged with snapshot partitions?

6. What restore ordering constraints exist?

7. What is the theoretical speedup compared to pg_dump?

8. What are the failure modes during extraction and restore?

9. Can the architecture operate across multiple nodes?

10. Which portions benefit most from Rust versus Go?

---

## Technology Exploration

Potential areas of investigation:

### PostgreSQL

* MVCC
* CTIDs
* Heap storage
* WAL
* Logical decoding
* Replication internals

### Go

* Worker orchestration
* Network services
* Distributed coordination
* Control plane development

### Rust

* High-performance data processing
* Streaming engines
* Storage primitives
* Memory-safe systems programming

---

## Current Status

Research Phase

No production implementation exists.

This repository currently serves as:

* A research notebook
* An architecture workspace
* A benchmark collection
* A prototype playground

---

## Long-Term Vision

Build a deep understanding of PostgreSQL internals and evaluate whether storage-level primitives can enable a new class of parallel data movement systems.

Even if the final architecture proves impractical, the goal is to document the experiments, trade-offs, and lessons learned along the way.

---

## License

MIT
