# distributed-kv
A Rust key-value store project focused on readable storage internals and
distributed-systems testing ideas.

- a durable storage engine with WAL, MemTable, and immutable SSTables
- a consistent hash ring for key-to-node placement
- a deterministic network simulator for drop, delay, partition, reorder, and crash tests

## What is implemented
### Storage engine

- `put`, `get`, and `delete`
- durable writes through a Write Ahead Log
- WAL replay on startup for crash recovery
- in-memory MemTable backed by a sorted `BTreeMap`
- flush from MemTable to immutable SSTable files
- newest-to-oldest reads across MemTable and SSTables

There is no compaction. Flushed SSTables remain on disk, which makes the read
path easier to understand at the cost of long-running storage efficiency.

### Cluster utilities

- `src/cluster/ring.rs` implements a virtual-node consistent hash ring.
- It can choose one owner node for a key or multiple distinct replica nodes.
- This module is library-only; there is no live cluster server in this version.

### Deterministic simulator

- `src/sim/network.rs` implements a seeded message network.
- Tests can inject packet drops, delay, reordering, partitions, and node crashes.
- The same seed reproduces the same fault sequence.

## How the storage path works

```text
PUT / DELETE
    |
    v
Append record to WAL
    |
    v
Insert record into MemTable
    |
    v
When MemTable is large enough, flush sorted records to one SSTable

GET
    |
    +-- check MemTable
    |
    +-- check SSTables newest to oldest
    |
    +-- return NotFound if the newest record is a tombstone or absent
```

## Setup

```bash
cargo build
```

## Tests

```bash
cargo test
```

Current tests cover:
- MemTable insert, overwrite, and tombstone behavior
- WAL append, replay, and truncate
- SSTable point lookup
- consistent-hash routing and replica selection
- deterministic network fault behavior
- basic simulator-backed distributed checks
