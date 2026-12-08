# Distributed KV Store — Phase 2 single-node storage engine

A dependency-free Rust library and CLI implementing a single-writer persistent key-value storage engine backed by an exclusive OS lockfile, a CRC32-checksummed binary Write-Ahead Log (`DKV2`), parent-directory `fsync`s, atomic snapshot compaction, and an in-memory `BTreeMap`.

> **Current Scope**: Despite the long-term repository name, this repository is **not yet distributed**. It provides local single-writer persistence, cross-process lock exclusion, CRC32 corruption detection, torn-tail recovery, and atomic snapshot compaction, verified under `rustc 1.100.0`. See [`ARCHITECTURE.md`](ARCHITECTURE.md) for invariants and [`ROADMAP.md`](ROADMAP.md) for the progression toward framed TCP networking and Raft consensus.

## Run & Verify

```sh
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --verbose
cargo run -- demo
cargo run --release -- bench --ops 500 --report reports/storage_benchmark.json
```

Interactive CLI commands against a local WAL file:

```sh
cargo run -- put /tmp/example.wal course:cs118 networks
cargo run -- get /tmp/example.wal course:cs118
cargo run -- delete /tmp/example.wal course:cs118
cargo run -- compact /tmp/example.wal
```

## Durability & Recovery Guarantees

- **Dedicated exclusive lockfile**: `Store::open` acquires a non-blocking exclusive OS lock (`File::try_lock()`) on `<wal>.lock`, rejecting concurrent writers with `ErrorKind::WouldBlock` and retaining mutual exclusion across `rename`-based compaction.
- **CRC32 binary framing (`DKV2`)**: Records are encoded as `[op: u8][key_len: u32 LE][val_len: u32 LE][key][val][crc32: u32 LE]` (IEEE 802.3 CRC32) with `MAX_FIELD = 1 MiB`. Legacy v1 hex WALs remain readable and upgrade transparently on `Store::compact()`.
- **Sync-before-apply & directory `fsync`**: Every `put` and `delete` writes and calls `File::sync_data()` before mutating the in-memory `BTreeMap`. Initial WAL creation and atomic compaction renames call `sync_all()` on the parent directory (`#[cfg(unix)]`).
- **Torn-tail truncation vs. fail-closed corruption detection**: Incomplete final frames are truncated to the last valid frame offset; any complete frame failing CRC32 or structural validation aborts with `ErrorKind::InvalidData` without modifying the WAL.
- **Atomic snapshot compaction**: `Store::compact()` writes live entries to `<wal>.compact.tmp`, calls `sync_all()`, atomically replaces `<wal>` via `fs::rename()`, and syncs the parent directory.

## Reproducible Local Storage Benchmark ([`reports/storage_benchmark.json`](reports/storage_benchmark.json))

Measured on Apple Silicon (`darwin/arm64`, `rustc 1.100.0 --release`, `500` durable `fsync_per_write` puts across `100` unique keys with `128`-byte values; local single-writer storage only, not network or replicated capacity):

- **Durable put throughput**: `356.63 ops/sec` (`p50 = 2.98 ms`, `p95 = 4.08 ms`, `p99 = 8.71 ms`)
- **Atomic snapshot compaction**: `75,508 B -> 15,108 B` (`5.00x` space reduction for `100` live entries in `7.480 ms`)
- **Cold-start CRC32 replay**: `100` entries recovered in `0.582 ms`

## Known Limitations & Next Milestones

- No TCP network protocol, multi-node replication, or consensus yet.
- Next: framed TCP protocol with request bounds and concurrency, followed by Raft leader election, log replication, and deterministic fault-injection testing.
