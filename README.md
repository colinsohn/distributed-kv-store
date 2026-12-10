# Distributed KV Store — Phase 2 single-node storage engine & framed TCP server

A dependency-free Rust storage engine, framed binary TCP server (`DKVP` v1), client, and CLI backed by an exclusive OS lockfile, a CRC32-checksummed binary Write-Ahead Log (`DKV2`), parent-directory `fsync`s, atomic snapshot compaction, and an in-memory `BTreeMap`.

> **Current Scope**: Despite the long-term repository name, this repository is **not yet distributed**. Phase 2 delivers a verified single-node durable storage engine and bounded-concurrency framed TCP server (`rustc 1.100.0`). See [`ARCHITECTURE.md`](ARCHITECTURE.md) for invariants and [`ROADMAP.md`](ROADMAP.md) for Phase 3 Raft consensus and replication milestones.

## Run & Verify

```sh
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --verbose
cargo run -- demo
cargo run --release -- bench --ops 500 --report reports/storage_benchmark.json
cargo run --release -- net-bench --writes 400 --reads 4000 --clients 4 --report reports/network_benchmark.json
cargo run --release -- fault-audit --seed 20261209 --ops 400 --report reports/fault_injection_report.json
```

Interactive CLI and server commands:

```sh
cargo run -- put /tmp/example.wal course:cs118 networks
cargo run -- get /tmp/example.wal course:cs118
cargo run -- delete /tmp/example.wal course:cs118
cargo run -- compact /tmp/example.wal
cargo run -- serve /tmp/example.wal --bind 127.0.0.1:7878 --max-conns 64
```

## Durability, Protocol & Concurrency Guarantees

- **Dedicated exclusive lockfile**: `Store::open` acquires a non-blocking exclusive OS lock (`File::try_lock()`) on `<wal>.lock`, rejecting concurrent writers with `ErrorKind::WouldBlock` and retaining mutual exclusion across `rename`-based compaction.
- **CRC32 binary framing (`DKV2`)**: Records are encoded as `[op: u8][key_len: u32 LE][val_len: u32 LE][key][val][crc32: u32 LE]` (IEEE 802.3 CRC32) with `MAX_FIELD = 1 MiB`. Legacy v1 hex WALs remain readable and upgrade transparently on `Store::compact()`.
- **Sync-before-apply & directory `fsync`**: Every `put` and `delete` writes and calls `File::sync_data()` before mutating the in-memory `BTreeMap`. Initial WAL creation and atomic compaction renames call `sync_all()` on the parent directory (`#[cfg(unix)]`).
- **Torn-tail truncation vs. fail-closed corruption detection**: `Store::open` streams WAL frames through a 64 KiB `BufReader` with a single reusable frame scratch buffer (`O(single_record)` memory) and incremental `Crc32Hasher`. Non-empty files failing magic-header validation fail closed without modifying disk; incomplete final frames truncate cleanly to the last valid offset; any complete frame failing CRC32 or structural validation aborts with `ErrorKind::InvalidData` without modifying the WAL.
- **Atomic snapshot compaction**: `Store::compact()` writes live entries to `<wal>.compact.tmp`, calls `sync_all()`, atomically replaces `<wal>` via `fs::rename()`, and syncs the parent directory.
- **Framed binary TCP server (`DKVP` v1)**: 12-byte header `[DKVP][ver=1][op/status][0x0000][body_len LE]`, pre-allocation `max_frame_bytes` bounds (`STATUS_ERR_TOO_LARGE`), bounded `max_connections` admission control (`STATUS_ERR_OVERLOADED`), slowloris `read_timeout` eviction, `RwLock<Store>` concurrent reads + serialized durable writes, and deterministic graceful shutdown.

## Reproducible Benchmarks

Measured on Apple Silicon (`darwin/arm64`, `rustc 1.100.0 --release`, `128`-byte values; single-node durable storage/loopback TCP only, not multi-node replicated capacity):

### Local Storage Benchmark ([`reports/storage_benchmark.json`](reports/storage_benchmark.json))
- **Durable `PUT` throughput (`500` ops, `fsync_per_write`)**: `356.63 ops/sec` (`p50 = 2.98 ms`, `p95 = 4.08 ms`, `p99 = 8.71 ms`)
- **Atomic snapshot compaction**: `75,508 B -> 15,108 B` (`5.00x` space reduction for `100` live entries in `7.480 ms`)
- **Cold-start CRC32 replay**: `100` entries recovered in `0.582 ms`

### Loopback TCP Server Benchmark ([`reports/network_benchmark.json`](reports/network_benchmark.json))
- **Concurrent durable TCP `PUT` (`400` ops, `4` clients, `fsync_per_write`)**: `312.65 ops/sec` (`p50 = 12.77 ms`, `p95 = 18.06 ms`, `p99 = 22.65 ms`)
- **Concurrent TCP `GET` (`4,000` ops, `4` clients, `RwLock` read path)**: `40,585.74 ops/sec` (`p50 = 77.38 µs`, `p95 = 169.12 µs`, `p99 = 416.21 µs`)
- **Post-shutdown cold replay verification**: `400/400` entries recovered intact (`60,808 B` WAL, `0` rejected connections)

### Deterministic Fault-Injection & Streaming Replay Audit ([`reports/fault_injection_report.json`](reports/fault_injection_report.json))
- **Exhaustive every-byte bit-flip matrix (`198/198` offsets)**: `175` fail-closed `InvalidData` with byte-for-byte file preservation, `23` length-header upward flips past EOF categorized as valid torn-tail prefixes, **`0` silent corruptions**.
- **Exhaustive every-byte truncation matrix (`191/191` lengths)**: `191/191` exact prefix-linearizable recoveries.
- **Interrupted compaction recovery**: orphan corrupted `<wal>.compact.tmp` ignored cleanly on reopen and re-compacted without data loss.
- **Bounded-memory streaming replay & randomized oracle (`400` ops, `2` compactions, `3` reopens)**: replayed `622,208 B` (`300` records) in `7.522 ms` using only `2,074 B` peak frame scratch buffer (`300x` smaller than WAL file) with 100% `BTreeMap` oracle parity.

## Known Limitations & Next Milestones

- Single-node only (no TLS/auth, no multi-node replication or Raft consensus yet; loopback-only by default).
- Next (Phase 3 Month 2): Raft leader election and log replication state machine, formal consensus safety invariants, snapshot streaming, and deterministic network partition simulator.
