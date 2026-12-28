# Distributed KV Store — Storage Engine, Framed TCP Server & Raft Consensus Core

A dependency-free Rust storage engine, framed binary TCP server (`DKVP` v1), deterministic Raft consensus state machine (`src/raft.rs`), client, and CLI backed by an exclusive OS lockfile, a CRC32-checksummed binary Write-Ahead Log (`DKV2`), atomic CRC32 Raft hard-state persistence (`DKVR` v1), parent-directory `fsync`s, atomic snapshot compaction, and an in-memory `BTreeMap`.

> **Current Scope**: Phase 3 Month 2 delivers the complete deterministic Raft consensus state machine, on-disk CRC32 Raft persistence, discrete-event partition/crash/reordering simulator, and continuous 5-invariant safety oracle alongside the verified single-node storage engine and framed TCP server (`rustc 1.100.0`). Multi-node TCP Raft RPC transport and `InstallSnapshot` streaming are scheduled for Phase 3 Month 3. See [`ARCHITECTURE.md`](ARCHITECTURE.md) and [`ROADMAP.md`](ROADMAP.md).

## Run & Verify

```sh
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --verbose
cargo run -- demo
cargo run --release -- bench --ops 500 --report reports/storage_benchmark.json
cargo run --release -- net-bench --writes 400 --reads 4000 --clients 4 --report reports/network_benchmark.json
cargo run --release -- fault-audit --seed 20261209 --ops 400 --report reports/fault_injection_report.json
cargo run --release -- raft-sim --seed 20261227 --report reports/raft_consensus_audit.json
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

### Deterministic Raft Consensus & Formal Safety Invariant Audit ([`reports/raft_consensus_audit.json`](reports/raft_consensus_audit.json))
- **612/612 tick-level 5-invariant oracle checks (`0` violations)** across 5 deterministic 5-node cluster scenarios (Election Safety, Leader Append-Only, Log Matching, Leader Completeness, State Machine Safety):
  - `initial_election_and_replication`: elected leader in term `1`, committed `26` log entries (`15` live KV keys after puts/deletes), converged across all 5 nodes in `18` ticks.
  - `leader_crash_and_failover`: survived leader crash after 10 keys, elected new leader in term `2`, committed 10 more keys, restarted crashed leader and converged all `20` keys in `45` ticks.
  - `minority_majority_partition_and_heal`: isolated `[old_leader, follower]` minority prevented uncommitted write from committing while 3-node majority elected term-2 leader; upon heal, stale leader stepped down, rolled back uncommitted entry, and converged cleanly in `38` ticks.
  - `figure8_stale_term_commit_safety`: verified Raft Figure 8 rule (`append_noop_on_election=false`): new term-2 leader replicated term-1 entry to 4/5 nodes while holding `commit_index = 0` until a term-2 anchor entry replicated (`61` ticks).
  - `lossy_reordering_network_chaos`: `15%` packet drop, `5%` duplication, `1–4` tick reordering (`1,572` messages sent, `301` dropped) + mid-flight leader crash/restart; converged all `30` KV keys across 5 nodes with `0` safety violations (`450` ticks).
- **On-disk `FileRaftStorage` (`DKVR` v1)**: verified atomic temp-file + `sync_all` + rename + directory `fsync` round-trip and fail-closed `InvalidData` rejection on every single-bit flip.

## Known Limitations & Next Milestones

- Raft consensus currently runs over the deterministic discrete-event simulator (`ClusterSim`) + real on-disk `FileRaftStorage`; the live TCP `KvServer` remains single-node (no TLS/auth, loopback-only by default).
- Next (Phase 3 Month 3): Multi-node TCP Raft RPC transport, `InstallSnapshot` log compaction streaming, linearizability history verification, YCSB-style benchmarks, and architecture trade-off report.
