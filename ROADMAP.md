# Roadmap (`distributed-kv-store`)

## Phase 1 — Initial Local Storage & Recovery Verification (Completed Nov 27, 2026)
- [x] Dependency-free Rust `Store` (`BTreeMap` + append-and-sync hex WAL, `put`/`get`/`delete`, binary keys/values, writer poisoning on I/O error).
- [x] Crash-recovery invariants: torn final line truncation vs. fail-closed malformed complete record rejection (`ARCHITECTURE.md`).
- [x] Unit test suite (`src/lib.rs`) and child-process crash recovery integration tests (`tests/crash_recovery.rs`).
- [x] Runnable CLI (`src/main.rs`: `demo`, `put`, `get`, `delete`) and GitHub Actions CI (`.github/workflows/ci.yml`).

## Phase 2 — Single-Node Storage Engine Release (Target Dec 20, 2026)
- [x] **Dec 7**: Exclusive OS file locking (`File::try_lock()` on dedicated `<wal>.lock` sidecar) and parent-directory `fsync` durability guarantees (`sync_all` on creation and post-compaction rename).
- [x] **Dec 7**: IEEE 802.3 CRC32 record checksums and binary length-prefixed `DKV2` WAL framing with backward-compatible legacy v1 hex replay and fail-closed bit-flip rejection.
- [x] **Dec 7**: Atomic snapshot compaction (`Store::compact`, `cli compact`) and reproducible local storage benchmark (`cli bench`, `reports/storage_benchmark.json`: `5.00x` space reduction, `356.63` fsync-per-write ops/sec, `0.582 ms` cold replay).
- [ ] Framed TCP protocol with Tokio/bounded concurrency, request limits, and reproducible network throughput/latency benchmark report.

## Phase 3 — Long-Term Sustained Flagship Development (Dec 2026 – Mar 2027)
- [ ] **Month 1 (Dec–Jan)**: Networking, binary framing, deterministic crash/corruption fault-injection harness, and bounded-memory streaming replay.
- [ ] **Month 2 (Jan–Feb)**: Replication protocol design, Raft leader election and log replication state machine, and formal consensus safety invariants.
- [ ] **Month 3 (Feb–Mar)**: Snapshot streaming, deterministic network partition simulator, linearizability verification, YCSB-style benchmarks, and architecture trade-off report.
