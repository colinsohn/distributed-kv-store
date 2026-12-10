# Roadmap (`distributed-kv-store`)

## Phase 1 — Initial Local Storage & Recovery Verification (Completed Nov 27, 2026)
- [x] Dependency-free Rust `Store` (`BTreeMap` + append-and-sync hex WAL, `put`/`get`/`delete`, binary keys/values, writer poisoning on I/O error).
- [x] Crash-recovery invariants: torn final line truncation vs. fail-closed malformed complete record rejection (`ARCHITECTURE.md`).
- [x] Unit test suite (`src/lib.rs`) and child-process crash recovery integration tests (`tests/crash_recovery.rs`).
- [x] Runnable CLI (`src/main.rs`: `demo`, `put`, `get`, `delete`) and GitHub Actions CI (`.github/workflows/ci.yml`).

## Phase 2 — Single-Node Storage Engine & Network Server Release (Completed Dec 8, 2026)
- [x] **Dec 7**: Exclusive OS file locking (`File::try_lock()` on dedicated `<wal>.lock` sidecar) and parent-directory `fsync` durability guarantees (`sync_all` on creation and post-compaction rename).
- [x] **Dec 7**: IEEE 802.3 CRC32 record checksums and binary length-prefixed `DKV2` WAL framing with backward-compatible legacy v1 hex replay and fail-closed bit-flip rejection.
- [x] **Dec 7**: Atomic snapshot compaction (`Store::compact`, `cli compact`) and reproducible local storage benchmark (`cli bench`, `reports/storage_benchmark.json`: `5.00x` space reduction, `356.63` fsync-per-write ops/sec, `0.582 ms` cold replay).
- [x] **Dec 8**: Dependency-free framed binary TCP protocol (`DKVP` v1, `src/protocol.rs`), bounded-concurrency `KvServer`/`KvClient` (`src/server.rs`, `max_connections`, `max_frame_bytes`, slowloris read-timeout eviction, `RwLock<Store>`, deterministic graceful shutdown), `serve` & `net-bench` CLI commands, and reproducible TCP benchmark (`reports/network_benchmark.json`: `40,585.74` TCP GET ops/sec `p50 = 77.38 µs`, `312.65` durable TCP PUT ops/sec across 4 clients).

## Phase 3 — Long-Term Sustained Flagship Development (Dec 2026 – Mar 2027)
- [x] **Month 1 (Dec 9)**: Bounded-memory streaming WAL replay (`BufReader` + incremental `Crc32Hasher` + single-frame scratch buffer keeping replay memory `O(single_record)` instead of `O(wal_file_size)`, plus fail-closed magic-header guard) and deterministic crash/corruption fault-injection harness (`src/fault_injection.rs`, `tests/fault_injection.rs`, CLI `fault-audit`, `reports/fault_injection_report.json`).
- [ ] **Month 2 (Jan–Feb)**: Replication protocol design, Raft leader election and log replication state machine, and formal consensus safety invariants.
- [ ] **Month 3 (Feb–Mar)**: Snapshot streaming, deterministic network partition simulator, linearizability verification, YCSB-style benchmarks, and architecture trade-off report.
