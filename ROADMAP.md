# Roadmap (`distributed-kv-store`)

## Phase 1 — Initial Local Storage & Recovery Verification (Completed Nov 27, 2026)
- [x] Dependency-free Rust `Store` (`BTreeMap` + append-and-sync hex WAL, `put`/`get`/`delete`, binary keys/values, writer poisoning on I/O error).
- [x] Crash-recovery invariants: torn final line truncation vs. fail-closed malformed complete record rejection (`ARCHITECTURE.md`).
- [x] Unit test suite (`src/lib.rs`) and child-process crash recovery integration tests (`tests/crash_recovery.rs`).
- [x] Runnable CLI (`src/main.rs`: `demo`, `put`, `get`, `delete`) and GitHub Actions CI (`.github/workflows/ci.yml`: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test`, `cargo run -- demo`).

## Phase 2 — Single-Node Storage Engine Release (Target Dec 20, 2026)
- [ ] Exclusive OS file locking (`flock`) and directory `fsync` durability guarantees.
- [ ] CRC32 record checksums and binary length-prefixed WAL framing.
- [ ] Atomic snapshot compaction and bounded startup memory replay.
- [ ] Framed TCP protocol with Tokio concurrency, request bounds, and reproducible throughput/latency benchmark report.

## Phase 3 — Long-Term Sustained Flagship Development (Dec 2026 – Mar 2027)
- [ ] **Month 1 (Dec–Jan)**: Networking, binary framing, CRC32 persistence, compaction snapshots, and deterministic crash/corruption fault-injection harness.
- [ ] **Month 2 (Jan–Feb)**: Replication protocol design, Raft leader election and log replication state machine, and formal consensus safety invariants.
- [ ] **Month 3 (Feb–Mar)**: Snapshot streaming, deterministic network partition simulator, linearizability verification, YCSB-style benchmarks, and architecture trade-off report.
