# Work Log (`distributed-kv-store`)

## November 27, 2026 — Initial Local Storage Import, CLI, Process-Crash Tests & CI Verification

- Imported initial single-writer Rust WAL + `BTreeMap` storage engine from `AGY_HANDOFF_2026-11-26.md` (`portfolio-bootstrap`).
- Formatted with `cargo fmt`, verified zero warnings under `cargo clippy --all-targets -- -D warnings`, and ran all 5 original unit tests plus expanded boundary assertions (`len`/`is_empty`, empty key delete, `MAX_FIELD + 1` rejection).
- Added runnable CLI (`src/main.rs`: `demo`, `put`, `get`, `delete`), child-process crash recovery integration tests (`tests/crash_recovery.rs`), `ARCHITECTURE.md` defining recovery invariants, `ROADMAP.md`, `AGENTS.md`, and `.github/workflows/ci.yml`.

## December 7, 2026 — Phase 2 Storage Engine: Exclusive Lockfile, Directory Fsync, CRC32 Binary WAL v2, Atomic Compaction & Benchmark

- Upgraded `Store` (`src/lib.rs`) to dependency-free `DKV2` binary length-prefixed WAL framing with IEEE 802.3 CRC32 per-record checksums (`0xEDB88320`, verified against `0xCBF43926`) while retaining backward-compatible replay of legacy v1 hex WALs.
- Added dedicated sidecar exclusive OS advisory file locking (`File::try_lock()` on `<wal>.lock`, returning `ErrorKind::WouldBlock` on contention) so atomic `rename`-based compaction never drops or splits locks across inodes, plus parent-directory `fsync` (`sync_all` on `#[cfg(unix)]`) on initial WAL creation and post-compaction atomic replacement.
- Implemented atomic snapshot compaction (`Store::compact` writing `<wal>.compact.tmp` -> `sync_all()` -> `fs::rename()` -> parent-dir `fsync`), added `compact` and `bench` CLI subcommands (`src/main.rs`), and expanded test coverage to `10` unit tests + `4` child-process integration tests (`tests/crash_recovery.rs`) covering torn-tail truncation, single-bit-flip CRC32 fail-closed rejection, cross-process lock contention, and post-compaction recovery.
- Verified `cargo fmt --all -- --check`, `cargo clippy --all-targets -- -D warnings` (`0` warnings), `cargo test --verbose` (`14/14` passed), `cargo run -- demo`, and saved reproducible release benchmark `reports/storage_benchmark.json` (`356.63` fsync-per-write ops/sec, `p50 = 2.98 ms`, `5.00x` compaction `75,508 B -> 15,108 B` in `7.480 ms`, `0.582 ms` cold replay).

## December 8, 2026 — Phase 2 Networking Completion: Framed Binary TCP Protocol (`DKVP` v1), Bounded Concurrency & TCP Benchmark

- Implemented dependency-free binary length-prefixed wire protocol (`DKVP` v1 in `src/protocol.rs`: 12-byte fixed header `[DKVP][ver=1][op/status][0x0000][body_len LE]` supporting `PING`, `GET`, `PUT`, `DELETE`, `COMPACT`, `STATS`) with strict pre-allocation `max_frame_bytes` bounds and fail-closed validation.
- Implemented bounded-concurrency `KvServer`, `ServerHandle`, and keep-alive `KvClient` (`src/server.rs`) using `RwLock<Store>` for concurrent reads and serialized durable WAL mutations, accept-loop `max_connections` admission control (`STATUS_ERR_OVERLOADED` with zero extra threads spawned), slowloris eviction via explicit `read_timeout`/`write_timeout`, RAII connection permits (`ConnectionGuard`), and deterministic graceful shutdown (`TcpStream::shutdown(Shutdown::Both)` + `Condvar` drain).
- Added `serve` and `net-bench` CLI commands (`src/main.rs`), extended `demo` to exercise live framed TCP round-trips + post-shutdown cold replay, and added `5` TCP integration tests (`tests/network_server.rs`) plus `4` wire-protocol unit tests (`23/23` tests total passing with zero `clippy -D warnings`).
- Saved reproducible release benchmark `reports/network_benchmark.json` (4 concurrent clients, `128`-byte values): `40,585.74` TCP `GET` ops/sec (`p50 = 77.38 µs`, `p95 = 169.12 µs`, `p99 = 416.21 µs`), `312.65` durable `fsync_per_write` TCP `PUT` ops/sec (`p50 = 12.77 ms`, `p95 = 18.06 ms`, `p99 = 22.65 ms`), and `400/400` entries verified intact on cold WAL replay.

## December 9, 2026 — Phase 3 Month 1 Completion: Bounded-Memory Streaming WAL Replay & Deterministic Fault-Injection Harness

- Replaced whole-file `read_to_end` replay in `Store::open` (`src/lib.rs`) with bounded-memory `BufReader` streaming replay (`replay_binary_v2_stream` and `replay_legacy_hex_v1_stream`) backed by an incremental `Crc32Hasher` and single reusable frame scratch buffer (`O(single_record)` memory rather than `O(wal_file_size)`), exposing `Store::replay_stats()`.
- Fixed a subtle magic-header corruption edge case: non-empty files matching neither `WAL_V2_MAGIC` nor a valid legacy v1 `P\t`/`D\t` prefix now fail closed immediately with `ErrorKind::InvalidData` without modifying the WAL (previously, a bit-flip in `WAL_V2_MAGIC` on a WAL without `\n` bytes fell through to legacy v1 and truncated the file).
- Built the deterministic crash/corruption fault-injection harness (`src/fault_injection.rs`, `tests/fault_injection.rs`, CLI `fault-audit`, CI smoke check, and saved report `reports/fault_injection_report.json`):
  - Exhaustive every-byte-offset bit-flip matrix (`198/198` offsets: `175` fail-closed `InvalidData` with byte-for-byte file preservation, `23` length-header upward flips past EOF verified as exact valid prefixes, `0` silent corruptions).
  - Exhaustive every-byte truncation matrix (`191/191` prefix-linearizable recoveries).
  - Interrupted compaction orphan `<wal>.compact.tmp` recovery verification.
  - Seeded randomized oracle (`400` ops, `2` compactions, `3` reopens) plus bounded-memory streaming replay proof (`622,208 B` / `300` records replayed in `7.522 ms` with `2,074 B` peak frame scratch buffer, `300x` smaller than WAL file).
- Verified `cargo fmt --all -- --check`, `cargo clippy --all-targets -- -D warnings` (`0` warnings), and `26/26` tests passing (`14` unit + `4` child-process crash recovery + `3` fault injection + `5` TCP server).

## December 27, 2026 — Phase 3 Month 2 Completion: Deterministic Raft Consensus Core, Durable CRC32 Raft State & Formal Safety Invariant Verifier

- Implemented dependency-free Raft consensus core (`src/raft.rs`, Ongaro & Ousterhout 2014 Figure 2):
  - Tick-driven `RaftNode` state machine with randomized deterministic election timeouts (`SplitMix64`), quorum `RequestVote` with log up-to-date restriction, conflict-only `AppendEntries` log truncation (preserving valid suffix entries across reordered RPCs), Section 5.3 `(conflict_term, conflict_index)` fast leader rollback, configurable election `KvCommand::Noop` barrier, and strict Figure 8 stale-term commit deferral (`commit_index` advances only for `current_term` quorum-replicated entries).
  - Atomic CRC32-checksummed on-disk hard-state persistence (`FileRaftStorage`, `DKVR` v1 magic header + temp-file `sync_all` + atomic `rename` + parent-dir `fsync`, persist-before-respond invariant, fail-closed `InvalidData` on any truncation or single-bit flip).
  - Deterministic discrete-event cluster simulator (`ClusterSim`) supporting symmetric/asymmetric network partitions, packet drops/duplication/reordering, node crashes/restarts from persisted storage, and a continuous 5-invariant `SafetyOracle` (Election Safety, Leader Append-Only, Log Matching, Leader Completeness, State Machine Safety) checked on every tick.
- Added 6 consensus integration tests (`tests/raft_consensus.rs`), CLI `raft-sim` command (`src/main.rs`), CI verification step (`.github/workflows/ci.yml`), and saved reproducible audit report `reports/raft_consensus_audit.json` (`612/612` tick-level 5-invariant checks, `0` violations across initial replication, leader crash/failover, minority/majority partition + heal, Figure 8 stale-term commit deferral, and `15%` drop / `5%` duplicate / `1–4` tick reordering chaos + disk CRC32 bit-flip verification).
- Verified `cargo fmt --all -- --check`, `cargo clippy --all-targets -- -D warnings` (`0` warnings), and `32/32` tests passing (`14` unit + `4` child-process crash recovery + `3` fault injection + `5` TCP server + `6` Raft consensus).

## December 29, 2026 — Phase 3 Month 3 Completion: `InstallSnapshot` Streaming, Multi-Node TCP Raft Transport (`DKRR` v1), Wing-Gong Linearizability Verifier & YCSB Cluster Benchmark

- Extended Raft consensus (`src/raft.rs`) with:
  - **Section 7 Log Compaction & Chunked `InstallSnapshot` Streaming**: `Snapshot`, `compact_snapshot()`, optional `snapshot_threshold_entries` auto-compaction, CRC32-guarded `DKVS` snapshot payload encoding, multi-chunk `InstallSnapshotReq`/`InstallSnapshotResp` streaming with fail-closed CRC32 verification and Section 7 Rule 6 suffix retention, and `DKVR` v2 atomic on-disk hard-state + snapshot persistence (backward-compatible with `DKVR` v1).
  - **Section 8 `ReadIndex` Linearizable Reads**: `heartbeat_seq` on `AppendEntriesReq`/`AppendEntriesResp` and `RaftNode::request_read_index()` confirming quorum leadership in `current_term` and `last_applied >= read_index` before serving linearizable reads without appending log entries.
  - **Snapshot-Aware `SafetyOracle` & Scenario 6**: extended `raft-sim` (`reports/raft_consensus_audit.json`) to `720/720` tick-level 5-invariant checks (`0` violations), adding `snapshot_compaction_and_install_snapshot_catchup` (`128`-byte chunks, `35` keys converged in `108` ticks).
- Implemented real multi-node TCP Raft transport & cluster runtime (`src/cluster.rs`):
  - Framed binary `DKRR` v1 wire codec (`encode_raft_rpc_frame`/`read_raft_rpc_frame`) covering all 6 Raft RPCs with pre-allocation `max_rpc_bytes` cap and trailing IEEE 802.3 CRC32 verification.
  - Threaded `ReplicatedKvNode` and `LocalTcpCluster` using pre-bound loopback TCP listeners, per-peer persistent outbound TCP sender threads with non-blocking bounded `SyncSender` channels, durable `FileRaftStorage`, `NotLeader` redirect retries, live node crash/restart from disk, and deterministic `Condvar` shutdown.
- Implemented exact per-key Wing-Gong concurrent linearizability verifier (`src/linearizability.rs`) with quiescent component splitting, exact reachable end-state set propagation, and memoized DFS over minimal real-time operations.
- Added 5 multi-node TCP integration tests (`tests/tcp_cluster.rs`), 5 unit tests (`linearizability` + `DKRR` codec), `cluster-bench` CLI subcommand (`src/main.rs`), CI smoke check (`.github/workflows/ci.yml`), and saved `reports/cluster_ycsb_benchmark.json`:
  - 3-node loopback TCP Raft cluster (`4` clients, `32` skewed keys, `128`-byte values, `DKVR` v2 atomic `fsync`): `YCSB-A` (50R/50W) `124.79 ops/sec` (`p50 = 31.15 ms`, `p99 = 70.23 ms`), `YCSB-B` (95R/5W) `745.00 ops/sec` (`p50 = 634.29 µs`, `p99 = 29.08 ms`), `YCSB-C` (100% `ReadIndex` `GET`) `10,669.59 ops/sec` (`p50 = 333.12 µs`, `p99 = 656.00 µs`).
  - Wing-Gong linearizability verified `true` across `392` concurrent ops / `32` keys (`max_concurrent_component = 4`); live TCP `InstallSnapshot` catch-up converged all `40` keys from `snapshot_index = 116` in `446.401 ms`.
- Documented quantitative single-node vs. 3-node Raft durability/latency/consistency trade-offs in `ARCHITECTURE.md` and `README.md`.
- Verified `cargo fmt --all -- --check`, `cargo clippy --all-targets -- -D warnings` (`0` warnings), `cargo test --verbose` (`42/42` passed), and `cargo run -- demo`.
