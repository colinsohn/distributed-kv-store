# Architecture & Recovery Invariants (`distributed-kv-store`)

## 1. Current Scope (Phase 3 Complete — Storage Engine, Framed TCP Server, Multi-Node TCP Raft Cluster & Linearizability Verifier)

This repository implements a **dependency-free Rust (`std` only) durable key-value storage engine, bounded-concurrency framed TCP server (`DKVP` v1), deterministic Raft consensus state machine with `InstallSnapshot` & Section 8 `ReadIndex`, real multi-node TCP Raft RPC cluster transport (`DKRR` v1), and exact Wing-Gong concurrent linearizability verifier**:
- Exclusive non-blocking OS advisory file locking (`File::try_lock()` on a dedicated `<wal>.lock` sidecar),
- CRC32-checksummed binary length-prefixed Write-Ahead Log (`DKV2` format) with backward-compatible legacy hex v1 replay and bounded-memory streaming replay,
- Parent-directory `fsync` durability (`sync_all` on parent directory on initial WAL creation and post-compaction atomic rename),
- Atomic snapshot compaction (`Store::compact`) and an in-memory `BTreeMap<Vec<u8>, Vec<u8>>` index,
- Framed binary TCP protocol (`DKVP` v1, `src/protocol.rs`) and bounded-concurrency `KvServer` / `KvClient` (`src/server.rs`) with `RwLock<Store>` concurrent reads, strict `max_connections` admission control, pre-allocation frame size caps, per-connection read/write timeouts, and deterministic graceful shutdown,
- Deterministic Raft consensus state machine (`src/raft.rs`, Ongaro & Ousterhout 2014 Figure 2, Section 7 & Section 8) with atomic CRC32-checksummed hard-state + snapshot persistence (`FileRaftStorage`, `DKVR` v2 with backward-compatible v1 decoding), chunked `InstallSnapshot` log compaction streaming, Section 5.3 fast conflict rollback, Figure 8 stale-term commit protection, Section 8 linearizable `ReadIndex` quorum heartbeat barriers, discrete-event partition/crash/reordering cluster simulator (`ClusterSim`), and continuous 5-invariant `SafetyOracle`,
- Real multi-node TCP Raft RPC transport (`DKRR` v1, `src/cluster.rs`) running threaded `ReplicatedKvNode` instances over real OS loopback TCP sockets (`LocalTcpCluster`) with persistent per-peer non-blocking outbound channels, durable on-disk `FileRaftStorage`, automatic `NotLeader` redirect retries, live crash/restart failover, and YCSB-style replicated benchmarking,
- Exact per-key Wing-Gong / Porcupine-style concurrent linearizability verifier (`src/linearizability.rs`) with quiescent component splitting and multi-end-state propagation.

> **Truthful Status**: Both deterministic simulation (`ClusterSim`, `720/720` tick checks, `0` violations) and real loopback multi-node TCP clusters (`LocalTcpCluster`, `tests/tcp_cluster.rs`, `cluster-bench`) are verified end-to-end with `FileRaftStorage` durability, live failover, multi-chunk `InstallSnapshot`, and Wing-Gong linearizability verification. Benchmarks measure loopback TCP latency on a single Apple Silicon machine (`128`-byte values, full `DKVR` v2 atomic `fsync`) and are not WAN or multi-host production capacity claims.

## 2. Binary WAL v2 Format & Storage Invariants

1. **Dedicated Lockfile & Mutual Exclusion**:
   - `Store::open(path)` opens `<path>.lock` and acquires an exclusive non-blocking OS advisory lock (`File::try_lock()`). Concurrent opens from another handle or OS process fail immediately with `ErrorKind::WouldBlock`.
   - Locking a sidecar file instead of the WAL data inode itself prevents lock loss or split-inode races during atomic `rename`-based compaction.
2. **Binary Length-Prefixed Framing with IEEE 802.3 CRC32 (`DKV2`)**:
   - New WAL files begin with the 8-byte magic header `DKV2\x00\x00\x00\x01`, followed by `sync_all()` and parent directory `fsync`.
   - Each mutation record is framed as:
     ```text
     [op: u8 (1=Put, 2=Delete)][key_len: u32 LE][val_len: u32 LE][key bytes][val bytes][crc32: u32 LE]
     ```
   - `crc32` is the standard IEEE 802.3 CRC32 (`0xEDB88320`, verified against `"123456789" -> 0xCBF43926`) over `op || key_len || val_len || key || val`.
   - Keys must be `1..=1_048_576` bytes (`MAX_FIELD = 1 MiB`); values must be `0..=1_048_576` bytes (`0` for `OP_DELETE`).
   - Existing legacy v1 hex text WALs (`P\t<hex>\t<hex>\n` / `D\t<hex>\n`) remain readable and upgrade transparently to `DKV2` on `Store::compact()`.
3. **Write Ordering & Writer Poisoning**:
   - `Store::put` and `Store::delete` write the encoded frame to the WAL and call `File::sync_data()` **before** updating the in-memory `BTreeMap`.
   - Deleting an absent key is a no-op and appends no WAL record.
   - Any `write_all` or `sync_data` error immediately sets `poisoned = true`, rejecting subsequent writes or compactions until reopened via `Store::open`.
4. **Bounded-Memory Streaming Replay & Crash Recovery (`src/lib.rs`)**:
   - **Streaming Replay (`O(single_record)` Memory)**: `Store::open` streams `DKV2` and legacy v1 records through a 64 KiB `BufReader` with a single reusable frame scratch buffer and incremental `Crc32Hasher` rather than reading the entire WAL into RAM, recording telemetry in `Store::replay_stats()`.
   - **Magic-Header Guard**: Non-empty files that match neither `WAL_V2_MAGIC` nor a valid legacy v1 `P\t`/`D\t` prefix fail closed immediately with `ErrorKind::InvalidData` without modifying the file (preventing corrupted magic headers from falling through into legacy truncation).
   - **Torn-Tail Repair**: If the final frame is incomplete (EOF mid-header, mid-payload, or mid-CRC) and all preceding frames validate cleanly, `Store::open` truncates the WAL to the exact byte offset of the last valid complete frame (`set_len`) and syncs (`sync_data`) before appending.
   - **Fail-Closed Checksum & Structure Validation**: If any complete frame has a CRC32 mismatch, invalid opcode, empty key, non-zero delete value, or oversized field, `Store::open` aborts with `ErrorKind::InvalidData` **without** truncating or modifying the WAL file. Note: an upward bit-flip inside a frame's `key_len`/`val_len` header whose corrupted length exceeds remaining EOF bytes while staying `<= MAX_FIELD` is indistinguishable from a torn trailing write without a separate header CRC; the deterministic fault-injection suite (`src/fault_injection.rs`, `fault-audit`) verifies `0` silent corruptions across 100% of byte offsets.
5. **Atomic Snapshot Compaction (`Store::compact`)**:
   - Streams only currently live `BTreeMap` entries into `<wal>.compact.tmp` in `DKV2` format, calls `sync_all()`, atomically replaces `<wal>` via `fs::rename()`, calls `sync_all()` on the parent directory, and reopens the active WAL handle at EOF while retaining `<wal>.lock`.

## 3. Framed TCP Protocol (`DKVP` v1) & Concurrency Bounds (`src/protocol.rs`, `src/server.rs`)

1. **Wire Frame Layout (12-Byte Fixed Header)**:
   ```text
   [magic: 4 bytes "DKVP"][version: u8 = 1][op_or_status: u8][reserved: u16 LE = 0][body_len: u32 LE][body: body_len bytes]
   ```
   - Request opcodes: `1 = PING`, `2 = GET`, `3 = PUT`, `4 = DELETE`, `5 = COMPACT`, `6 = STATS`.
   - Response status codes: `0 = OK`, `1 = NOT_FOUND`, `2 = ERR_BAD_REQUEST`, `3 = ERR_TOO_LARGE`, `4 = ERR_OVERLOADED`, `5 = ERR_INTERNAL`.
2. **Pre-Allocation Frame Size Bounds**:
   - Readers validate `magic`, `version`, and `body_len <= config.max_frame_bytes` strictly **before** allocating any body buffer. Oversized frames return `STATUS_ERR_TOO_LARGE` and close the connection immediately without risking OOM.
3. **Bounded Concurrency & Slowloris Eviction**:
   - `ServerConfig::max_connections` caps active worker threads. Excess connections are rejected directly in the accept loop with a `STATUS_ERR_OVERLOADED` response frame (no thread spawned) and tracked in `ServerStats::rejected_connections`.
   - Explicit `read_timeout` and `write_timeout` evict stalled/slowloris clients and release their connection permits via RAII (`ConnectionGuard`).
4. **Read/Write Concurrency & Graceful Shutdown**:
   - `RwLock<Store>` allows concurrent TCP `GET` and `STATS` requests while serializing durable `PUT`, `DELETE`, and `COMPACT` operations safely through the single-writer WAL.
   - `ServerHandle::shutdown()` signals shutdown, wakes the accept loop, calls `TcpStream::shutdown(Shutdown::Both)` on active sockets to unblock pending reads deterministically, joins the accept thread, and waits for all worker permits to drain so `<wal>.lock` is released cleanly.

## 4. Raft Consensus State Machine, `InstallSnapshot`, `ReadIndex` & Formal Invariants (`src/raft.rs`)

1. **Persist-Before-Respond Hard State & Snapshots (`DKVR` v2)**:
   - `RaftNode` persists `(current_term, voted_for, snapshot, log)` via `RaftStorage::save` before emitting `RequestVoteReq`, `RequestVoteResp(vote_granted=true)`, `AppendEntriesResp(success=true)`, or `InstallSnapshotResp(accepted=true)`.
   - `FileRaftStorage` serializes `HardState` with 8-byte magic `DKVR\x00\x00\x00\x02` (remaining backward-compatible with `DKVR` v1 files on load) and trailing IEEE 802.3 CRC32 to `<path>.tmp`, calls `sync_all()`, atomically renames over `<path>`, and fsyncs the parent directory. Any truncation or single-bit flip fails closed with `ErrorKind::InvalidData`.
2. **Log Compaction & Chunked `InstallSnapshot` Streaming (Section 7)**:
   - `RaftNode::compact_snapshot()` (and optional `snapshot_threshold_entries` auto-compaction) captures `(last_included_index, last_included_term, kv)` atomically on disk and drains compacted log entries.
   - When `next_index[peer] <= snapshot.last_included_index`, the leader automatically switches from `AppendEntries` to chunked `InstallSnapshot` RPCs (`snapshot_chunk_bytes`), transmitting a CRC32-guarded `DKVS` snapshot payload. Followers reassemble chunks sequentially, verify the trailing CRC32 fail-closed before applying, preserve any matching post-snapshot log suffix (Rule 6), persist atomically, and resume `AppendEntries` replication.
3. **Election, Replication & Section 8 `ReadIndex` Linearizable Reads**:
   - Candidates win only with a majority quorum and only receive votes from peers whose logs are no more up-to-date (`(last_log_term, last_log_index)` lexicographic order).
   - Followers perform conflict-only log truncation during `AppendEntries` and return `(conflict_term, conflict_index)` hints for fast leader `next_index` rollback (Section 5.3).
   - Leaders strictly enforce Raft Figure 8: `commit_index` advances ONLY to a quorum-replicated index whose `entry.term == current_term` (with configurable election `KvCommand::Noop` barrier enabled by default).
   - `RaftNode::request_read_index()` implements Raft Section 8 linearizable reads without appending a log entry: the leader pins `read_index = commit_index.max(election_noop_index)`, broadcasts `AppendEntries` heartbeats carrying a monotonic `heartbeat_seq`, and serves the read only once a majority confirms leadership in `current_term` AND `last_applied >= read_index`.
4. **Continuous 5-Invariant `SafetyOracle` (`ClusterSim`)**:
   - Verified on every simulation tick across partitions, crashes/restarts, drops, duplicates, reordering, and log compaction (`InstallSnapshot`):
     - **Election Safety**: At most one leader elected per term.
     - **Leader Append-Only**: No leader overwrites or truncates its own log.
     - **Log Matching**: Matching `(index, term)` across any pair of live nodes guarantees identical retained prefixes up through `index`.
     - **Leader Completeness**: Every committed entry is present in the log or compacted snapshot of every leader for all subsequent terms.
     - **State Machine Safety**: No two nodes ever apply different KV commands at the same log index or hold divergent snapshot state at the same `snapshot_index`.

## 5. Multi-Node TCP Raft Transport (`DKRR` v1), Linearizability Verification & Architecture Trade-Offs (`src/cluster.rs`, `src/linearizability.rs`)

1. **Framed Binary TCP Raft Wire Protocol (`DKRR` v1)**:
   ```text
   [magic: 4B "DKRR"][ver: u8 = 1][msg_type: u8][reserved: u16 LE = 0][from_node_id: u64 LE][body_len: u32 LE][body][crc32: u32 LE]
   ```
   - Supports all 6 Raft RPCs (`RequestVoteReq/Resp`, `AppendEntriesReq/Resp`, `InstallSnapshotReq/Resp`) with pre-allocation `max_rpc_bytes` cap and trailing IEEE 802.3 CRC32 verification.
   - Each `ReplicatedKvNode` uses one persistent outbound TCP sender thread per peer backed by a bounded `mpsc::SyncSender` (`try_send`) so dead or stalled peers never block leader heartbeats or healthy followers.
2. **Exact Wing-Gong Linearizability Verifier (`src/linearizability.rs`)**:
   - Projects concurrent multi-client histories by key, splits each key at exact quiescent boundaries (`invoke_ns > max_complete_so_far`), and propagates exact sets of reachable register end-states across boundaries via memoized DFS over minimal real-time operations.
   - Verified to accept valid concurrent interleavings, reject stale reads and concurrent read reversals, and pass `392/392` concurrent ops across `32` keys in `cluster-bench` plus live leader-failover histories in `tests/tcp_cluster.rs`.
3. **Architecture Trade-Off Report (Single-Node vs. 3-Node Raft Quorum, Apple Silicon `darwin/arm64`, `128`-byte values, `4` clients)**:

| Mode | Durability / Consistency | Measured Throughput | Median (`p50`) | Tail (`p99`) | Engineering Trade-Off |
| --- | --- | --- | --- | --- | --- |
| **Single-node local WAL (`bench`)** | Append + `sync_data` per write; 0-node fault tolerance | `356.63 PUT/s` | `2.98 ms` | `8.71 ms` | Lowest write latency; single host crash/disk loss causes downtime. |
| **Single-node TCP `DKVP` (`net-bench`)** | Append + `sync_data` (`PUT`), local `RwLock` (`GET`) | `312.65 PUT/s` / `40,585.74 GET/s` | `12.77 ms` / `77.38 µs` | `22.65 ms` / `416.21 µs` | Fast local reads; no replication or split-brain protection. |
| **3-Node TCP Raft `YCSB-A` (50R/50W)** | Quorum `DKVR` v2 atomic `sync_all` + dir `fsync`; survives 1 node loss | `124.79 ops/s` | `31.15 ms` | `70.23 ms` | ~2.5x higher write latency for quorum durability & automatic failover; bottlenecked by whole-state atomic rewrite (`O(log + snapshot)`) and per-proposal sync (no group commit yet). |
| **3-Node TCP Raft `YCSB-B` (95R/5W)** | 95% `ReadIndex` linearizable `GET` + 5% quorum `PUT` | `745.00 ops/s` | `634.29 µs` | `29.08 ms` | Sub-millisecond median reads; tail latency shaped by infrequent quorum writes. |
| **3-Node TCP Raft `YCSB-C` (100% `ReadIndex`)** | Section 8 quorum heartbeat linearizable `GET` (0 disk syncs) | `10,669.59 GET/s` | `333.12 µs` | `656.00 µs` | ~3.8x slower than single-node `RwLock` read (+255 µs quorum RTT), but guarantees strict linearizability with zero stale reads and zero Raft log growth. |

## 6. Known Limitations

- **Atomic Whole-File Raft State Rewrite**: `FileRaftStorage::save` rewrites the full `DKVR` v2 image atomically per persisted mutation (`temp + sync_all + rename + dir fsync`) rather than maintaining a separate incremental append-only Raft log segment + periodic snapshot file; log compaction (`snapshot_threshold_entries`) bounds file size, while incremental append-only Raft log segments and group-commit batching remain future optimizations.
- **Static Membership**: Cluster peer lists are static at startup; Raft Section 6 joint-consensus dynamic membership (`AddServer`/`RemoveServer`) is not implemented.
- **No TLS or Auth**: Defaults to loopback (`127.0.0.1`) for local/internal development; do not expose directly to untrusted networks without TLS and authentication.
- **In-Memory Index**: Live keys/values reside in an in-memory `BTreeMap` (must fit in RAM).
