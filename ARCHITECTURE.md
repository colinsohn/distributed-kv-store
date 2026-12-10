# Architecture & Recovery Invariants (`distributed-kv-store`)

## 1. Current Scope (Phase 2 Single-Node Storage & Framed TCP Server Complete)

This repository implements a **single-node durable key-value storage engine and bounded-concurrency framed TCP server** in dependency-free Rust (`std` only) with:
- Exclusive non-blocking OS advisory file locking (`File::try_lock()` on a dedicated `<wal>.lock` sidecar),
- CRC32-checksummed binary length-prefixed Write-Ahead Log (`DKV2` format) with backward-compatible legacy hex v1 replay,
- Parent-directory `fsync` durability (`sync_all` on parent directory on initial WAL creation and post-compaction atomic rename),
- Atomic snapshot compaction (`Store::compact`) and an in-memory `BTreeMap<Vec<u8>, Vec<u8>>` index,
- Framed binary TCP protocol (`DKVP` v1, `src/protocol.rs`) and bounded-concurrency `KvServer` / `KvClient` (`src/server.rs`) with `RwLock<Store>` concurrent reads, strict `max_connections` admission control, pre-allocation frame size caps, per-connection read/write timeouts, and deterministic graceful shutdown.

> **Truthful Status**: Despite the long-term repository name, this repository is **not yet distributed**. It is a verified single-node networked KV server; multi-node replication and Raft consensus are scheduled in Phase 3.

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

## 4. Known Limitations

- **Single-Node Only**: No multi-node replication, leader election, or Raft consensus yet (scheduled in Phase 3).
- **No TLS or Auth**: Defaults to loopback (`127.0.0.1`) for local/internal development; do not expose directly to untrusted networks without TLS and authentication.
- **In-Memory Index**: Live keys/values reside in an in-memory `BTreeMap`; WAL replay is now bounded to `O(single_record)` scratch memory regardless of historical WAL length, and `Store::compact()` bounds on-disk WAL size to live state, though live keys still fit in RAM.
- **Per-Write `fsync`**: Each `PUT`/`DELETE` flushes individually (`sync_data`); group commit batching is a planned future optimization.
