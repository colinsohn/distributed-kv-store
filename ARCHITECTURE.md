# Architecture & Recovery Invariants (`distributed-kv-store`)

## 1. Current Scope (Phase 2 Single-Node Storage Engine Milestone)

This repository implements a **single-writer, local durable key-value storage engine** in dependency-free Rust (`std` only) with:
- Exclusive non-blocking OS advisory file locking (`File::try_lock()` on a dedicated `<wal>.lock` sidecar),
- CRC32-checksummed binary length-prefixed Write-Ahead Log (`DKV2` format) with backward-compatible legacy hex v1 replay,
- Parent-directory `fsync` durability (`sync_all` on parent directory on initial WAL creation and post-compaction atomic rename),
- Atomic snapshot compaction (`Store::compact`) and an in-memory `BTreeMap<Vec<u8>, Vec<u8>>` index.

> **Truthful Status**: Despite the long-term repository name, this repository is **not yet distributed**. It does not yet implement a TCP network protocol, Raft leader election, or multi-node log replication.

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
4. **Crash Recovery: Torn-Tail Truncation vs. Fail-Closed Corruption Rejection**:
   - **Torn-Tail Repair**: If the final frame is incomplete (EOF mid-header, mid-payload, or mid-CRC) and all preceding frames validate cleanly, `Store::open` truncates the WAL to the exact byte offset of the last valid complete frame (`set_len`) and syncs (`sync_data`) before appending.
   - **Fail-Closed Checksum & Structure Validation**: If any complete frame has a CRC32 mismatch, invalid opcode, empty key, non-zero delete value, or oversized field, `Store::open` aborts with `ErrorKind::InvalidData` **without** truncating or modifying the WAL file.
5. **Atomic Snapshot Compaction (`Store::compact`)**:
   - Streams only currently live `BTreeMap` entries into `<wal>.compact.tmp` in `DKV2` format, calls `sync_all()`, atomically replaces `<wal>` via `fs::rename()`, calls `sync_all()` on the parent directory, and reopens the active WAL handle at EOF while retaining `<wal>.lock`.

## 3. Known Limitations

- **Single-Node Local Storage Only**: No framed TCP server, multi-node replication, or consensus protocol yet (scheduled next in `ROADMAP.md`).
- **In-Memory Index & Full Replay**: Live keys/values reside in an in-memory `BTreeMap`; `Store::compact()` bounds WAL size to live state, not total RAM below dataset size.
- **Advisory Locking**: `File::try_lock()` enforces mutual exclusion among cooperative processes using `Store::open`, not arbitrary raw file writers bypassing the lockfile.
