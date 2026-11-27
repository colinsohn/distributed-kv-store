# Architecture & Recovery Invariants (`distributed-kv-store`)

## 1. Current Scope (Initial Local Storage Milestone)

This repository currently implements a **single-writer, local durable key-value store** in dependency-free Rust (`std` only) with an append-and-sync Write-Ahead Log (WAL) and an in-memory `BTreeMap<Vec<u8>, Vec<u8>>` index.

> **Truthful Status**: Despite the long-term repository name, this initial milestone is **not yet distributed**. It does not yet implement multi-process file locking, record checksums, log compaction/snapshots, a TCP network protocol, or Raft replication.

## 2. WAL Format & Storage Invariants

1. **Record Framing**:
   - Each mutation is encoded as a single UTF-8 tab-separated line terminated by `\n` (`0x0A`):
     - Put: `P\t<hex(key)>\t<hex(value)>\n`
     - Delete: `D\t<hex(key)>\n`
   - Keys must be `1..=1_048_576` bytes (`MAX_FIELD = 1 MiB`); values must be `0..=1_048_576` bytes.
2. **Write Ordering & Durability**:
   - `Store::put` and `Store::delete` write the encoded record to the WAL file descriptor and invoke `File::sync_data()` **before** updating the in-memory `BTreeMap`.
   - Deleting a key absent from the in-memory map is a no-op and appends no WAL record.
3. **Writer Poisoning on Ambiguous I/O Failure**:
   - If `write_all` or `sync_data` returns an `io::Error`, a partial byte sequence may have reached the underlying file descriptor while the in-memory `BTreeMap` was not updated.
   - The `Store` instance immediately sets `poisoned = true` and rejects all subsequent writes until the caller reopens the WAL via `Store::open`, which repairs any incomplete tail record.
4. **Crash Recovery & Fail-Closed Replay (`Store::open`)**:
   - On startup, `Store::open` reads the WAL and locates the last newline byte (`\n`).
   - **Torn-Tail Repair**: Any trailing bytes after the final `\n` represent an incomplete final record from an interrupted write or process crash. After all preceding complete lines validate and replay cleanly, `Store::open` truncates the file to the final `\n` boundary (`set_len`) and syncs (`sync_data`) before seeking to the end for new appends.
   - **Fail-Closed Complete Record Validation**: Every `\n`-terminated line must parse as a valid `P` or `D` record with non-empty hex key and bounded fields. If any complete line is malformed, `Store::open` aborts with `ErrorKind::InvalidData` **without** truncating or modifying the WAL file.

## 3. Known Limitations

- **Single Writer Only**: One process must own the WAL file exclusively; `flock`/`fcntl` advisory locking is not yet implemented.
- **No Checksums Yet**: Torn final lines are detected by the missing `\n` delimiter, but in-place bit flips inside a `\n`-terminated hex payload require CRC32 framing (scheduled for Phase 2/3).
- **Full-Log Startup Replay**: The entire WAL is read into memory on `Store::open` without compaction or snapshots.
