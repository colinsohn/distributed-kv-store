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
