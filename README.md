# Distributed KV Store — initial local storage milestone

A dependency-free Rust library and CLI implementing a single-writer persistent key-value store backed by an append-and-sync Write-Ahead Log (WAL) and an in-memory `BTreeMap`.

> **Current Scope**: Despite the long-term repository name, this initial milestone is **not distributed**. It provides local single-writer persistence and crash-tail recovery, verified with unit and child-process crash tests under `rustc 1.100.0`. See [`ARCHITECTURE.md`](ARCHITECTURE.md) for recovery invariants and [`ROADMAP.md`](ROADMAP.md) for the multi-month progression toward framed networking, snapshots, and consensus.

## Run & Verify

```sh
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --verbose
cargo run -- demo
```

Interactive CLI commands against a local WAL file:

```sh
cargo run -- put /tmp/example.wal course:cs118 networks
cargo run -- get /tmp/example.wal course:cs118
cargo run -- delete /tmp/example.wal course:cs118
```

## Recovery Guarantees & Known Limitations

- **Record format**: Newline-delimited (`\n`), tab-separated hex records (`P\t<hex(key)>\t<hex(value)>\n` and `D\t<hex(key)>\n`) with keys and values bounded to `1 MiB` (`MAX_FIELD`).
- **Sync-before-apply**: Every `put` and `delete` writes to the WAL and calls `File::sync_data()` before mutating the in-memory `BTreeMap`.
- **Torn-tail truncation vs. fail-closed replay**: `Store::open` replays all complete `\n`-terminated lines, rejects any malformed complete line without modifying the file, and truncates any incomplete trailing line (from an interrupted write or crash) to the last valid `\n` offset before new appends.
- **Writer poisoning**: Any I/O error during `write_all` or `sync_data` poisons the `Store` handle until reopened via `Store::open`.
- **Current limitations**: Single writer only (no OS file locking yet), no per-record checksums, no log compaction/snapshots (entire WAL is replayed into memory on startup), and no network protocol or replication yet.

## Next Milestones

1. Exclusive file locking (`flock`), directory `fsync`, CRC32 checksummed binary records, and atomic snapshot compaction.
2. Framed TCP protocol with Tokio concurrency, resource limits, and reproducible latency/throughput benchmarks.
3. Replication, leader election, and consensus after formalizing safety invariants and fault-injection tests.
