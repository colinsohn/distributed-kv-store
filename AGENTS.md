# Persistent Agent Guidelines (`AGENTS.md`)

- **Truthful Scope**: Do not claim distributed consensus, Raft replication, or multi-node fault tolerance until implemented and verified by fault-injection tests.
- **Verification Gate**: Every change must pass `cargo fmt --all -- --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test --verbose`, and `cargo run -- demo`.
- **Commit Identity**: Commit as `Colin Sohn <183441695+colinsohn@users.noreply.github.com>` and never commit `/target/` artifacts or temporary `.wal` files.
