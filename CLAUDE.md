# CLAUDE.md

Guidance for agents that work on this crate.

## What this crate is

`autumn-plugin-rocksdb` is an Autumn plugin. Autumn is `autumn-web` 0.11. Handlers use RocksDB through the `RocksDb` extractor. The plugin can also be the app cache and the session store. Read `docs/planning.md` before a design change.

## Commands

CI runs each gate through `cargo xtask <task>` (`xtask/src/repo.rs`). `cargo xtask list` shows the commands. `cargo xtask ci` runs all CI tasks in order. A new CI step is a task plus one `run: cargo xtask <task>` line. Do not put logic in the YAML.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo check --locked --lib --no-default-features
cargo test --locked --all-targets --all-features
cargo +1.97 check --locked --all-targets --all-features
cargo test --locked --doc --all-features
RUSTDOCFLAGS=-D\ warnings cargo doc --locked --no-deps --all-features
cargo llvm-cov --locked --all-features --ignore-filename-regex '/tests\.rs$' --fail-under-lines 90
```

The MSRV is 1.97. The first build compiles RocksDB from C++ source. It takes 10 to 15 minutes on 4 CPU cores. Each new feature set or toolchain builds it again, and each build uses approximately 5 GB of disk. Use `--all-features` for each local command.

## Architecture

| Module | Kind | Job |
|--------|------|-----|
| `config` | pure | `RocksDbConfig`, layering and validation. |
| `envelope` | pure | The TTL value envelope and the expiry rule. |
| `bounds` | pure | Prefix ends and scan bounds. |
| `error` | data | `RocksDbError`, `ErrorKind` and the HTTP status map. |
| `metrics` | data | Counters, property gauges and metric families. |
| `open` | glue | RocksDB options, column families, the compaction filter and setup hooks. |
| `client` | glue | `RocksDb`, `Keyspace`, `Scan` and `Batch`: calls with a deadline and limits. |
| `cache` | glue | `RocksCache`: the Autumn `Cache` backend. |
| `session` | glue | `RocksSessionStore`: the Autumn `SessionStore` backend. |
| `plugin` | glue | `RocksDbPlugin`, the extractor and the metrics source. |
| `health` | glue | The readiness check. |
| `fleet` | glue | `RocksDbEngine`, `RocksDbFleetPlugin` and `FleetRocksDb` (feature `fleet`): one database for each tenant or slot. The databases share memory. In slot mode, each tenant has a key scope. |
| `lake` | glue | `RocksLakeSink` (feature `lake`): the Autumn `LakeSink`. It copies the replicas of a SQLite fleet into one column family. |
| `lake::codec` | pure | Lake row keys, row values and `SQLite` literals. |
| `lake::source` | glue | Reads the tables and rows of one restored `SQLite` file. |

Each module has a `# Contract` doc section. Change the contract first. Then change the tests. Then change the code.

## Rules

- README Rust snippets are doctests. Make them compile; use `no_run`, not `ignore`.
  `tests/doc_snippets.rs` checks the TOML snippets and the version pins in the docs.
- Work red, green, refactor. Write the failing test first.
- Put unit tests in `src/<module>/tests.rs`. The coverage gate ignores these files.
- Production code has no `unwrap`, `expect` or `panic`. Clippy denies them outside tests.
- Use `open::Database`, not `rocksdb::DB`. Another crate can change `rocksdb::DB` with the `multi-threaded-cf` feature.
- Each RocksDB call from async code runs on a blocking thread. The sync `Cache` trait uses `block_in_place` on a multi-thread runtime.
- Each user call has a deadline and a call slot. The slot stays taken until RocksDB returns.
- A cache call takes a slot without a wait. It gives a miss or no write when no slot is free.
- The shutdown mark only flushes. Handlers still need the database during the drain. The shutdown hook closes it.
- Never log keys, values, session IDs or RocksDB messages. A RocksDB message can hold a file path.
- Keep `Debug` output free of `detail`, keys and values.
- `rocksdb` makes the database directory on the real file system before each open, also for `:memory:`.
- Column families with the `autumn_` prefix belong to the plugin. The user API refuses them.
- In slot mode, a tenant scope adds `tenant_prefix` to each user key. Do not add an API that reads outside the scope.
- A lake keeps its catalog in `autumn_lake` under `<cf> 0xFF`. Each member is one atomic write.
- `LakeMember` is `#[non_exhaustive]`. Unit tests call `RocksLakeSink::ingest`, not `add`.
- Metric names start with `rocksdb_`. They must not start with `autumn_`.
- No test uses the network. Tests use `:memory:` or a temporary directory.

## Test notes

- `TestApp` runs startup hooks but not shutdown hooks. `plugin::tests` tests the shutdown watch and the close.
- `TestApp` uses its own memory session store for HTTP requests. The integration test uses the store in the app state.
- `AppState::set_cache` sets a process-wide cache. Each `TestApp` build clears it. Tests must not assert on `global_cache()`.
- Do not use `sleep` to test a TTL. Write an envelope with a past expiry through `internal_cf`.
- Tests must pass for a user that is not root. CI does not run as root.
- `tests/fleet.rs` tests ownership, takeover and slot isolation over HTTP. It uses a SQLite control database.
- `tests/lake.rs` runs `FleetLake::load` over a SQLite fleet that ships to a local directory.
- A slow call for timeout tests: `db.with_db(|_| { std::thread::sleep(..); Ok(()) })`.

## Documentation style

Write docs and comments in ASD-STE100 style: short sentences, active voice, simple present tense, one instruction per sentence. Keep instructions at 20 words or fewer and descriptions at 25 words or fewer.
