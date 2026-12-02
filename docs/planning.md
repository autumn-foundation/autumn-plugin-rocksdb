# Planning

This document records the plan for `autumn-plugin-rocksdb`. It uses three methods: brainstorming, reverse brainstorming and six thinking hats. The last sections give the decisions, the architecture and the TDD plan.

## Goal

An Autumn app keeps key-value data in RocksDB. The app does one install step. The plugin sets limits on call time, memory and blocking threads. The same database can also hold the app cache and the sessions.

## 1. Brainstorming

Write all ideas first. Do not judge them in this step.

1. A handler extractor `RocksDb` that gives a database handle.
2. Byte operations: `get`, `put`, `delete` and `exists`.
3. Typed operations: `get_json` and `put_json` with `serde`.
4. Column families as named keyspaces: `db.cf("users").get(key)`.
5. An atomic write batch over many keys and column families.
6. A prefix scan and a range scan, in pages, with a cursor.
7. A page limit and a byte limit for each scan.
8. A key size limit and a value size limit for each write.
9. A timeout for each call.
10. A limit on the calls that run at the same time.
11. Each call runs on a blocking thread.
12. Read `[rocksdb]` in `autumn.toml`, with profiles and `AUTUMN_ROCKSDB__*` variables.
13. A file database, an in-memory database and a read-only mode.
14. RocksDB tuning: block cache, write buffer, open files, background jobs, compression and bloom filters.
15. A setup hook: Rust code that runs on the database before requests.
16. `with_db`: run Rust code with the full `rocksdb` API, for example a snapshot.
17. A checkpoint: a consistent copy of the database for backups.
18. An Autumn `Cache` backend that keeps cache entries on disk across restarts.
19. An Autumn `SessionStore` backend that keeps sessions across restarts.
20. A time to live (TTL) for cache entries and sessions. A compaction filter removes expired entries.
21. A readiness check from RocksDB background errors and write stops.
22. Prometheus metrics: calls by outcome, open calls, bytes, keys and file sizes.
23. A flush of the memtables and the write-ahead log (WAL) at shutdown.
24. Map RocksDB error kinds to HTTP status codes.
25. A TTL for keys in user column families.
26. Transactions and compare-and-swap.
27. Merge operators, for example counters.
28. A secondary instance that follows a primary.
29. Encryption at rest.
30. Replication to other nodes.
31. An admin endpoint for statistics and compaction.
32. More than one database in one app.

## 2. Reverse brainstorming

Question: "How can we make this plugin fail?" Each answer gives a countermeasure.

| How to make it fail | Countermeasure |
|---------------------|----------------|
| Block the async runtime with disk I/O. | Run each call on a blocking thread. |
| Start too many blocking threads. | A semaphore limits the open calls. The permit stays with the call until the thread ends. |
| Wait without end for a slow disk. | Each call has a deadline. The wait for a permit counts. |
| Read a very large scan into memory. | A page limit and a byte limit. A scan gives a cursor for the next page. |
| Write a very large key or value. | A key size limit and a value size limit. The plugin refuses the write before the call. |
| Open a database that has column families that the config does not name. RocksDB refuses the open. | List the column families that exist. Open all of them. |
| Use a column family that does not exist. | Give a typed error. Do not panic. |
| Change the cache or session data through the user API. | Names that start with `autumn_` are reserved. The user API refuses them. |
| Open the same path in two processes. | RocksDB holds a lock file. The second open fails and stops the boot with a clear error. |
| Lose data at shutdown. | Refuse new calls. Wait for open calls. Flush the WAL and the memtables. Close the database. |
| Autumn ends the process before the shutdown hooks. | A watch task starts the shutdown when Autumn marks it. |
| Keep expired sessions and cache entries for ever. | Check the expiry on each read. A compaction filter removes expired entries. |
| Log secrets. Keys can hold session IDs or email addresses. | Never log keys or values. |
| Send file paths to HTTP clients. A RocksDB message can hold a path. | The error text gives the error kind only. `detail()` gives the full message. |
| Panic in a request path. | No `unwrap`, `expect` or `panic` in library code. Clippy denies them. |
| Start with a bad configuration and fail later. | Validate in `build`. Open the database in the startup hook. A failure stops the boot. |
| Call the sync `Cache` trait on an async worker thread. | Use `block_in_place` on a multi-thread runtime. |
| Use the session store before startup. | Give a `SessionStoreError`. Do not panic. |
| Make tests slow or flaky. | Tests use an in-memory database or a temporary directory. No test uses the network. |

## 3. Six thinking hats

### White hat (facts)

- Autumn 0.8 gives `Plugin`, `contract`, `on_startup`, `on_shutdown`, `health_indicator`, `metrics_source`, `config_section` and `with_session_store`.
- `AppState::set_cache` installs a global cache during startup. The `Cache` trait is synchronous.
- The `SessionStore` trait is async. It gets no TTL. The Autumn session config has `max_age_secs`.
- The `rocksdb` crate 0.25 wraps RocksDB 11. It builds RocksDB from C++ source. The MSRV is 1.88.
- `DB` is `Send` and `Sync`. Reads and writes need `&DB` only.
- RocksDB calls block. Nothing can stop a RocksDB call before it returns.
- `Env::mem_env` gives an in-memory file system.
- `DB::list_cf` gives the column families of a database that exists.
- `delete_range_cf` removes a key range in one call.
- A compaction filter sees each key and value during compaction. It can remove the entry.
- The properties `rocksdb.background-errors` and `rocksdb.is-write-stopped` show the database health.
- A `rocksdb::Error` has a kind. Its message can hold a file path.
- Valid UTF-8 text never has the byte `0xFF`.

### Red hat (feelings)

- Users want one line of setup and one line for each read or write.
- A lost session or a lost write at shutdown is the worst result.
- A scan that stops without a signal is not safe. A cursor shows where the page ends.

### Black hat (risks)

- The C++ build is slow. CI must cache it.
- A timed-out call keeps its blocking thread until RocksDB returns.
- A system clock that jumps changes the expiry of entries.
- An in-memory database loses all data at shutdown. This is correct. Tell users about it.
- An unbounded cache fills the disk. The compaction filter removes expired entries only.

### Yellow hat (benefits)

- An embedded store needs no server. Tests need no fake and no network.
- One process gets a cache and sessions that survive a restart.
- Column families keep data sets apart and give each one its own tuning.

### Green hat (new ideas)

- A value envelope for cache and session entries: a version byte, an expiry time and the payload.
- Cache and session keys are UTF-8. The range `[b"", [0xFF])` covers all of them. `clear` is one range delete.
- A setup hook runs before the first request. It can seed data.
- `with_db` gives the full `rocksdb` API under the same timeout and call limit.

### Blue hat (process)

- Pure modules first. Each gets a `# Contract` section and tests.
- Glue modules next. Each gets tests on an in-memory or temporary database.
- Each cycle is red, then green, then refactor. Each phase gets a commit.
- At the end, review agents check the code from different angles.

## 4. Decisions

### In scope

Ideas 1 to 24. Ideas 30 and 32 are in scope through the Autumn fleet (feature `fleet`). See section 8.

### Out of scope

| Idea | Reason |
|------|--------|
| 25. TTL in user column families | User values stay raw bytes. Other RocksDB tools can read them. Use the cache for TTL data. |
| 26. Transactions | They need `TransactionDB`, a different database type. Use a write batch or `with_db`. |
| 27. Merge operators | A merge operator must be the same at each open. Add later if users ask. |
| 28. Secondary instances | Few web apps need them. Add later if users ask. |
| 29. Encryption at rest | The `rocksdb` crate does not expose it. Use disk encryption. |
| 31. Admin endpoint | It is a security risk. `with_db` gives compaction and properties. |

Ideas 30 (replication) and 32 (more than one database) are in scope through the fleet. The fleet is the many-node layer: ownership, fencing, routing and restore from object storage. `RocksDbPlugin` still opens one database.

## 5. Architecture

| Module | Kind | Job |
|--------|------|-----|
| `config` | pure | `RocksDbConfig`, layering and validation. |
| `envelope` | pure | The TTL value envelope and the expiry rule. |
| `bounds` | pure | Prefix ends and scan bounds. |
| `error` | data | `RocksDbError`, `ErrorKind` and the HTTP status map. |
| `metrics` | data | Counters, property gauges and metric families. |
| `open` | glue | RocksDB options and the open steps. |
| `client` | glue | `RocksDb`, `Keyspace`, `Batch` and `Scan`: calls with a deadline and limits. |
| `cache` | glue | `RocksCache`: the Autumn `Cache` backend. |
| `session` | glue | `RocksSessionStore`: the Autumn `SessionStore` backend. |
| `plugin` | glue | `RocksDbPlugin`, the extractor and the metrics source. |
| `health` | glue | The readiness check. |
| `fleet` | glue | `RocksDbEngine`, `RocksDbFleetPlugin` and `FleetRocksDb` (feature `fleet`). |
| `lake` | glue | `RocksLakeSink` (feature `lake`). See section 9. |

## 6. TDD plan

Each item is one cycle. Red: write a test that fails. Green: write the minimum code. Refactor: clean up with all tests green.

1. `envelope`: encode and decode. No expiry. Past and future expiry. Bad bytes. Property: decode inverts encode.
2. `bounds`: the prefix end of plain, `0xFF` and empty prefixes. Scan bounds with a cursor. Property: each key with the prefix is in the bounds.
3. `error`: the kind map, the text, the detail and the HTTP status map.
4. `config`: defaults, TOML, profile layers, environment variables and validation.
5. `open`: file, in-memory and read-only opens. Existing column families. Setup hooks.
6. `client`: get, put, delete, JSON, batch, scan pages, limits, reserved names, timeout, call limit and shutdown.
7. `cache`: the `Cache` trait, TTL, clear, restart survival and the compaction filter.
8. `session`: load, save, destroy, TTL and use before startup.
9. `metrics` and `health`: counters, properties and states.
10. `plugin`: the extractor, the cache, the sessions and boot errors, in `TestApp`.

## 7. Review

Five review agents read the code after the build. Each agent had one angle. Each finding got a red test first, then a fix.

| Angle | Main findings | Fixes |
|-------|---------------|-------|
| Correctness and concurrency | Autumn marks the shutdown before the drain, and the watch closed the database at the mark. A timed-out call that waited in the blocking queue still ran. The cache skipped the call slots. | The mark only flushes. The shutdown hook closes. A queued call that passed its deadline does no work. The cache takes a slot without a wait. |
| Security and privacy | Session IDs were plain keys on disk. Directories were readable by other users. `Debug` output showed paths. A near-miss of `:memory:` made a real database. Cache entries without a TTL never expired. Batches had no size limit. | Session keys are SHA-256 hashes. New directories have mode `0700`. `Debug` output is the safe text. The path check refuses near misses. New keys `cache_ttl_secs` and `max_batch_bytes`. Expiry fails closed on a clock before 1970. |
| RocksDB semantics | Snappy files from other tools were not readable. The background error count never goes down, so the check stayed down. A read-only open hid the real open error. The in-memory path was at the file system root. | `snappy` is a default feature. The check uses errors of the last 60 seconds. The read-only open gives the real error. The in-memory path is in the temp directory. |
| API and documentation | The public error exposed a `rocksdb` enum. There was no public close. `ScanLimit` gave 500. Some docs did not match the code. | A new `ErrorKind`. Public `close` and `flush`. `ScanLimit` gives 400. `EntryTooLarge` has the key. The docs match the code. |
| Test quality | Some contract bullets had no test. Some tests used short sleeps. | New tests kill each reported mutant. TTL tests use stored envelopes, not sleeps. |

These items stay out of scope for 0.1:

| Item | Reason |
|------|--------|
| A scan limit for deleted keys (`max_skippable_internal_keys`) | A large delete would then give an error. The call slot limit bounds the cost. |
| A separate slot pool for sessions | The call limit covers all callers. Raise `max_concurrent_calls` for a busy app. |
| A call slot for the readiness check | The check reads in-memory properties and waits 1 second at most. |
| A size limit for the cache | Each entry expires. The compaction filter removes it from disk. |
| `put_json` in a batch, and a `Keyspace` argument for `put_in` | Encode the value first. Use the column family name. |

## 8. Fleets

The Autumn fleet gives one database for each tenant or slot. Autumn core does the keys, the paths, the opens, the eviction, the memory budget, the ownership, the fence and the shipping. The plugin gives the RocksDB engine. The design is Autumn ADR 0040 (fleet engine seams).

### 8.1 Brainstorming

1. `RocksDbEngine: FleetEngine`. It uses the fleet modes `tenant` and `slot`. It adds no mode.
2. One block cache for all open databases.
3. One write buffer manager for all memtables.
4. `FleetEngine::resident_bytes` reports the memtables of each database.
5. The identity and the epoch in the reserved column family `autumn_fleet`.
6. `ShipMode::Generations`. A snapshot is a RocksDB checkpoint. SST files never change, so core ships only new SST files.
7. A `FleetRocksDb` extractor over `autumn_web::fleet::resolve`.
8. `FleetRocksDb::for_key` for jobs.
9. In slot mode, each tenant has a key prefix. `Keyspace`, `Scan` and `Batch` add and remove the prefix.
10. A tenant delete. Tenant mode removes the database. Slot mode removes the tenant keys only.
11. Run the conformance kit in both modes.
12. A takeover test on a new host with no volume.
13. A test that a second generation ships only the new SST files.

### 8.2 Reverse brainstorming

| How to make it fail | Countermeasure |
|---------------------|----------------|
| Give each database its own block cache. Memory grows with the open count. | One shared LRU cache. One shared write buffer manager. |
| Report a fixed memory size. The budget evicts the wrong count of databases. | Report the memtable bytes of each database. A close frees them. |
| Count the shared cache in the budget. A close does not free cached blocks, so the fleet closes each idle database. | The shared cache has a fixed size. The budget counts only the memtables. |
| Close the slot database from one tenant scope. | `close` does nothing in a scope. |
| Open a slot database of 0.4. Its keys have no tenant prefix and can fall into a scope. | A layout stamp. A slot database with keys and no stamp does not open. |
| Let tenant `a` read the keys of tenant `ab` in one slot. | The prefix is the tenant UTF-8 bytes and `0xFF`. UTF-8 never has `0xFF`, so no prefix starts another prefix. |
| Scan past the prefix end with a `0xFF` key or an `end` bound. | Each scan bound gets the prefix. The scan bounds stay in the prefix range. |
| Return a cursor with the prefix. The next page then reads the wrong keys. | Remove the prefix from each returned key and cursor. |
| Use `with_db` or `checkpoint` in a tenant scope. Both see the whole slot. | A tenant scope refuses them with `NotSupported`. |
| Use an empty tenant. Its prefix `0xFF` has no prefix end. | `for_key` refuses an empty tenant. |
| Delete the whole slot database for one tenant. | In slot mode, the tenant delete is a range delete over the tenant prefix. |
| Change the slot hash and the prefix with two routing keys. | The extractor reads the routing key once. The same text gives the slot and the prefix. |
| Ship changed bytes for unchanged data. | A checkpoint of unchanged data gives the same bytes. The kit checks it. |
| Log a tenant key. | The plugin never logs keys. Error text has the error kind only. |

### 8.3 Six thinking hats

**White hat (facts).**

- `FleetEngine` has `open`, `close`, `in_use`, `snapshot`, `remove`, `resident_bytes`, `ship_mode`, `exists` and `epoch_stamp`.
- Core calls `resident_bytes` and `in_use` with its state lock held. They must be fast.
- In `Generations` mode, core ships only files with a new SHA-256.
- RocksDB never changes an SST file. A checkpoint flushes the memtables, then links the SST files.
- `rocksdb::Cache` and `rocksdb::WriteBufferManager` are `Clone`, `Send` and `Sync`. Many databases can share them.
- `autumn_web::fleet::resolve` gives `421` when another host owns the slot.
- In slot mode, the lease key is the slot. It does not hold the tenant.

**Red hat (feelings).**

- A tenant that sees another tenant's data is the worst result.
- Operators want one memory number for the whole fleet.

**Black hat (risks).**

- Stale blocks of a closed database stay in the shared cache until LRU removes them.
- A range delete leaves the data in SST files until compaction, and in older generations until the prune.
- One shared write buffer manager flushes the writing database. Many busy tenants then make small data files.

**Yellow hat (benefits).**

- The fleet bounds the memory of many databases.
- A takeover needs no shared volume. The new host restores from generations.
- Incremental shipping sends a small write as one small SST file.

**Green hat (new ideas).**

- `FleetRocksDb::delete_tenant` works in both modes with one call.
- Run the conformance kit twice: once in tenant mode and once in slot mode.

**Blue hat (process).**

- Change each `# Contract` first. Then write the failing tests. Then write the code.
- Cycles: shared memory, tenant scope, tenant delete, extractor, configuration, then the fleet tests (421, takeover, incremental shipping, kit in both modes).
- Then review agents check the change for correctness, security, RocksDB semantics and test quality.

### 8.4 Decisions

- The tenant prefix is `<tenant UTF-8 bytes>` and `0xFF`. The size limits apply to the user key, not to the stored key.
- `[rocksdb_fleet]` gets `shared_cache_bytes` and `shared_write_buffer_bytes`. The old `resident_bytes` key is gone. `engine.block_cache_bytes` is refused.
- `FleetRocksDb` has private fields. It gives `key`, `epoch` and `shard_lease`, but no handle to the whole slot.
- `resident_bytes` is the memtable bytes at the end of the last call. Core reads it under its state lock, so it reads one atomic value.
- A slot database gets a layout stamp. A slot database of 0.4 with keys does not open.

### 8.5 Review

Four review agents read the change. Each finding got a test first, then a fix.

| Angle | Main findings | Fixes |
|-------|---------------|-------|
| Correctness | Property reads under the core lock. A race in `delete_scope`. A missing slot database was made by a delete. | A cached memtable value. A range delete in each user column family. `delete_tenant` checks that the database exists. |
| Security | `close` in a scope closed the slot for all tenants. `lease()` gave the whole slot. Keys of 0.4 could fall in a tenant scope. | `close` does nothing in a scope. `lease()` is gone. The layout stamp. |
| RocksDB | Stale cache blocks kept the budget full. Large arena blocks filled the shared write buffer limit. A closed copy kept old `OPTIONS` files. | The cache does not count. 64 KiB arena blocks. Only the newest `OPTIONS` file. |
| Tests and docs | A weak shipping test. No test for the override and the README config. | Values that do not compress. New tests. |

## 9. Fleet lake

Autumn ADR 0040 §6 gives the `LakeSink` seam. Core runs the inclusion rule (tombstones, markers, `as_of`) and restores each included member. A sink builds the lake. The plugin gives `RocksLakeSink`: a lake in a RocksDB column family.

### 9.1 Brainstorming

1. Copy each table of each restored member into a user column family.
2. Keep the lake between loads. `has` and `keep` skip members whose generation did not change.
3. A catalog of one manifest for each member: the generation, the table row counts and the table filter.
4. Put the catalog in a reserved column family, `autumn_lake`.
5. Read the lake with the user API: `Scan`, prefixes and a row decoder.
6. Take slot databases. Key each row by its member.
7. A table filter, as `FleetLake::with_tables` gives the `SQLite` lake.
8. Write a Parquet file. (Out of scope: a Parquet sink does not need RocksDB.)
9. Load the replicas of a RocksDB fleet. (Out of scope for Autumn 0.11: see 9.4.)

### 9.2 Reverse brainstorming

| How to make it fail | Countermeasure |
|---------------------|----------------|
| Leave part of a member after a failed `add`. | One `WriteBatch` for each member: range deletes of the old rows, the new rows, the manifest. A failure writes nothing. |
| Keep a deleted tenant for ever. | `finish` removes each member that got neither `add` nor `keep`, in one batch. |
| Keep the old rows of a table that the member dropped. | `add` deletes the rows of each table in the old manifest and in the new file. |
| Let the rows of tenant `a` fall into the prefix of tenant `ab`. | The separator is `0xFF`. UTF-8 never has it. |
| Keep a member with a stale table filter. | `has` compares the filter too. |
| Miss a commit in the same WAL generation. | `has` compares the whole `LakeGeneration`: the id, the WAL position and the time. |
| Lose a real in JSON. | `serde_json` with `float_roundtrip`. Non-finite reals and blobs have tagged forms. |
| Lose text with a NUL. `quote()` stops at a NUL. | Read text as hex, as Autumn's own lake does. |
| Fill the memory with one huge member. | `with_max_member_bytes`, 256 MiB by default. The key and value size limits apply to each row. |
| Starve the handlers during a long load. | The load holds one call slot only. |
| Write into a closed database. | Each step checks the shutdown and fails the load with `LakeError::Persist`. |
| Change the lake through a fleet database. | `[rocksdb_fleet] engine.lake` is refused. |
| Log tenant data. | Errors hold the error kind and the member name. No values. |

### 9.3 Six thinking hats

- **White hat.** `LakeSink` has `add`, `has`, `keep`, `finish` and `TAKES_SLOTS`. Core calls the sink on one blocking thread. `LakeMember` is `#[non_exhaustive]`. In Autumn 0.11, a member is a checkpointed `SQLite` file with no sidecars.
- **Red hat.** Operators want a second load to be cheap. A lake that shows a deleted tenant is the worst result.
- **Black hat.** One member is in memory during its `add`. A load with no deadline can run long. Range deletes leave data in SST files until compaction.
- **Yellow hat.** Handlers read the lake with the same extractor as other data. The lake survives a restart.
- **Green hat.** Key rows by table first, so one prefix scan reads a table across all members.
- **Blue hat.** Codec first (pure, with property tests), then the source, then the sink, then an end-to-end test with a real `FleetLake`.

### 9.4 Decisions

- The rows are in a user column family that the app names. The catalog is in `autumn_lake` under `<cf> 0xFF`. Config key `lake = true` opens it.
- A row key is `<table> 0xFF <member> 0xFF <row u64 BE>`. The row number is the place in the table scan.
- A row value is a JSON object of the columns. `LakeRow::decode` gives Autumn's `LakeValue`.
- The sink takes slot databases.
- Autumn 0.11 restores only `SQLite` WAL replicas, so a RocksDB fleet cannot be a lake source. Autumn `main` adds `LakeFormat::Generations` and `LakeSink::check_identity` (issue 3770). With that release, the sink can also take RocksDB members: check the identity in `autumn_fleet`, then copy the key-value pairs under the member prefix.
