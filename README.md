# autumn-plugin-rocksdb

An [Autumn](https://github.com/autumn-foundation/autumn) plugin for [RocksDB](https://rocksdb.org). Handlers read and write keys in an embedded store. The same database can hold the app cache and the sessions.

- Key-value API: `get`, `put`, `delete`, JSON values, column families and atomic batches.
- Scans: prefix and range scans in pages, with a cursor for the next page.
- Cache: `RocksCache` is the Autumn app cache. Each entry expires. Entries survive a restart.
- Sessions: `RocksSessionStore` is the Autumn session store. Sessions survive a restart.
- Limits: a timeout, a call limit, and size limits for keys, values, batches and scan pages.
- Operations: a readiness check, Prometheus metrics, checkpoints, and a flush and close at shutdown.
- Tests: use an in-memory database. The tests need no server.

## Install

```toml
[dependencies]
autumn-plugin-rocksdb = "0.6"
```

```rust,no_run
use autumn_plugin_rocksdb::{RocksDb, RocksDbPlugin, RocksDbResultExt as _};
use autumn_web::prelude::*;

#[derive(serde::Deserialize, serde::Serialize)]
struct Profile {
    name: String,
}

#[get("/profiles/{id}")]
async fn profile(db: RocksDb, Path(id): Path<u64>) -> AutumnResult<Json<Profile>> {
    let profile = db
        .cf("profiles")
        .get_json::<Profile>(id.to_be_bytes())
        .await
        .or_http()?;
    profile.map(Json).ok_or_else(|| AutumnError::not_found_msg("no profile"))
}

#[autumn_web::main]
async fn main() {
    autumn_web::app()
        .plugin(RocksDbPlugin::new())
        .routes(routes![profile])
        .run()
        .await;
}
```

Add `profiles` to `column_families` in `autumn.toml`. See [Configuration](#configuration).

The first build compiles RocksDB from C++ source. It takes 10 to 15 minutes on 4 CPU cores. It needs a C++ compiler and `clang`.

The `lz4`, `zstd` and `snappy` features are on by default. They build these compression libraries into RocksDB. RocksDB writes Snappy blocks by default, so `snappy` lets the plugin read databases from other tools. The `zlib` feature adds zlib.

An app can have one RocksDB plugin only. Use column families to keep data sets apart.

The plugin re-exports the `rocksdb` crate and uses its types in `with_db` and setup hooks. A `rocksdb` update is a breaking release of this crate.

## Configuration

The plugin reads `[rocksdb]` in `autumn.toml`. Profile sections and profile files override it. `AUTUMN_ROCKSDB__<KEY>` variables override all files. A list variable has comma-separated items.

```toml
[rocksdb]
path = "data/rocksdb"          # ":memory:" gives an in-memory database
access_mode = "read_write"     # or "read_only"
create_if_missing = true
column_families = ["profiles", "orders"]
timeout_ms = 5000              # includes the wait for a call slot
max_concurrent_calls = 64
max_key_bytes = 16384
max_value_bytes = 16777216
max_batch_bytes = 67108864
max_scan_entries = 1000
max_scan_bytes = 16777216
sync_writes = false            # true waits for the write-ahead log on disk
cache = false                  # true installs RocksCache as the app cache
cache_ttl_secs = 86400         # the longest cache TTL
sessions = false               # true installs RocksSessionStore
# session_ttl_secs = 86400     # default: session.max_age_secs of Autumn
lake = false                   # true opens autumn_lake, the catalog of RocksLakeSink
health_check = true
flush_on_shutdown = true
compression = "lz4"            # "none", "lz4", "zstd" or "snappy"
bloom_filter_bits = 10         # 0 turns the bloom filter off
# block_cache_bytes = 67108864
# write_buffer_bytes = 67108864
# max_open_files = -1
# max_background_jobs = 4
```

The default path is `:memory:`. Set `path` to keep data after a restart.

On Unix, the plugin makes a new database directory with mode `0700`. Only the owner can read it.

Use `RocksDbPlugin::config` to give a configuration in code. Use `RocksDbPlugin::configure` to change the configuration after the plugin reads it.

## Reads and writes

The methods of `RocksDb` use the `default` column family. `db.cf("name")` gives a `Keyspace` for another column family. Add each column family to `column_families`.

```rust,no_run
use autumn_plugin_rocksdb::{RocksDb, RocksDbError};

#[derive(serde::Serialize)]
struct Profile {
    name: String,
}

async fn writes(db: &RocksDb, profile: &Profile) -> Result<(), RocksDbError> {
    db.put("user:1", "Ada").await?;
    let name = db.get("user:1").await?;           // Option<Vec<u8>>
    db.cf("profiles").put_json("user:1", profile).await?;
    db.delete("user:1").await?;
    Ok(())
}
```

A batch writes all entries or none:

```rust,no_run
use autumn_plugin_rocksdb::{RocksDb, RocksDbError};

async fn batch(db: &RocksDb) -> Result<(), RocksDbError> {
    db.batch()
        .put("a", "1")
        .put_in("profiles", "b", "2")
        .delete("old")
        .commit()
        .await
}
```

A write that times out after it starts can still complete. Its outcome is unknown. A write that times out before it starts never runs.

## Scans

A scan reads one page in key order. `Page::next` is the cursor of the next page. It is `None` when no entry is left.

```rust,no_run
use autumn_plugin_rocksdb::{RocksDb, RocksDbError};

#[derive(serde::Deserialize)]
struct Profile {
    name: String,
}

async fn names(db: &RocksDb) -> Result<Vec<String>, RocksDbError> {
    let mut names = Vec::new();
    let mut cursor = None;
    loop {
        let mut scan = db.scan().prefix("user:").limit(100);
        if let Some(after) = cursor.take() {
            scan = scan.after(after);
        }
        let page = scan.fetch().await?;
        for entry in &page.entries {
            let profile: Profile = entry.value_as()?;
            names.push(profile.name);
        }
        match page.next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    Ok(names)
}
```

A page also ends at `max_scan_bytes`. One entry above that limit gives `EntryTooLarge` with the key of the entry. Read it with `get`, or give the key to `after` to skip it.

## Cache and sessions

Set `cache = true`. The plugin installs `RocksCache` as the app cache. Autumn keeps one app cache for each process. `#[cached]` functions then store their values in RocksDB.

- Each cache entry expires. `cache_ttl_secs` is the longest TTL. An entry without a TTL gets it.
- A cache call does not wait. If all call slots are busy, a read is a miss and a write does nothing.
- A cache write does not wait for a RocksDB write stall. A stalled write does nothing.
- The cache has no size limit. Expired entries leave the disk at compaction.

Set `sessions = true`. The plugin installs `RocksSessionStore`. Each session expires `session_ttl_secs` after its last save. The key on disk is the SHA-256 hash of the session ID, not the ID.

A compaction filter removes expired cache entries and sessions from disk. A read after the expiry is a miss before the filter runs.

The cache and the sessions use the reserved column families `autumn_cache` and `autumn_sessions`. The user API refuses names with the `autumn_` prefix.

## Setup hooks and the full API

A setup hook runs at startup, before the first request. A failed hook stops the boot.

```rust,no_run
use autumn_plugin_rocksdb::RocksDbPlugin;

let plugin = RocksDbPlugin::new().setup(|db| db.put(b"schema_version", b"1"));
```

`with_db` gives the full `rocksdb` API on a blocking thread, for example for a snapshot. The timeout and the call limit apply. `sync_writes` does not apply to writes in `with_db` or in setup hooks.

```rust,no_run
use autumn_plugin_rocksdb::{RocksDb, RocksDbError};

async fn read_snapshot(db: &RocksDb) -> Result<Option<Vec<u8>>, RocksDbError> {
    db.with_db(|db| db.snapshot().get(b"key")).await
}
```

`checkpoint` makes a consistent copy of a file database, for example for a backup. The directory must not exist. On Unix, the copy has mode `0700`. The copy holds all data, so keep it safe.

## Errors

`RocksDbError::status` gives the HTTP status. `or_http()` converts a result for a handler.

| Error | Status |
|-------|--------|
| `Timeout` | 504 |
| `ShuttingDown`, and the kinds `Busy`, `TryAgain`, `TimedOut` and `ShutdownInProgress` | 503 |
| `KeyTooLarge`, `ValueTooLarge`, `BatchTooLarge` | 413 |
| `ScanLimit` | 400 |
| All others | 500 |

The error text and the `Debug` output never show a RocksDB message, because it can hold a file path. `detail()` gives the full message. Do not show it to users. `kind()` gives the `ErrorKind`.

## Fleets

The `fleet` feature gives each tenant (or each slot) its own RocksDB database. Autumn core runs the fleet: keys, paths, opens, idle closes, the memory budget, slot ownership and fencing. The plugin gives the RocksDB engine and the `FleetRocksDb` extractor. The fleet needs an Autumn database backend: turn on the `postgres` or the `sqlite` feature of `autumn-web`.

```toml
[dependencies]
autumn-plugin-rocksdb = { version = "0.6", features = ["fleet"] }
```

```rust,no_run
# #[cfg(feature = "fleet")]
# mod example {
use autumn_plugin_rocksdb::fleet::{FleetRocksDb, RocksDbFleetPlugin};
use autumn_plugin_rocksdb::RocksDbResultExt as _;
use autumn_web::prelude::*;

#[get("/visits")]
async fn visits(db: FleetRocksDb) -> AutumnResult<String> {
    let count = db.get_json::<u64>("visits").await.or_http()?.unwrap_or(0) + 1;
    db.put_json("visits", &count).await.or_http()?;
    Ok(count.to_string())
}

pub async fn run() {
    autumn_web::app()
        .plugin(RocksDbFleetPlugin::new())
        .routes(routes![visits])
        .run()
        .await;
}
# }
# fn main() {}
```

The plugin reads `[rocksdb_fleet]`. The top keys are the Autumn fleet keys, as in `[database.fleet]`. `engine` has the `[rocksdb]` keys, except `path`, `cache`, `sessions`, `lake` and `block_cache_bytes`:

```toml
[rocksdb_fleet]
mode = "tenant"                      # one database for each tenant; "slot" gives one for each slot
root = "data/tenants"
create_on_demand = true
max_resident_bytes = 4294967296      # the memory budget of all open databases
ship_every_secs = 60                 # the interval between two replica generations
shared_cache_bytes = 268435456       # one block cache for all databases
shared_write_buffer_bytes = 134217728 # the memtable limit of all databases together

[rocksdb_fleet.engine]
column_families = ["orders"]
write_buffer_bytes = 16777216

[rocksdb_fleet.ownership]
owner = "host-a"
```

`AUTUMN_ROCKSDB_FLEET__ROOT` and `AUTUMN_ROCKSDB_FLEET__OWNERSHIP__OWNER` set `root` and `ownership.owner`.

- The extractor opens the database of the request tenant. It gives `400` with no tenant and `421` when another host owns the slot. In a job, use `FleetRocksDb::for_key(&state, tenant)`.
- In slot mode, the tenants of one slot share a database. `FleetRocksDb` is then a tenant scope. Each key gets the prefix `tenant_prefix(tenant)`: the tenant UTF-8 bytes and `0xFF`. `Keyspace`, `Scan` and `Batch` add and remove the prefix. A scan never reads the keys of another tenant. A scope refuses `with_db` and `checkpoint`. `close` does nothing in a scope. `FleetRocksDb` gives no handle to the whole slot database.
- The slot mode extractor reads the routing key once: the `ShardKeyOverride`, then the tenant. The same text gives the slot and the prefix. The `Tenant` extractor of Autumn also reads custom domains.
- A slot database has a layout stamp in `autumn_fleet`. A slot database of version 0.4 has keys without a tenant prefix. The fleet refuses to open it if it has keys. To upgrade, read its data with version 0.4. Delete the slot databases. Then write the data again with version 0.5.
- `FleetRocksDb::delete_tenant(&state, tenant)` deletes the data of a tenant. Tenant mode deletes the database. Slot mode deletes only the tenant keys. It makes no missing slot database. Compaction removes the keys from disk later. Older generations keep them until the prune.
- All open databases share one block cache and one write buffer manager. Memtable arena blocks are 64 KiB.
- The fleet counts the memtable bytes of each open database. Above `max_resident_bytes`, it closes idle databases. The shared cache has a fixed size and does not count. Set `max_resident_bytes` to 0 or to at least `shared_write_buffer_bytes`.
- Above 7/8 of `shared_write_buffer_bytes`, each write flushes a memtable of its own database. Many busy tenants then make small data files. Increase the limit for many write-active databases.
- Each database has the column family `autumn_fleet` (`FLEET_CF`). It holds the tenant key and the ownership epoch. A database of another key, or of a newer epoch, does not open. The user API refuses this column family.
- A snapshot of an open database is a RocksDB checkpoint. A snapshot of a closed database copies its files, without `LOCK` and the info logs.
- Replication uses Autumn generations. Core ships only files with a new content hash. RocksDB never changes an SST file, so a small write ships its new SST files and the `MANIFEST`. A compaction or a new open also ships the files that it writes. The RPO is `ship_every_secs`. A new host with no volume restores the newest generation.
- The plugin closes idle databases, and all databases at shutdown, in each role.
- The engine passes the Autumn fleet conformance kit (`autumn_web::plugin_conformance::fleet`) in tenant mode and in slot mode.

## Fleet lake

The `lake` feature gives `RocksLakeSink`, a `LakeSink` of the Autumn fleet lake. Autumn's `FleetLake` restores the replicas of a SQLite fleet from object storage. The sink copies each restored member into one RocksDB column family. The lake stays between loads, so a new load restores only the members that changed. The feature turns on the `sqlite` feature of `autumn-web`.

```toml
[dependencies]
autumn-plugin-rocksdb = { version = "0.6", features = ["lake"] }
```

```rust,no_run
# #[cfg(feature = "lake")]
# mod example {
use autumn_plugin_rocksdb::lake::{self, LakeRow, RocksLakeSink};
use autumn_plugin_rocksdb::{RocksDb, RocksDbConfig};
use autumn_web::db::fleet::DatabaseFleet;

pub async fn refresh(fleet: &DatabaseFleet) -> Result<(), Box<dyn std::error::Error>> {
    let mut config = RocksDbConfig::default();
    config.path = "data/lake".into();
    config.column_families = vec!["lake".into()];
    config.lake = true;
    let db = RocksDb::open(config).await?;

    let sink = RocksLakeSink::open(&db, "lake").await?;
    let load = fleet.lake()?.load(sink).await?;
    println!("added {:?}, kept {:?}, dropped {:?}", load.lake.added, load.lake.kept, load.lake.dropped);

    let page = db.cf("lake").scan().prefix(lake::member_prefix("notes", "tenant:acme")).fetch().await?;
    for entry in &page.entries {
        let row = LakeRow::decode(entry)?;
        println!("{} {:?}", row.row, row.values.get("body"));
    }
    Ok(())
}
# }
# fn main() {}
```

- Set `lake = true`. The plugin then opens `autumn_lake` (`LAKE_CF`), the catalog. Each member of each lake has one manifest: its replica generation, its table row counts and its table filter. `lake::catalog(&db, cf)` reads them.
- The rows are in a user column family that you name. A row key is `<table> 0xFF <member> 0xFF <row>`. `<member>` is `tenant:<id>` or `slot:<nnnnn>`. `<row>` is the place of the row in the table scan, as a big-endian `u64`. `lake::table_prefix` and `lake::member_prefix` give scan prefixes.
- A row value is a JSON object of the columns. `LakeRow::decode` gives each value with its SQLite storage class. A blob is `{"blob": "<hex>"}`. A real that is not finite is `{"real": "inf"}`, `"-inf"` or `"nan"`.
- The sink copies each app table. It skips `sqlite_*`, `_autumn_*` and `__diesel*`. `with_tables` limits the tables.
- Core runs the inclusion rule: tombstones, markers and `as_of`. The sink keeps a member when it holds the same generation, and restores it when the generation or the table filter changed. At the end of a load, it removes each member that core did not include. So a deleted tenant leaves the lake.
- Each member is one atomic write: the old rows go, the new rows and the manifest come. A failed member writes nothing. A load that fails keeps the members that it added. The next load that ends drops the members that left the fleet. The sink holds one member in memory, up to `with_max_member_bytes` (256 MiB by default). The key and value size limits apply to each row.
- The sink takes slot databases. A slot member holds the rows of each tenant of the slot.
- The sink holds one call slot from `open` until the load ends. The wait for the slot has the call timeout. The load itself has no timeout. A close fails the load.
- Make a new sink for each load. Lakes in two column families do not share members.
- The sink reads SQLite replicas (`LakeFormat::Wal`) only. It refuses a generations member, such as the replica of a RocksDB fleet.

## Operations

- Readiness: `/actuator/health` has a `rocksdb` component. It is down before startup and after the close. It is also down when writes stop, or when the background error count grew in the last 60 seconds.
- Metrics: `rocksdb_calls_started_total`, `rocksdb_calls_total`, `rocksdb_calls_open`, `rocksdb_read_bytes_total`, `rocksdb_written_bytes_total`, `rocksdb_cache_requests_total` and `rocksdb_background_errors`. Gauges for each column family give keys, file sizes, memtables and pending compaction.
- Shutdown: Autumn marks the shutdown before it drains the requests. At the mark, the plugin flushes the write-ahead log and the memtables. The database stays open for the drain.
- Close: after the drain, the plugin refuses new calls. It waits up to 5 seconds for open calls. Then it flushes a writable file database, if `flush_on_shutdown` is `true`. Then it closes the database.
- One process can open a database for writes. Other processes can open it with `access_mode = "read_only"`. A read-only open is a view of the database at the time of the open. It does not see later writes.

## License

Apache-2.0.
