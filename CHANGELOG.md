# Changelog


## [0.6.0] - 2026-12-16

### Changed

- **Breaking:** Support `autumn-web` 0.12. The plugin now needs `autumn-web`
  0.12. Apps on `autumn-web` 0.11 stay on 0.5.0.
- The fleet has the name `rocksdb` (`FLEET_NAME`). It joins the slot
  ownership that the app shares between its fleets (`join_ownership`).

## Unreleased

### Added

- Feature `lake`: `lake::RocksLakeSink`, a `LakeSink` of the Autumn fleet lake
  (ADR 0040 §6). It copies the replicas of a SQLite fleet into a RocksDB column
  family. The lake stays between loads: `has` and `keep` skip unchanged
  members, and `finish` removes members that left the fleet. Each member is
  one atomic write. The sink takes slot databases.
- `lake::catalog`, `lake::LakeRow`, `lake::table_prefix` and
  `lake::member_prefix` read the lake.
- Config key `lake`. With `true`, the plugin opens the reserved column family
  `autumn_lake` (`LAKE_CF`), the catalog of the lake.

### Changed

- `serde_json` gets the `float_roundtrip` feature, so a real in a lake row reads
  back exactly.

## [0.5.0] - 2026-11-30

Fleets of RocksDB databases share memory. In slot mode, each tenant has a key
scope. Slot databases of 0.4 with keys need a migration: see the first entry.

### Changed

- **Breaking:** In slot mode, each key of `FleetRocksDb` gets the prefix
  `tenant_prefix(tenant)`. A slot database of 0.4 has keys without the prefix.
  The fleet refuses to open it if it has keys. To upgrade, read the data with
  0.4, delete the slot databases, and write the data again.
- **Breaking:** `[rocksdb_fleet]` refuses `resident_bytes` and
  `engine.block_cache_bytes`. The field `RocksDbFleetConfig::resident_bytes`, the
  builder `RocksDbEngine::resident_bytes(bytes)` and `DEFAULT_RESIDENT_BYTES`
  are gone. `resident_bytes` of the engine is now the memtable bytes of the
  database.
- **Breaking:** `max_resident_bytes` must be 0 or at least
  `shared_write_buffer_bytes`.
- **Breaking:** `FleetRocksDb` has private fields. Use `key`, `epoch` and
  `shard_lease`.
- **Breaking:** The text of `RocksDbError::NotSupported` is
  "`<operation>` is not supported".
- A copy of a closed fleet database keeps only the newest `OPTIONS` file.
- `epoch_stamp` opens only the `default` and `autumn_fleet` column families.

### Added

- All databases of a fleet share one block cache and one write buffer manager:
  the keys `shared_cache_bytes` and `shared_write_buffer_bytes`, the builders
  `RocksDbEngine::shared_cache_bytes` and `shared_write_buffer_bytes`, and the
  constants `DEFAULT_SHARED_CACHE_BYTES` and `DEFAULT_SHARED_WRITE_BUFFER_BYTES`.
- In slot mode, `FleetRocksDb` is a tenant scope. Each key gets
  `tenant_prefix(tenant)`. Scans never read the keys of another tenant.
  `close` does nothing in a scope.
- `FleetRocksDb::delete_tenant`: tenant mode deletes the database. Slot mode
  deletes only the tenant keys.
- Tests: the fleet kit in slot mode, the `421` of a non-owner, a takeover with
  no volume and incremental shipping of generations.

## [0.4.0] - 2026-11-20

### Changed

- **Breaking:** Support `autumn-web` 0.11. The plugin now needs `autumn-web`
  0.11. Apps on `autumn-web` 0.10 stay on 0.3.0.

### Added

- The `fleet` feature: `RocksDbEngine`, `RocksDbFleetPlugin` and the
  `FleetRocksDb` extractor. Each tenant or slot gets its own RocksDB database in
  an Autumn database fleet. The engine passes the Autumn fleet conformance kit.

## 0.3.0 — 2026-11-06

### Changed

- **Breaking:** Support `autumn-web` 0.10. The plugin now needs `autumn-web`
  0.10 and Rust 1.97. Apps on `autumn-web` 0.9 stay on 0.2.0.

## 0.2.0 — 2026-10-31

### Changed

- Support `autumn-web` 0.9. The plugin now needs `autumn-web` 0.9.

## 0.1.0 (2026-09-29)

- Autumn 0.8: the `autumn-web` range is now `>=0.8, <0.9`.
- `RocksDbPlugin` declares a `Plugin::contract` for `autumn plugin-check`.
- `RocksDbPlugin`, the `RocksDb` extractor and `RocksDb::from_state`.
- `RocksDbConfig`: the `[rocksdb]` section, profiles, `AUTUMN_ROCKSDB__*` variables and validation. `config_section`, `config` and `configure`.
- `RocksDb` and `Keyspace`: `get`, `get_json`, `exists`, `put`, `put_json` and `delete`.
- `Scan`: prefix and range scans in pages, with a cursor.
- `Batch`: atomic writes over column families.
- `with_db` for the full `rocksdb` API. `checkpoint` for backups. `flush` and `close`.
- Setup hooks that run before the first request.
- `RocksCache`: the Autumn app cache. Each entry expires.
- `RocksSessionStore`: the Autumn session store. The key on disk is the SHA-256 hash of the session ID.
- A compaction filter that removes expired cache entries and sessions.
- `RocksDbError`, `ErrorKind`, `RocksDbResultExt::or_http` and the HTTP status map.
- A timeout, a call limit, size limits for keys, values and batches, and scan page limits.
- A readiness check, Prometheus metrics, a flush at the shutdown mark and a close after the drain.
