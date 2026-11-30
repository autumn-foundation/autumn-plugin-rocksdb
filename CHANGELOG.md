# Changelog

## Unreleased

### Changed

- **Breaking:** `[rocksdb_fleet]` has no `resident_bytes` key and refuses
  `engine.block_cache_bytes`. `RocksDbEngine::resident_bytes` and
  `DEFAULT_RESIDENT_BYTES` are gone. The engine measures the memory of each
  database.
- **Breaking:** `FleetRocksDb` has private fields. Use `FleetRocksDb::lease`.

### Added

- All databases of a fleet share one block cache and one write buffer manager:
  the keys `shared_cache_bytes` and `shared_write_buffer_bytes`.
- In slot mode, `FleetRocksDb` is a tenant scope. Each key gets
  `tenant_prefix(tenant)`. Scans never read the keys of another tenant.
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
