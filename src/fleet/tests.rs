#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::HashMap;

use autumn_web::config::{DatabaseConfig, DatabaseFleetConfig};
use autumn_web::db::fleet_replication::FleetReplication;
use autumn_web::db::fleet_tombstones::FleetTombstones;
use autumn_web::db::{RuntimeConnection, create_pool};
use autumn_web::fleet_layout::FleetMode;
use autumn_web::plugin_conformance::CheckStatus;
use autumn_web::plugin_conformance::fleet::{FleetFixture, run_fleet_conformance};
use autumn_web::reexports::diesel_async::pooled_connection::deadpool::Pool;
use autumn_web::replication::{FileDestination, ReplicaDestination, ReplicationSettings};

use super::*;

/// The kit fixture. With `replicated`, generations go to a local directory.
/// The fleet uses `mode`, whatever mode the kit asks for.
struct Fixture {
    replicated: bool,
    mode: FleetMode,
}

/// The fixture with no replica.
const PLAIN: Fixture = Fixture {
    replicated: false,
    mode: FleetMode::Tenant,
};

fn control_pool(dir: &Path) -> Pool<RuntimeConnection> {
    create_pool(&DatabaseConfig {
        url: Some(format!("sqlite://{}", dir.join("control.db").display())),
        ..Default::default()
    })
    .unwrap()
    .unwrap()
}

impl FleetFixture for Fixture {
    type Engine = RocksDbEngine;

    // The trait needs an `async fn`. This body has no `.await`, and Clippy
    // flags that. Older Clippy releases do not know the lint.
    #[allow(
        unknown_lints,
        clippy::unused_async_trait_impl,
        reason = "the FleetFixture trait sets the signature"
    )]
    async fn fleet(
        &self,
        mut config: DatabaseFleetConfig,
    ) -> Result<DatabaseFleet<RocksDbEngine>, String> {
        config.mode = self.mode;
        let scratch = Path::new(&config.root)
            .parent()
            .ok_or("the root has no parent")?
            .to_path_buf();
        let engine =
            RocksDbEngine::new(RocksDbConfig::default()).ship_every(Duration::from_hours(1));
        let fleet = DatabaseFleet::with_engine(&config, engine).map_err(|e| e.to_string())?;
        if self.replicated {
            let destination: Arc<dyn ReplicaDestination> = Arc::new(
                FileDestination::new(scratch.join("replicas")).map_err(|e| e.to_string())?,
            );
            let clock = Arc::new(autumn_web::time::SystemClock);
            let tombstones = Arc::new(FleetTombstones::new(
                control_pool(&scratch),
                Arc::clone(&clock) as _,
            ));
            let replication = Arc::new(
                FleetReplication::new(
                    destination,
                    ReplicationSettings {
                        database_path: PathBuf::new(),
                        root: "app/kit".to_owned(),
                        sync_interval: Duration::from_secs(1),
                        snapshot_interval: Duration::from_hours(1),
                        max_wal_bytes: 4 * 1024 * 1024,
                        retention: Duration::from_hours(24),
                        verify_interval: None,
                    },
                    Duration::from_secs(30),
                    false,
                    clock,
                )
                .with_tombstones(tombstones),
            );
            fleet
                .install_replication(replication)
                .map_err(|_| "replication is installed twice".to_owned())?;
        }
        Ok(fleet)
    }

    async fn restore(
        &self,
        fleet: &DatabaseFleet<RocksDbEngine>,
        key: &FleetDbKey,
    ) -> Option<Result<(), FleetError>> {
        if self.replicated {
            Some(fleet.restore_latest(key).await)
        } else {
            None
        }
    }

    async fn write(&self, handle: &RocksDb, value: &str) -> Result<(), String> {
        let value = value.to_owned();
        handle
            .with_db(move |db| {
                let n = db.iterator(rocksdb::IteratorMode::Start).count();
                db.put(format!("v{n:08}"), value.as_bytes())
            })
            .await
            .map_err(|e| e.to_string())
    }

    async fn read(&self, handle: &RocksDb) -> Result<Vec<String>, String> {
        handle
            .with_db(|db| {
                db.iterator(rocksdb::IteratorMode::Start)
                    .map(|item| item.map(|(_, v)| String::from_utf8_lossy(&v).into_owned()))
                    .collect()
            })
            .await
            .map_err(|e| e.to_string())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_engine_passes_the_fleet_conformance_kit() {
    let scratch = tempfile::tempdir().unwrap();
    let report = run_fleet_conformance("rocksdb", &PLAIN, scratch.path()).await;
    assert!(report.passed(), "{}", report.to_text_report());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replicated_engine_passes_every_check() {
    for mode in [FleetMode::Tenant, FleetMode::Slot] {
        let scratch = tempfile::tempdir().unwrap();
        let fixture = Fixture {
            replicated: true,
            mode,
        };
        let report = run_fleet_conformance("rocksdb", &fixture, scratch.path()).await;
        assert!(report.passed(), "{mode:?}: {}", report.to_text_report());
        for check in &report.checks {
            // The engine ships generations, so the log replay check skips.
            let expected = if check.name == "fleet-log-replay" {
                CheckStatus::Skip
            } else {
                CheckStatus::Pass
            };
            assert_eq!(
                check.status, expected,
                "{mode:?} {}: {}",
                check.name, check.message
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_engine_passes_the_kit_in_slot_mode() {
    let scratch = tempfile::tempdir().unwrap();
    let fixture = Fixture {
        replicated: false,
        mode: FleetMode::Slot,
    };
    let report = run_fleet_conformance("rocksdb", &fixture, scratch.path()).await;
    assert!(report.passed(), "{}", report.to_text_report());
}

fn fleet_config(root: &Path) -> DatabaseFleetConfig {
    let mut table = toml::Table::new();
    table.insert("mode".to_owned(), "tenant".into());
    table.insert("root".to_owned(), root.display().to_string().into());
    table.insert("create_on_demand".to_owned(), true.into());
    toml::Value::Table(table).try_into().unwrap()
}

/// The file names and the bytes of a snapshot.
fn contents(files: &[PathBuf]) -> Vec<(String, Vec<u8>)> {
    files
        .iter()
        .map(|f| {
            (
                f.file_name().unwrap().to_string_lossy().into_owned(),
                std::fs::read(f).unwrap(),
            )
        })
        .collect()
}

fn key(fleet: &DatabaseFleet<RocksDbEngine>, tenant: &str) -> FleetDbKey {
    fleet.key_for(tenant).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unchanged_database_snapshots_to_the_same_bytes() {
    let scratch = tempfile::tempdir().unwrap();
    let fleet = PLAIN
        .fleet(fleet_config(&scratch.path().join("fleet")))
        .await
        .unwrap();
    let key = key(&fleet, "acme");
    let db = fleet.open(&key).await.unwrap();
    PLAIN.write(db.handle(), "one").await.unwrap();
    let path = fleet.path_of(&key);
    let snap = |n: &str| {
        let dir = scratch.path().join(n);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    };
    let (a, b) = (snap("a"), snap("b"));
    let first = fleet
        .engine()
        .snapshot(db.handle(), &path, &a)
        .await
        .unwrap();
    let second = fleet
        .engine()
        .snapshot(db.handle(), &path, &b)
        .await
        .unwrap();
    assert_eq!(contents(&first), contents(&second));
    let c = snap("c");
    PLAIN.write(db.handle(), "two").await.unwrap();
    let third = fleet
        .engine()
        .snapshot(db.handle(), &path, &c)
        .await
        .unwrap();
    assert_ne!(contents(&first), contents(&third));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_closed_database_snapshots_its_file() {
    let scratch = tempfile::tempdir().unwrap();
    let fleet = PLAIN
        .fleet(fleet_config(&scratch.path().join("fleet")))
        .await
        .unwrap();
    let key = key(&fleet, "acme");
    let db = fleet.open(&key).await.unwrap();
    PLAIN.write(db.handle(), "kept").await.unwrap();
    let handle = db.handle().clone();
    drop(db);
    fleet.close(&key).await;
    assert!(handle.is_closed());
    assert!(!fleet.engine().in_use(&handle));
    let dir = scratch.path().join("copy");
    std::fs::create_dir_all(&dir).unwrap();
    let files = fleet
        .engine()
        .snapshot(&handle, &fleet.path_of(&key), &dir)
        .await
        .unwrap();
    assert!(files.iter().all(|f| f.is_file()));
    assert!(files.iter().any(|f| f.ends_with("CURRENT")));
    assert!(!files.iter().any(|f| f.ends_with("LOCK")));
    let options = |dir: &Path| {
        std::fs::read_dir(dir)
            .unwrap()
            .filter(|e| {
                let name = e.as_ref().unwrap().file_name();
                name.to_string_lossy().starts_with("OPTIONS-")
            })
            .count()
    };
    assert!(options(&fleet.path_of(&key)) >= 1);
    assert_eq!(
        options(&dir.join(fleet.path_of(&key).file_name().unwrap())),
        1
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_epoch_stamp_is_the_stamp_of_the_open() {
    let scratch = tempfile::tempdir().unwrap();
    let engine = RocksDbEngine::new(RocksDbConfig::default());
    let fleet =
        DatabaseFleet::with_engine(&fleet_config(&scratch.path().join("f")), engine).unwrap();
    let key = key(&fleet, "acme");
    let path = fleet.path_of(&key);
    assert_eq!(fleet.engine().epoch_stamp(&key, &path).unwrap(), None);
    let token = FencingToken::try_from(7_i64).unwrap();
    let db = fleet.engine().open(&key, &path, Some(token)).await.unwrap();
    fleet.engine().close(&db);
    drop(db);
    assert_eq!(fleet.engine().epoch_stamp(&key, &path).unwrap(), Some(7));
    let older = FencingToken::try_from(3_i64).unwrap();
    let err = fleet
        .engine()
        .open(&key, &path, Some(older))
        .await
        .unwrap_err();
    assert!(
        matches!(err, FleetError::NewerEpoch { found: 7, .. }),
        "{err}"
    );
    assert!(fleet.engine().remove(&key, &path).unwrap());
    assert!(!fleet.engine().remove(&key, &path).unwrap());
}

#[test]
fn a_database_with_no_identity_has_no_stamp() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("plain");
    rocksdb::DB::open_default(&path)
        .unwrap()
        .put(b"x", b"1")
        .unwrap();
    let engine = RocksDbEngine::new(RocksDbConfig::default());
    let fleet = DatabaseFleet::with_engine(&fleet_config(scratch.path()), engine).unwrap();
    let key = key(&fleet, "acme");
    assert_eq!(fleet.engine().epoch_stamp(&key, &path).unwrap(), None);
    assert!(fleet.engine().exists(&path));
    assert!(!fleet.engine().exists(scratch.path()));
    assert_eq!(
        fleet
            .engine()
            .epoch_stamp(&key, &scratch.path().join("none"))
            .unwrap(),
        None
    );
}

#[test]
fn a_bad_database_gives_an_epoch_stamp_error() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("bad");
    std::fs::create_dir_all(&path).unwrap();
    std::fs::write(path.join("CURRENT"), b"MANIFEST-000099\n").unwrap();
    let engine = RocksDbEngine::new(RocksDbConfig::default());
    let fleet = DatabaseFleet::with_engine(&fleet_config(scratch.path()), engine).unwrap();
    let key = key(&fleet, "acme");
    let err = fleet.engine().epoch_stamp(&key, &path).unwrap_err();
    assert!(matches!(err, FleetError::Io { .. }), "{err}");
}

#[test]
fn a_copy_skips_the_lock_and_the_logs() {
    let newest = Some("OPTIONS-000012");
    assert!(skipped("LOCK", newest) && skipped("LOG", newest));
    assert!(skipped("LOG.old.1700000000", newest) && skipped("OPTIONS-000007", newest));
    assert!(!skipped("CURRENT", newest) && !skipped("000012.sst", newest));
    assert!(!skipped("OPTIONS-000012", newest));
    let names = ["OPTIONS-000007", "OPTIONS-000012", "OPTIONS-x", "CURRENT"].map(str::to_owned);
    assert_eq!(newest_options(&names), Some("OPTIONS-000012"));
    assert_eq!(newest_options(&[]), None);
}

struct MapEnv(HashMap<String, String>);

impl Env for MapEnv {
    fn var(&self, key: &str) -> Result<String, std::env::VarError> {
        self.0
            .get(key)
            .cloned()
            .ok_or(std::env::VarError::NotPresent)
    }
}

fn table(text: &str) -> toml::Table {
    text.parse().unwrap()
}

#[test]
fn the_config_reads_the_fleet_and_the_engine_keys() {
    let config = RocksDbFleetConfig::from_table(
        "rocksdb_fleet",
        table(
            r#"
            mode = "tenant"
            root = "data/tenants"
            max_resident_bytes = 2048
            ship_every_secs = 5
            shared_cache_bytes = 4096
            shared_write_buffer_bytes = 2048
            [engine]
            max_concurrent_calls = 3
            [ownership]
            owner = "host-a"
            "#,
        ),
    )
    .unwrap();
    assert_eq!(config.fleet.root, "data/tenants");
    assert_eq!(config.fleet.max_resident_bytes, 2048);
    assert_eq!(config.ship_every, Duration::from_secs(5));
    assert_eq!(config.shared_cache_bytes, 4096);
    assert_eq!(config.shared_write_buffer_bytes, 2048);
    assert_eq!(config.engine.max_concurrent_calls, 3);
    assert_eq!(config.fleet.ownership.unwrap().owner, "host-a");
    let engine = RocksDbFleetConfig::new(fleet_config(Path::new("x"))).engine();
    assert!(format!("{engine:?}").contains("shared_cache_bytes"));
    let config = RocksDbFleetConfig::new(fleet_config(Path::new("x")));
    assert_eq!(config.shared_cache_bytes, DEFAULT_SHARED_CACHE_BYTES);
    assert_eq!(
        config.shared_write_buffer_bytes,
        DEFAULT_SHARED_WRITE_BUFFER_BYTES
    );
    assert_eq!(engine.ship_mode().every(), Some(DEFAULT_SHIP_EVERY));
}

#[test]
fn the_config_refuses_bad_values() {
    let cases = [
        (
            "mode = \"tenant\"\nroot = \"r\"\n[engine]\npath = \"x\"",
            "engine.path",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nengine = 3",
            "engine must be a table",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\n[engine]\nbogus = 1",
            "engine",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nship_every_secs = \"x\"",
            "ship_every_secs",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nship_every_secs = 0",
            "ship_every_secs",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nshared_cache_bytes = -1",
            "shared_cache_bytes",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nshared_cache_bytes = 0",
            "shared_cache_bytes",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nshared_write_buffer_bytes = \"x\"",
            "shared_write_buffer_bytes",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nshared_write_buffer_bytes = 0",
            "shared_write_buffer_bytes",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nmax_resident_bytes = 4095\nshared_write_buffer_bytes = 4096",
            "max_resident_bytes",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nresident_bytes = 1024",
            "resident_bytes is gone",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\nship_every_secs = -1",
            "whole number of seconds",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\n[engine]\nblock_cache_bytes = 1024",
            "engine.block_cache_bytes",
        ),
        ("mode = \"tenant\"\nroot = \" \"", "root"),
        ("root = \"r\"", "fleet"),
        (
            "mode = \"tenant\"\nroot = \"r\"\n[engine]\naccess_mode = \"read_only\"",
            "engine.access_mode",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\n[engine]\nmax_concurrent_calls = 0",
            "engine.max_concurrent_calls",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\n[engine]\ncache = true",
            "engine.cache",
        ),
        (
            "mode = \"tenant\"\nroot = \"r\"\n[engine]\nlake = true",
            "engine.lake",
        ),
    ];
    for (text, needle) in cases {
        let err = RocksDbFleetConfig::from_table("rocksdb_fleet", table(text)).unwrap_err();
        assert!(err.to_string().contains(needle), "{text}: {err}");
    }
}

#[test]
fn variables_set_the_root_and_the_owner() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("autumn.toml"),
        "[rocksdb_fleet]\nmode = \"tenant\"\nroot = \"from-file\"\n",
    )
    .unwrap();
    let env = MapEnv(HashMap::from([
        (
            "AUTUMN_MANIFEST_DIR".to_owned(),
            dir.path().display().to_string(),
        ),
        (
            "AUTUMN_ROCKSDB_FLEET__ROOT".to_owned(),
            "from-env".to_owned(),
        ),
        (
            "AUTUMN_ROCKSDB_FLEET__OWNERSHIP__OWNER".to_owned(),
            "host-b".to_owned(),
        ),
    ]));
    let config = RocksDbFleetConfig::resolve_with_env("rocksdb_fleet", &env).unwrap();
    assert_eq!(config.fleet.root, "from-env");
    assert_eq!(config.fleet.ownership.unwrap().owner, "host-b");
}

#[test]
fn the_plugin_resolves_an_explicit_config() {
    let good = RocksDbFleetConfig::new(fleet_config(Path::new("data")));
    assert!(RocksDbFleetPlugin::resolve(&FleetSource::Explicit(Box::new(good.clone()))).is_ok());
    let mut bad = good;
    bad.shared_cache_bytes = 0;
    assert!(RocksDbFleetPlugin::resolve(&FleetSource::Explicit(Box::new(bad))).is_err());
    let plugin = RocksDbFleetPlugin::default()
        .config_section("tenants")
        .setup(|_| Ok(()));
    let text = format!("{plugin:?}");
    assert!(
        text.contains("tenants") && text.contains("setups: 1"),
        "{text}"
    );
    assert_eq!(plugin.name(), FLEET_PLUGIN_NAME);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_runtime_closes_every_database_at_shutdown() {
    let scratch = tempfile::tempdir().unwrap();
    let config = RocksDbFleetConfig::new(fleet_config(&scratch.path().join("fleet")));
    let state = AppState::for_test();
    let runtime = start(&state, &config, config.engine()).await.unwrap();
    let lease = FleetRocksDb::for_key(&state, "acme").await.unwrap();
    lease.put("k", "v").await.unwrap();
    let handle = (*lease).clone();
    assert_eq!(runtime.fleet.open_keys().len(), 1);
    drop(lease);
    runtime.shutdown().await;
    assert!(handle.is_closed());
}

#[tokio::test(flavor = "multi_thread")]
async fn ownership_needs_a_store() {
    let scratch = tempfile::tempdir().unwrap();
    let mut table = toml::Table::new();
    table.insert("mode".to_owned(), "tenant".into());
    table.insert(
        "root".to_owned(),
        scratch.path().display().to_string().into(),
    );
    let mut ownership = toml::Table::new();
    ownership.insert("owner".to_owned(), "host-a".into());
    table.insert("ownership".to_owned(), ownership.into());
    let config = RocksDbFleetConfig::new(toml::Value::Table(table).try_into().unwrap());
    let state = AppState::for_test();
    let err = start(&state, &config, config.engine()).await.err().unwrap();
    assert!(err.contains("ownership"), "{err}");
}

fn slot_config(root: &Path) -> DatabaseFleetConfig {
    let mut config = fleet_config(root);
    config.mode = FleetMode::Slot;
    config
}

/// Two tenants in one slot of `fleet`.
fn same_slot(fleet: &DatabaseFleet<RocksDbEngine>) -> (String, String) {
    let mut seen: HashMap<FleetDbKey, String> = HashMap::new();
    for n in 0..100_000 {
        let tenant = format!("t{n}");
        let key = fleet.key_for(&tenant).unwrap();
        if let Some(first) = seen.insert(key, tenant.clone()) {
            return (first, tenant);
        }
    }
    panic!("no two tenants share a slot");
}

#[test]
fn a_tenant_prefix_ends_with_ff() {
    assert_eq!(tenant_prefix("ab"), b"ab\xFF");
    assert_eq!(tenant_prefix("é"), b"\xC3\xA9\xFF");
}

#[tokio::test(flavor = "multi_thread")]
async fn open_databases_share_one_cache_and_report_their_memtables() {
    let scratch = tempfile::tempdir().unwrap();
    let engine = RocksDbEngine::new(RocksDbConfig::default())
        .shared_cache_bytes(4 * 1024 * 1024)
        .shared_write_buffer_bytes(2 * 1024 * 1024);
    let fleet =
        DatabaseFleet::with_engine(&fleet_config(&scratch.path().join("f")), engine).unwrap();
    let (a, b) = (key(&fleet, "acme"), key(&fleet, "beta"));
    let da = fleet.open(&a).await.unwrap();
    let db = fleet.open(&b).await.unwrap();
    for lease in [&da, &db] {
        let capacity = lease
            .handle()
            .with_db(|db| db.property_int_value("rocksdb.block-cache-capacity"))
            .await
            .unwrap();
        assert_eq!(capacity, Some(4 * 1024 * 1024));
    }
    da.handle()
        .put("big", vec![1_u8; 256 * 1024])
        .await
        .unwrap();
    let engine = fleet.engine();
    let (ra, rb) = (
        engine.resident_bytes(da.handle()),
        engine.resident_bytes(db.handle()),
    );
    assert!(ra >= 256 * 1024, "{ra}");
    assert!(ra > rb, "{ra} {rb}");
    // The value is the memtables at the end of the last call. The shared cache does not count.
    let memtables = da
        .handle()
        .with_db(|db| {
            let cf = db.cf_handle("default").unwrap();
            db.property_int_value_cf(cf, "rocksdb.size-all-mem-tables")
        })
        .await
        .unwrap()
        .unwrap();
    assert!(
        engine.resident_bytes(da.handle()) >= memtables,
        "{memtables}"
    );
    assert!(engine.memory().write_buffer_usage() >= 256 * 1024);
    // Small arena blocks keep idle memtables small.
    let options = walk(&fleet.path_of(&a))
        .into_iter()
        .find(|f| {
            f.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("OPTIONS-")
        })
        .unwrap();
    let text = std::fs::read_to_string(options).unwrap();
    assert!(text.contains("arena_block_size=65536"), "{text}");
    let handle = da.handle().clone();
    drop(da);
    fleet.close(&a).await;
    assert_eq!(engine.resident_bytes(&handle), 0);
    drop(db);
    fleet.close_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_engine_ignores_the_block_cache_of_the_template() {
    let scratch = tempfile::tempdir().unwrap();
    let template = RocksDbConfig {
        block_cache_bytes: Some(1024),
        ..RocksDbConfig::default()
    };
    let engine = RocksDbEngine::new(template).shared_cache_bytes(3 * 1024 * 1024);
    let fleet =
        DatabaseFleet::with_engine(&fleet_config(&scratch.path().join("f")), engine).unwrap();
    let lease = fleet.open(&key(&fleet, "acme")).await.unwrap();
    let capacity = lease
        .handle()
        .with_db(|db| db.property_int_value("rocksdb.block-cache-capacity"))
        .await
        .unwrap();
    assert_eq!(capacity, Some(3 * 1024 * 1024));
    drop(lease);
    fleet.close_all().await;
}

async fn runtime(config: DatabaseFleetConfig) -> (AppState, FleetRuntime) {
    let mut config = RocksDbFleetConfig::new(config);
    config.engine.column_families = vec!["events".to_owned()];
    let state = AppState::for_test();
    let runtime = start(&state, &config, config.engine()).await.unwrap();
    (state, runtime)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_fleet_does_not_scope_keys() {
    let scratch = tempfile::tempdir().unwrap();
    let (state, runtime) = runtime(fleet_config(&scratch.path().join("f"))).await;
    let db = FleetRocksDb::for_key(&state, "acme").await.unwrap();
    db.put("k", "v").await.unwrap();
    assert_eq!(
        db.lease.handle().get("k").await.unwrap(),
        Some(b"v".to_vec())
    );
    assert_eq!(db.key(), &runtime.fleet.key_for("acme").unwrap());
    assert_eq!(db.epoch(), None);
    let held = db.shard_lease();
    drop(held);
    assert!(format!("{db:?}").contains("FleetRocksDb"));
    drop(db);
    runtime.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slot_fleet_scopes_each_tenant_to_its_prefix() {
    let scratch = tempfile::tempdir().unwrap();
    let (state, runtime) = runtime(slot_config(&scratch.path().join("f"))).await;
    let (a, b) = same_slot(&runtime.fleet);
    let da = FleetRocksDb::for_key(&state, &a).await.unwrap();
    let db = FleetRocksDb::for_key(&state, &b).await.unwrap();
    assert_eq!(da.key(), db.key());
    da.put("k", "a").await.unwrap();
    assert_eq!(db.get("k").await.unwrap(), None);
    db.put("k", "b").await.unwrap();
    assert_eq!(da.get("k").await.unwrap(), Some(b"a".to_vec()));
    let raw = da.lease.handle().get(tenant_prefix(&a)).await.unwrap();
    assert_eq!(raw, None);
    let stored = [tenant_prefix(&a), b"k".to_vec()].concat();
    assert_eq!(
        da.lease.handle().get(stored).await.unwrap(),
        Some(b"a".to_vec())
    );
    let page = db.scan().fetch().await.unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].key, b"k");
    let err = FleetRocksDb::for_key(&state, "").await.unwrap_err();
    assert!(matches!(err, FleetError::NoRoutingKey { .. }), "{err}");
    drop((da, db));
    runtime.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_delete_removes_the_database_in_tenant_mode() {
    let scratch = tempfile::tempdir().unwrap();
    let (state, runtime) = runtime(fleet_config(&scratch.path().join("f"))).await;
    let db = FleetRocksDb::for_key(&state, "acme").await.unwrap();
    db.put("k", "v").await.unwrap();
    drop(db);
    let key = runtime.fleet.key_for("acme").unwrap();
    assert!(runtime.fleet.exists(&key));
    assert!(FleetRocksDb::delete_tenant(&state, "acme").await.unwrap());
    assert!(!runtime.fleet.exists(&key));
    assert!(!runtime.fleet.path_of(&key).exists());
    assert!(!FleetRocksDb::delete_tenant(&state, "acme").await.unwrap());
    runtime.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_delete_removes_only_the_tenant_keys_in_slot_mode() {
    let scratch = tempfile::tempdir().unwrap();
    let (state, runtime) = runtime(slot_config(&scratch.path().join("f"))).await;
    let (a, b) = same_slot(&runtime.fleet);
    for tenant in [&a, &b] {
        let db = FleetRocksDb::for_key(&state, tenant).await.unwrap();
        for key in [&b""[..], b"k", b"\xFF", b"\xFF\xFF"] {
            db.put(key, tenant.as_str()).await.unwrap();
            db.cf("events").put(key, tenant.as_str()).await.unwrap();
        }
    }
    assert!(FleetRocksDb::delete_tenant(&state, &a).await.unwrap());
    let da = FleetRocksDb::for_key(&state, &a).await.unwrap();
    assert!(da.scan().fetch().await.unwrap().entries.is_empty());
    assert!(
        da.cf("events")
            .scan()
            .fetch()
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let db = FleetRocksDb::for_key(&state, &b).await.unwrap();
    assert_eq!(db.scan().fetch().await.unwrap().entries.len(), 4);
    assert_eq!(
        db.cf("events").scan().fetch().await.unwrap().entries.len(),
        4
    );
    assert!(runtime.fleet.exists(da.key()));
    drop((da, db));
    assert!(!FleetRocksDb::delete_tenant(&state, &a).await.unwrap());
    let err = FleetRocksDb::delete_tenant(&state, "").await.unwrap_err();
    assert!(matches!(err, FleetError::NoRoutingKey { .. }), "{err}");
    runtime.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_delete_needs_a_fleet() {
    let state = AppState::for_test();
    let err = FleetRocksDb::delete_tenant(&state, "acme")
        .await
        .unwrap_err();
    assert!(matches!(err, FleetError::NoFleet { .. }), "{err}");
    let err = FleetRocksDb::for_key(&state, "acme").await.unwrap_err();
    assert!(matches!(err, FleetError::NoFleet { .. }), "{err}");
}

/// The file name end of a RocksDB data file. RocksDB writes it in lower case.
const SST: &str = ".sst";

/// The file name end of a RocksDB write-ahead log file.
const LOG: &str = ".log";

/// Every file under `dir`.
fn walk(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            out.extend(walk(&path));
        } else {
            out.push(path);
        }
    }
    out
}

/// The files of the manifest of `generation`: the file name and the holder.
fn manifest(replicas: &Path, generation: &str) -> Vec<(String, String)> {
    let path = walk(replicas)
        .into_iter()
        .find(|p| p.ends_with(format!("{generation}/manifest.json")))
        .unwrap();
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    manifest["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| {
            let path = f["path"].as_str().unwrap();
            let name = path.rsplit('/').next().unwrap().to_owned();
            (name, f["holder"].as_str().unwrap().to_owned())
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_generation_ships_only_the_new_files() {
    let scratch = tempfile::tempdir().unwrap();
    let fixture = Fixture {
        replicated: true,
        mode: FleetMode::Tenant,
    };
    let fleet = fixture
        .fleet(fleet_config(&scratch.path().join("fleet")))
        .await
        .unwrap();
    let key = key(&fleet, "acme");
    let db = fleet.open(&key).await.unwrap();
    for n in 0..64 {
        db.handle()
            .put(format!("bulk{n:04}"), vec![n; 4096])
            .await
            .unwrap();
    }
    let first = fleet.ship_now(&key).await.unwrap();
    let first_id = first.generation.clone().unwrap();
    db.handle().put("small", "x").await.unwrap();
    let second = fleet.ship_now(&key).await.unwrap();
    let second_id = second.generation.clone().unwrap();
    drop(db);
    fleet.close_all().await;

    let replicas = scratch.path().join("replicas");
    let old = manifest(&replicas, &first_id);
    let new = manifest(&replicas, &second_id);
    let old_ssts: Vec<&String> = old
        .iter()
        .map(|(n, _)| n)
        .filter(|n| n.ends_with(SST))
        .collect();
    assert!(!old_ssts.is_empty(), "{old:?}");
    for sst in &old_ssts {
        let holder = &new.iter().find(|(n, _)| n == *sst).unwrap().1;
        assert_eq!(holder, &first_id, "{sst} shipped again");
    }
    let shipped: Vec<&String> = new
        .iter()
        .filter(|(_, h)| *h == second_id)
        .map(|(n, _)| n)
        .collect();
    assert_eq!(shipped.len(), second.shipped, "{shipped:?}");
    assert!(shipped.iter().any(|n| n.ends_with(SST)), "{shipped:?}");
    for name in &shipped {
        let new_sst = name.ends_with(SST) && !old_ssts.contains(name);
        let metadata = name.starts_with("MANIFEST-")
            || name.starts_with("OPTIONS-")
            || name.as_str() == "CURRENT"
            || name.ends_with(LOG);
        assert!(new_sst || metadata, "{name} shipped again");
    }
    assert!(second.reused >= old_ssts.len(), "{second:?}");
    assert!(second.bytes * 4 < first.bytes, "{first:?} {second:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_delete_does_not_make_a_missing_slot_database() {
    let scratch = tempfile::tempdir().unwrap();
    let mut config = slot_config(&scratch.path().join("f"));
    config.create_on_demand = Some(false);
    let (state, runtime) = runtime(config).await;
    assert!(!FleetRocksDb::delete_tenant(&state, "acme").await.unwrap());
    let key = runtime.fleet.key_for("acme").unwrap();
    assert!(!runtime.fleet.exists(&key));
    runtime.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_extractor_scopes_to_the_shard_key_override() {
    let scratch = tempfile::tempdir().unwrap();
    let (state, runtime) = runtime(slot_config(&scratch.path().join("f"))).await;
    let (mut parts, ()) = http::Request::builder()
        .extension(autumn_web::sharding::ShardKeyOverride("acme".to_owned()))
        .body(())
        .unwrap()
        .into_parts();
    let db = <FleetRocksDb as axum::extract::FromRequestParts<AppState>>::from_request_parts(
        &mut parts, &state,
    )
    .await
    .unwrap();
    assert_eq!(db.key(), &runtime.fleet.key_for("acme").unwrap());
    db.put("k", "v").await.unwrap();
    let stored = [tenant_prefix("acme"), b"k".to_vec()].concat();
    assert_eq!(
        db.lease.handle().get(stored).await.unwrap(),
        Some(b"v".to_vec())
    );
    let (mut parts, ()) = http::Request::builder()
        .extension(autumn_web::sharding::ShardKeyOverride(String::new()))
        .body(())
        .unwrap()
        .into_parts();
    let err = <FleetRocksDb as axum::extract::FromRequestParts<AppState>>::from_request_parts(
        &mut parts, &state,
    )
    .await
    .unwrap_err();
    assert_eq!(err.status(), http::StatusCode::BAD_REQUEST);
    drop(db);
    runtime.shutdown().await;
}

/// Opens the slot database of `tenant` and closes it again.
async fn open_slot(fleet: &DatabaseFleet<RocksDbEngine>, tenant: &str) -> Result<(), FleetError> {
    let key = key(fleet, tenant);
    let db = fleet.open(&key).await?;
    drop(db);
    fleet.close(&key).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slot_database_without_the_layout_stamp_is_refused_if_it_has_keys() {
    let scratch = tempfile::tempdir().unwrap();
    let engine = RocksDbEngine::new(RocksDbConfig::default());
    let fleet =
        DatabaseFleet::with_engine(&slot_config(&scratch.path().join("f")), engine).unwrap();
    // An empty database of an older version gets the stamp.
    open_slot(&fleet, "acme").await.unwrap();
    let path = fleet.path_of(&key(&fleet, "acme"));
    let older = |raw_key: Option<&[u8]>| {
        let names = Database::list_cf(&Options::default(), &path).unwrap();
        let db = rocksdb::DB::open_cf(&Options::default(), &path, names).unwrap();
        db.delete_cf(db.cf_handle(FLEET_CF).unwrap(), LAYOUT_KEY)
            .unwrap();
        if let Some(raw_key) = raw_key {
            db.put(raw_key, b"old").unwrap();
        }
    };
    older(None);
    open_slot(&fleet, "acme").await.unwrap();
    // A database of an older version with keys does not open.
    older(Some(b"1\xFFraw"));
    let err = open_slot(&fleet, "acme").await.unwrap_err();
    assert!(matches!(err, FleetError::Unavailable { .. }), "{err}");
    assert!(err.to_string().contains("tenant prefix"), "{err}");
    // The new stamp lets the database open.
    let names = Database::list_cf(&Options::default(), &path).unwrap();
    let db = rocksdb::DB::open_cf(&Options::default(), &path, names).unwrap();
    db.put_cf(db.cf_handle(FLEET_CF).unwrap(), LAYOUT_KEY, SLOT_LAYOUT)
        .unwrap();
    drop(db);
    open_slot(&fleet, "acme").await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_database_needs_no_layout_stamp() {
    let scratch = tempfile::tempdir().unwrap();
    let engine = RocksDbEngine::new(RocksDbConfig::default());
    let fleet =
        DatabaseFleet::with_engine(&fleet_config(&scratch.path().join("f")), engine).unwrap();
    let key = key(&fleet, "acme");
    let db = fleet.open(&key).await.unwrap();
    db.handle().put("k", "v").await.unwrap();
    let layout = db
        .handle()
        .internal(|db| Ok(db.get_cf(db.cf_handle(FLEET_CF).unwrap(), LAYOUT_KEY)?))
        .await
        .unwrap();
    assert_eq!(layout, None);
    drop(db);
    fleet.close_all().await;
}

#[test]
fn the_readme_fleet_config_is_valid() {
    let readme = include_str!("../../README.md");
    let block = readme
        .split("```toml")
        .skip(1)
        .filter_map(|rest| rest.split("```").next())
        .find(|block| block.contains("[rocksdb_fleet]"))
        .unwrap();
    let mut root: toml::Table = block.parse().unwrap();
    let toml::Value::Table(section) = root.remove("rocksdb_fleet").unwrap() else {
        panic!("[rocksdb_fleet] is a table");
    };
    RocksDbFleetConfig::from_table("rocksdb_fleet", section).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_named_fleet_joins_the_shared_slot_ownership() {
    let scratch = tempfile::tempdir().unwrap();
    let mut table = toml::Table::new();
    table.insert("mode".to_owned(), "tenant".into());
    table.insert(
        "root".to_owned(),
        scratch.path().join("fleet").display().to_string().into(),
    );
    let mut ownership = toml::Table::new();
    ownership.insert("owner".to_owned(), "host-a".into());
    table.insert("ownership".to_owned(), ownership.into());
    let config = RocksDbFleetConfig::new(toml::Value::Table(table).try_into().unwrap());
    let state = AppState::for_test().with_pool(control_pool(scratch.path()));
    let runtime = start(&state, &config, config.engine()).await.unwrap();
    assert_eq!(runtime.fleet.display_name(), FLEET_NAME);
    let shared = autumn_web::fleet::shared_ownership(&state).expect("a shared ownership");
    let own = runtime.fleet.ownership().expect("the fleet has ownership");
    assert!(Arc::ptr_eq(&shared, own));
    runtime.shutdown().await;
}
