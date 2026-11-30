//! A RocksDB fleet in an Autumn test app: ownership, takeover and tenant scopes.

#![cfg(feature = "fleet")]
#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers panic on a broken setup"
)]

use std::collections::HashMap;
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use autumn_plugin_rocksdb::fleet::{FleetRocksDb, RocksDbEngine};
use autumn_plugin_rocksdb::{RocksDbConfig, RocksDbResultExt as _};
use autumn_web::config::{AutumnConfig, DatabaseConfig, DatabaseFleetConfig};
use autumn_web::db::fleet::DatabaseFleet;
use autumn_web::db::fleet_ownership::{FleetOwnership, OwnerId, SlotRange, SqlSlotOwnership};
use autumn_web::db::fleet_replication::FleetReplication;
use autumn_web::db::fleet_tombstones::FleetTombstones;
use autumn_web::db::{RuntimeConnection, create_pool};
use autumn_web::fleet_layout::{FleetDbKey, FleetMode};
use autumn_web::prelude::*;
use autumn_web::reexports::diesel_async::pooled_connection::deadpool::Pool;
use autumn_web::replication::{FileDestination, ReplicaDestination, ReplicationSettings};
use autumn_web::test::{TestApp, TestClient};
use autumn_web::time::{ClockSource, TickingClock};

/// The lease of the test. Only the store clock moves past it.
const TTL: Duration = Duration::from_mins(1);

/// Adds one value. The key is the count of values, so a scan reads them in write order.
#[post("/values/{value}")]
async fn add(db: FleetRocksDb, Path(value): Path<String>) -> AutumnResult<String> {
    let count = db.scan().fetch().await.or_http()?.entries.len();
    db.put(format!("v{count:06}"), &value).await.or_http()?;
    Ok(value)
}

/// Every value of the tenant, in write order.
#[get("/values")]
async fn values(db: FleetRocksDb) -> AutumnResult<Json<Vec<String>>> {
    let page = db.scan().fetch().await.or_http()?;
    Ok(Json(
        page.entries
            .into_iter()
            .map(|e| String::from_utf8_lossy(&e.value).into_owned())
            .collect(),
    ))
}

fn header_tenancy() -> AutumnConfig {
    let mut config = AutumnConfig::default();
    config.profile = Some("test".into());
    config.security.csrf.enabled = false;
    config.tenancy.enabled = true;
    config.tenancy.source = "header".to_owned();
    config.tenancy.header_trust = Some(autumn_web::config::TenantHeaderTrust::AnyClient);
    config.tenancy.header_name = "x-tenant-id".to_owned();
    config
}

fn control_pool(dir: &FsPath) -> Pool<RuntimeConnection> {
    create_pool(&DatabaseConfig {
        url: Some(format!("sqlite://{}", dir.join("control.db").display())),
        ..Default::default()
    })
    .unwrap()
    .unwrap()
}

fn fleet_config(root: &FsPath, mode: FleetMode, restore_missing: bool) -> DatabaseFleetConfig {
    let mut table = toml::Table::new();
    table.insert(
        "mode".to_owned(),
        toml::Value::String(match mode {
            FleetMode::Slot => "slot".to_owned(),
            _ => "tenant".to_owned(),
        }),
    );
    table.insert("root".to_owned(), root.display().to_string().into());
    table.insert("create_on_demand".to_owned(), true.into());
    table.insert("restore_missing".to_owned(), restore_missing.into());
    toml::Value::Table(table).try_into().unwrap()
}

fn fleet(root: &FsPath, mode: FleetMode, restore_missing: bool) -> DatabaseFleet<RocksDbEngine> {
    let engine = RocksDbEngine::new(RocksDbConfig::default()).ship_every(Duration::from_hours(1));
    DatabaseFleet::with_engine(&fleet_config(root, mode, restore_missing), engine).unwrap()
}

fn app(fleet: &DatabaseFleet<RocksDbEngine>) -> TestClient {
    let installed = fleet.clone();
    TestApp::new()
        .config(header_tenancy())
        .routes(routes![add, values])
        .state_initializer(move |state| state.insert_extension(installed))
        .build()
}

async fn ownership(
    dir: &FsPath,
    owner: &str,
    ranges: Vec<SlotRange>,
    clock: &TickingClock,
) -> Arc<FleetOwnership> {
    let clock: Arc<dyn ClockSource> = Arc::new(clock.clone());
    let store = SqlSlotOwnership::new(control_pool(dir), clock);
    store.ensure_schema().await.unwrap();
    Arc::new(
        FleetOwnership::new(Arc::new(store), OwnerId::new(owner).unwrap(), ranges, TTL).unwrap(),
    )
}

async fn post(client: &TestClient, tenant: &str, value: &str) {
    client
        .post(&format!("/values/{value}"))
        .header("x-tenant-id", tenant)
        .send()
        .await
        .assert_status(200);
}

async fn read(client: &TestClient, tenant: &str) -> Vec<String> {
    client
        .get("/values")
        .header("x-tenant-id", tenant)
        .send()
        .await
        .json()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_that_does_not_own_the_slot_gives_421() {
    let tmp = tempfile::tempdir().unwrap();
    let clock = TickingClock::starting_at(
        autumn_web::time::Timestamp::from_millisecond(1_000_000).unwrap(),
    );
    for mode in [FleetMode::Tenant, FleetMode::Slot] {
        let fleet = fleet(&tmp.path().join(format!("{mode:?}")), mode, false);
        let slot = fleet.key_for("acme").unwrap().routing_slot();
        let other = if slot == 0 { 1 } else { slot - 1 };
        let owned = ownership(
            tmp.path(),
            &format!("host-{mode:?}"),
            vec![SlotRange::new(other, other).unwrap()],
            &clock,
        )
        .await;
        fleet.start_ownership(owned).await.unwrap();
        let client = app(&fleet);
        let response = client
            .get("/values")
            .header("x-tenant-id", "acme")
            .send()
            .await;
        response.assert_status(421);
        assert!(
            fleet.open_keys().is_empty(),
            "{mode:?}: a non-owner opened a database"
        );
        client.get("/values").send().await.assert_status(400);
        fleet.close_all().await;
        assert!(fleet.release_ownership().await);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tenants_in_one_slot_do_not_see_each_other() {
    let tmp = tempfile::tempdir().unwrap();
    let fleet = fleet(&tmp.path().join("fleet"), FleetMode::Slot, false);
    let mut seen: HashMap<FleetDbKey, String> = HashMap::new();
    let (a, b) = (0..100_000)
        .map(|n| format!("t{n}"))
        .find_map(|tenant| {
            let key = fleet.key_for(&tenant).unwrap();
            seen.insert(key, tenant.clone())
                .map(|first| (first, tenant))
        })
        .expect("two tenants share a slot");
    let client = app(&fleet);
    post(&client, &a, "a1").await;
    post(&client, &a, "a2").await;
    post(&client, &b, "b1").await;
    assert_eq!(read(&client, &a).await, ["a1", "a2"]);
    assert_eq!(read(&client, &b).await, ["b1"]);
    assert_eq!(fleet.open_keys().len(), 1);
    fleet.close_all().await;
}

/// A host on its own volume. It shares the control database and the replica directory.
struct Host {
    fleet: DatabaseFleet<RocksDbEngine>,
    ownership: Arc<FleetOwnership>,
    client: TestClient,
}

async fn host(
    dir: &FsPath,
    volume: &str,
    owner: &str,
    clock: &TickingClock,
    mode: FleetMode,
) -> Host {
    let fleet = fleet(&dir.join(volume), mode, true);
    let shared: Arc<dyn ClockSource> = Arc::new(clock.clone());
    let destination: Arc<dyn ReplicaDestination> =
        Arc::new(FileDestination::new(dir.join("replicas")).unwrap());
    let replication = Arc::new(
        FleetReplication::new(
            destination,
            ReplicationSettings {
                database_path: PathBuf::new(),
                root: "app/test".to_owned(),
                sync_interval: Duration::from_secs(1),
                snapshot_interval: Duration::from_hours(1),
                max_wal_bytes: 4 * 1024 * 1024,
                retention: Duration::from_hours(1),
                verify_interval: None,
            },
            Duration::from_secs(30),
            true,
            Arc::clone(&shared),
        )
        .with_tombstones(Arc::new(FleetTombstones::new(control_pool(dir), shared))),
    );
    assert!(fleet.install_replication(replication).is_ok());
    let ownership = ownership(dir, owner, vec![SlotRange::ALL], clock).await;
    fleet.start_ownership(Arc::clone(&ownership)).await.unwrap();
    let client = app(&fleet);
    Host {
        fleet,
        ownership,
        client,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_takeover_restores_from_generations_with_no_volume() {
    for mode in [FleetMode::Tenant, FleetMode::Slot] {
        let tmp = tempfile::tempdir().unwrap();
        let clock = TickingClock::starting_at(
            autumn_web::time::Timestamp::from_millisecond(1_000_000).unwrap(),
        );

        // Host A serves the tenant and ships a generation.
        let a = host(tmp.path(), "vol-a", "host-a", &clock, mode).await;
        let key = a.fleet.key_for("acme").unwrap();
        post(&a.client, "acme", "plan").await;
        post(&a.client, "acme", "ship").await;
        let shipped = a.fleet.ship_now(&key).await.unwrap();
        assert!(
            shipped.generation.is_some() && shipped.shipped > 0,
            "{shipped:?}"
        );
        // A write after the last generation is inside the RPO. A crash loses it.
        post(&a.client, "acme", "unshipped").await;

        // Host A stops renewing. Its lease lapses at the store.
        clock.advance(TTL + Duration::from_secs(1));

        // Host B starts on an empty volume and takes the slot.
        assert!(!tmp.path().join("vol-b").exists());
        let b = host(tmp.path(), "vol-b", "host-b", &clock, mode).await;
        assert!(b.ownership.epoch_for(key.routing_slot()).is_some());
        assert_eq!(read(&b.client, "acme").await, ["plan", "ship"], "{mode:?}");

        // B writes and ships. Old SST files are not shipped again.
        post(&b.client, "acme", "takeover").await;
        let report = b.fleet.ship_now(&key).await.unwrap();
        assert!(report.reused >= 1 && report.shipped >= 1, "{report:?}");

        // A comes back with its old lease. Its ships are refused.
        let refused = a.fleet.ship_now(&key).await;
        assert!(refused.is_err(), "{refused:?}");

        // A third host, also with no volume, reads B's data.
        b.fleet.close_all().await;
        assert!(b.fleet.release_ownership().await);
        let c = host(tmp.path(), "vol-c", "host-c", &clock, mode).await;
        assert_eq!(
            read(&c.client, "acme").await,
            ["plan", "ship", "takeover"],
            "{mode:?}"
        );
        c.fleet.close_all().await;
        a.fleet.close_all().await;
    }
}
