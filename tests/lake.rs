//! `RocksLakeSink` under a real `FleetLake`: a `SQLite` fleet ships to a local replica directory.
//!
//! The tests cover the `LakeSink` contract of Autumn: `has` and `keep` skip unchanged members,
//! `finish` drops deleted members, core refuses a misplaced replica, and slot fleets load.

#![cfg(feature = "lake")]
#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers panic on a broken setup"
)]

use std::collections::BTreeMap;
use std::path::Path as FsPath;
use std::sync::Arc;
use std::time::Duration;

use autumn_plugin_rocksdb::lake::{self, LakeRow, RocksLake, RocksLakeSink};
use autumn_plugin_rocksdb::{RocksDb, RocksDbConfig};
use autumn_web::config::DatabaseFleetConfig;
use autumn_web::db::fleet::DatabaseFleet;
use autumn_web::db::fleet_lake::{FleetLake, LakeError, LakeLoad, LakeValue, SkipReason};
use autumn_web::db::fleet_replication::FleetReplication;
use autumn_web::db::fleet_tombstones::{MARKER_OBJECT, Marker};
use autumn_web::fleet_layout::{FleetDbKey, FleetMode};
use autumn_web::migrate::{EmbeddedMigrations, embed_migrations};
use autumn_web::reexports::{diesel, diesel_async, diesel_migrations};
use autumn_web::replication::{FileDestination, ReplicaDestination, ReplicationSettings};
use diesel_async::RunQueryDsl as _;

const MIGRATIONS: EmbeddedMigrations = embed_migrations!("tests/fixtures/lake_migrations");

const BASE: &str = "app/test";
const CF: &str = "lake";

struct Host {
    _tmp: tempfile::TempDir,
    fleet: DatabaseFleet,
    _replication: Arc<FleetReplication>,
    replicas: Arc<FileDestination>,
    lake: FleetLake,
    db: RocksDb,
}

fn fleet(dir: &FsPath, mode: FleetMode) -> DatabaseFleet {
    DatabaseFleet::builder(DatabaseFleetConfig {
        mode,
        root: dir.join("fleet").display().to_string(),
        path: None,
        max_open: 4,
        max_resident_bytes: 0,
        pool_size: 2,
        create_on_demand: Some(true),
        idle_close_secs: 0,
        restore_missing: false,
        ownership: None,
        replica_retention_after_delete: Duration::ZERO,
        restore_check_sample: 0,
        replication_workers: 4,
        replica_key: None,
        min_residency: Duration::from_secs(2),
        max_open_policy: autumn_web::config::FleetMaxOpenPolicy::Soft,
        mmap_size: 0,
        cache_size_kib: 0,
    })
    .migrations("app", MIGRATIONS)
    .build()
    .expect("fleet builds")
}

fn replicate(fleet: &DatabaseFleet, replicas: &FsPath) -> Arc<FleetReplication> {
    let destination: Arc<dyn ReplicaDestination> =
        Arc::new(FileDestination::new(replicas).unwrap());
    let replication = Arc::new(FleetReplication::new(
        destination,
        ReplicationSettings {
            database_path: std::path::PathBuf::new(),
            root: BASE.to_owned(),
            sync_interval: Duration::from_secs(1),
            snapshot_interval: Duration::from_hours(1),
            max_wal_bytes: 4 * 1024 * 1024,
            retention: Duration::from_hours(24),
            verify_interval: None,
        },
        Duration::from_secs(30),
        false,
        Arc::new(autumn_web::time::SystemClock),
    ));
    assert!(fleet.install_replication(Arc::clone(&replication)).is_ok());
    replication
}

async fn host(mode: FleetMode) -> Host {
    let tmp = tempfile::tempdir().unwrap();
    let fleet = fleet(tmp.path(), mode);
    let replica_dir = tmp.path().join("replicas");
    let replication = replicate(&fleet, &replica_dir);
    let scratch = tmp.path().join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let lake = replication.lake().markers_only().with_scratch_dir(&scratch);
    let mut config = RocksDbConfig::default();
    config.path = tmp.path().join("lake").display().to_string();
    config.column_families = vec![CF.into()];
    config.lake = true;
    let db = RocksDb::open(config).await.unwrap();
    Host {
        replicas: Arc::new(FileDestination::new(&replica_dir).unwrap()),
        _tmp: tmp,
        fleet,
        _replication: replication,
        lake,
        db,
    }
}

impl Host {
    /// Writes the notes, then closes each database so that its replica holds each commit.
    async fn notes(&self, notes: &[(&str, &str)]) {
        let mut keys = Vec::new();
        for (tenant, body) in notes {
            let key = self.fleet.key_for(tenant).unwrap();
            let database = self.fleet.open(&key).await.unwrap();
            let mut conn = database.handle().get().await.unwrap();
            diesel::sql_query("INSERT INTO notes (body, tenant_id) VALUES (?, ?)")
                .bind::<diesel::sql_types::Text, _>(*body)
                .bind::<diesel::sql_types::Text, _>(*tenant)
                .execute(&mut conn)
                .await
                .unwrap();
            if !keys.contains(&key) {
                keys.push(key);
            }
        }
        for key in &keys {
            self.fleet.close(key).await;
        }
    }

    async fn load_with(&self, lake: &FleetLake) -> Result<LakeLoad<RocksLake>, LakeError> {
        lake.load(RocksLakeSink::open(&self.db, CF).await.unwrap())
            .await
    }

    async fn load(&self) -> LakeLoad<RocksLake> {
        self.load_with(&self.lake).await.unwrap()
    }

    /// The notes bodies of each member, from the lake.
    async fn bodies(&self) -> BTreeMap<String, Vec<String>> {
        let mut bodies: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut scan = self.db.cf(CF).scan().prefix(lake::table_prefix("notes"));
        loop {
            let page = scan.fetch().await.unwrap();
            for entry in &page.entries {
                let row = LakeRow::decode(entry).unwrap();
                let LakeValue::Text(body) = &row.values["body"] else {
                    panic!("a body is text");
                };
                bodies.entry(row.member).or_default().push(body.clone());
            }
            let Some(next) = page.next else { break };
            scan = self
                .db
                .cf(CF)
                .scan()
                .prefix(lake::table_prefix("notes"))
                .after(next);
        }
        bodies
    }

    async fn held(&self) -> Vec<String> {
        lake::catalog(&self.db, CF)
            .await
            .unwrap()
            .into_iter()
            .map(|manifest| manifest.member)
            .collect()
    }
}

fn bodies(entries: &[(&str, &[&str])]) -> BTreeMap<String, Vec<String>> {
    entries
        .iter()
        .map(|(member, bodies)| {
            (
                (*member).to_owned(),
                bodies.iter().map(|body| (*body).to_owned()).collect(),
            )
        })
        .collect()
}

const THREE: [(&str, &str); 6] = [
    ("acme", "plan"),
    ("globex", "launch"),
    ("acme", "ship"),
    ("initech", "audit"),
    ("initech", "bill"),
    ("initech", "close"),
];

#[tokio::test]
async fn a_second_load_restores_only_changed_tenants() {
    let host = host(FleetMode::Tenant).await;
    host.notes(&THREE).await;

    let first = host.load().await;
    assert_eq!(
        first.lake.added,
        ["tenant:acme", "tenant:globex", "tenant:initech"]
    );
    assert!(first.members.iter().all(|member| member.restored));
    assert!(first.skipped.is_empty(), "{:?}", first.skipped);
    assert_eq!(
        host.bodies().await,
        bodies(&[
            ("tenant:acme", &["plan", "ship"]),
            ("tenant:globex", &["launch"]),
            ("tenant:initech", &["audit", "bill", "close"]),
        ])
    );
    let manifests = lake::catalog(&host.db, CF).await.unwrap();
    assert_eq!(manifests.len(), 3);
    assert_eq!(manifests[2].tables["notes"], 3);
    assert_eq!(manifests[0].generation, first.members[0].generation);

    host.notes(&[("acme", "review")]).await;
    let second = host.load().await;
    assert_eq!(second.lake.added, ["tenant:acme"]);
    assert_eq!(second.lake.kept, ["tenant:globex", "tenant:initech"]);
    assert!(second.lake.dropped.is_empty());
    let restored: Vec<(String, bool)> = second
        .members
        .iter()
        .map(|member| (member.key.name(), member.restored))
        .collect();
    assert_eq!(
        restored,
        [
            ("tenant:acme".to_owned(), true),
            ("tenant:globex".to_owned(), false),
            ("tenant:initech".to_owned(), false),
        ]
    );
    assert_eq!(
        host.bodies().await["tenant:acme"],
        ["plan", "ship", "review"]
    );

    let third = host.load().await;
    assert!(third.lake.added.is_empty());
    assert_eq!(third.lake.kept.len(), 3);
}

#[tokio::test]
async fn a_deleted_tenant_leaves_the_lake() {
    let host = host(FleetMode::Tenant).await;
    host.notes(&THREE).await;
    host.load().await;

    // A tombstone marker newer than the generation of globex.
    let now = autumn_web::time::ambient_now().as_millisecond() + 1;
    let marker = Marker {
        deleted_at_ms: now,
        purge_after_ms: now + 3_600_000,
    };
    host.replicas
        .put(
            &format!("{BASE}/fleet/tenant/globex/{MARKER_OBJECT}"),
            &serde_json::to_vec(&marker).unwrap(),
        )
        .unwrap();
    // A purge of initech: its replica is gone.
    for key in host
        .replicas
        .list(&format!("{BASE}/fleet/tenant/initech/"))
        .unwrap()
    {
        host.replicas.delete(&key).unwrap();
    }

    let load = host.load().await;
    assert!(load.lake.added.is_empty());
    assert_eq!(load.lake.kept, ["tenant:acme"]);
    assert_eq!(load.lake.dropped, ["tenant:globex", "tenant:initech"]);
    assert!(
        load.skipped
            .iter()
            .any(|skip| skip.name == "globex" && skip.reason == SkipReason::Deleted)
    );
    assert_eq!(
        host.bodies().await,
        bodies(&[("tenant:acme", &["plan", "ship"])])
    );
    assert_eq!(host.held().await, ["tenant:acme"]);
}

#[tokio::test]
async fn core_refuses_a_misplaced_replica_and_the_lake_skips_it() {
    let host = host(FleetMode::Tenant).await;
    host.notes(&THREE).await;
    // Copy the replica of acme under the root of hooli.
    let source = format!("{BASE}/fleet/tenant/acme/");
    for key in host.replicas.list(&source).unwrap() {
        let body = host.replicas.get(&key).unwrap();
        let target = format!("{BASE}/fleet/tenant/hooli/{}", &key[source.len()..]);
        host.replicas.put(&target, &body).unwrap();
    }

    let error = host.load_with(&host.lake).await.unwrap_err();
    assert!(
        matches!(error, LakeError::Misplaced { ref tenant, .. } if tenant == "hooli"),
        "{error}"
    );
    // Each `add` commits at once. The members before `hooli`, in key order, stay.
    assert_eq!(host.held().await, ["tenant:acme", "tenant:globex"]);

    let load = host
        .load_with(&host.lake.clone().skip_failed_tenants())
        .await
        .unwrap();
    assert_eq!(load.skipped.len(), 1);
    assert_eq!(load.skipped[0].name, "hooli");
    assert_eq!(load.lake.kept, ["tenant:acme", "tenant:globex"]);
    assert_eq!(load.lake.added, ["tenant:initech"]);
    assert_eq!(
        host.held().await,
        ["tenant:acme", "tenant:globex", "tenant:initech"]
    );
}

#[tokio::test]
async fn a_slot_fleet_loads_each_slot_database() {
    let host = host(FleetMode::Slot).await;
    host.notes(&THREE).await;

    let load = host.load().await;
    assert!(load.skipped.is_empty(), "{:?}", load.skipped);
    assert!(!load.lake.added.is_empty());
    assert!(
        load.members
            .iter()
            .all(|member| matches!(member.key, FleetDbKey::Slot(_)))
    );
    let bodies = host.bodies().await;
    assert!(bodies.keys().all(|member| member.starts_with("slot:")));
    assert_eq!(bodies.values().map(Vec::len).sum::<usize>(), 6);

    let again = host.load().await;
    assert!(again.lake.added.is_empty());
    assert_eq!(again.lake.kept, load.lake.added);
}
