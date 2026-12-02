#![allow(
    clippy::significant_drop_tightening,
    reason = "`finish` consumes the sink, so it holds its slot to the end on purpose"
)]

use std::path::{Path, PathBuf};

use autumn_web::db::fleet_lake::{LakeError, LakeGeneration, LakeSink as _, LakeValue};
use autumn_web::fleet_layout::{FleetDbKey, TenantDbId};
use autumn_web::reexports::diesel;
use autumn_web::time::Timestamp;
use diesel::Connection as _;
use diesel::connection::SimpleConnection as _;

use super::*;
use crate::config::{AccessMode, RocksDbConfig};

const CF: &str = "lake";

fn config() -> RocksDbConfig {
    RocksDbConfig {
        column_families: vec![CF.into(), "other".into()],
        lake: true,
        ..RocksDbConfig::default()
    }
}

async fn db() -> RocksDb {
    RocksDb::open(config()).await.unwrap()
}

fn tenant(id: &str) -> FleetDbKey {
    FleetDbKey::Tenant {
        id: TenantDbId::parse(id).unwrap(),
        slot: 0,
    }
}

fn generation(id: &str) -> LakeGeneration {
    LakeGeneration {
        id: id.to_owned(),
        segment: Some((1, 7)),
        effective: Timestamp::from_millisecond(1_700_000_000_000).unwrap(),
    }
}

/// Makes a `SQLite` file with `sql`.
fn sqlite(dir: &Path, name: &str, sql: &str) -> PathBuf {
    let path = dir.join(name);
    let mut conn = diesel::SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    conn.batch_execute(sql).unwrap();
    path
}

/// A tenant file with `n` notes.
fn notes(dir: &Path, name: &str, n: usize) -> PathBuf {
    let rows = (0..n)
        .map(|i| format!("INSERT INTO notes (body) VALUES ('note {i}');"))
        .collect::<Vec<_>>()
        .concat();
    sqlite(
        dir,
        name,
        &format!(
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL);\
             CREATE TABLE _autumn_fleet_identity (id INTEGER PRIMARY KEY, name TEXT);\
             INSERT INTO _autumn_fleet_identity VALUES (1, 'x');{rows}"
        ),
    )
}

/// Every row of the lake in `cf`, in key order.
async fn rows(db: &RocksDb, cf: &str) -> Vec<LakeRow> {
    let page = db.cf(cf).scan().fetch().await.unwrap();
    page.entries
        .iter()
        .map(|entry| LakeRow::decode(entry).unwrap())
        .collect()
}

fn members(rows: &[LakeRow]) -> Vec<(String, String, u64)> {
    rows.iter()
        .map(|row| (row.table.clone(), row.member.clone(), row.row))
        .collect()
}

fn ingest_error(error: LakeError) -> (String, String) {
    match error {
        LakeError::Ingest { tenant, detail } => (tenant, detail),
        other => panic!("not an ingest error: {other:?}"),
    }
}

#[tokio::test]
async fn open_refuses_a_column_family_that_the_user_api_refuses() {
    let db = db().await;
    assert!(matches!(
        RocksLakeSink::open(&db, "autumn_lake").await,
        Err(RocksDbError::ReservedColumnFamily { .. })
    ));
    assert!(matches!(
        RocksLakeSink::open(&db, "missing").await,
        Err(RocksDbError::UnknownColumnFamily { .. })
    ));
    assert!(matches!(
        catalog(&db, "missing").await,
        Err(RocksDbError::UnknownColumnFamily { .. })
    ));
}

#[tokio::test]
async fn open_refuses_a_database_without_the_catalog() {
    let db = RocksDb::open(RocksDbConfig {
        lake: false,
        ..config()
    })
    .await
    .unwrap();
    assert!(matches!(
        RocksLakeSink::open(&db, CF).await,
        Err(RocksDbError::NotSupported { .. })
    ));
    assert!(matches!(
        catalog(&db, CF).await,
        Err(RocksDbError::NotSupported { .. })
    ));
}

#[tokio::test]
async fn open_refuses_a_read_only_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db").display().to_string();
    let writable = RocksDb::open(RocksDbConfig {
        path: path.clone(),
        ..config()
    })
    .await
    .unwrap();
    writable.close().await;
    let db = RocksDb::open(RocksDbConfig {
        path,
        access_mode: AccessMode::ReadOnly,
        ..config()
    })
    .await
    .unwrap();
    assert!(matches!(
        RocksLakeSink::open(&db, CF).await,
        Err(RocksDbError::ReadOnly)
    ));
    assert!(catalog(&db, CF).await.unwrap().is_empty(), "a read is fine");
}

#[cfg(feature = "fleet")]
#[tokio::test]
async fn open_refuses_a_tenant_scope() {
    let db = db().await.scoped(b"acme\xFF".to_vec());
    assert!(matches!(
        RocksLakeSink::open(&db, CF).await,
        Err(RocksDbError::NotSupported { .. })
    ));
}

#[tokio::test]
async fn open_waits_for_a_call_slot_with_the_deadline() {
    let db = RocksDb::open(RocksDbConfig {
        max_concurrent_calls: 1,
        timeout_ms: 50,
        ..config()
    })
    .await
    .unwrap();
    let first = RocksLakeSink::open(&db, CF).await.unwrap();
    assert!(matches!(
        RocksLakeSink::open(&db, CF).await,
        Err(RocksDbError::Timeout { .. })
    ));
    assert!(
        matches!(db.get("k").await, Err(RocksDbError::Timeout { .. })),
        "the sink holds the slot"
    );
    drop(first);
    assert_eq!(db.get("k").await.unwrap(), None);
}

#[tokio::test]
async fn add_copies_each_app_table_with_its_storage_classes() {
    let dir = tempfile::tempdir().unwrap();
    let file = sqlite(
        dir.path(),
        "acme.db",
        "CREATE TABLE kinds (id INTEGER PRIMARY KEY, i, r, t, b, n, big);\
         INSERT INTO kinds VALUES (1, -5, 2.0, 'a' || char(9) || 'b' || char(0) || 'c', \
                                  X'00FF', NULL, 1e999);\
         INSERT INTO kinds VALUES (2, 9223372036854775807, -0.5, 'héllo ''q''', X'', NULL, -1e999);\
         CREATE TABLE \"we\"\"ird\" (k TEXT PRIMARY KEY, v INT) WITHOUT ROWID;\
         INSERT INTO \"we\"\"ird\" VALUES ('b', 2), ('a', 1);\
         CREATE TABLE _autumn_fleet_identity (id INTEGER PRIMARY KEY, name TEXT);\
         INSERT INTO _autumn_fleet_identity VALUES (1, 'tenant:acme');\
         CREATE TABLE __diesel_schema_migrations (version TEXT);\
         INSERT INTO __diesel_schema_migrations VALUES ('1');\
         CREATE VIEW kind_view AS SELECT * FROM kinds;",
    );
    let db = db().await;
    let mut sink = RocksLakeSink::open(&db, CF).await.unwrap();
    sink.ingest(&tenant("acme"), &generation("g1"), &file)
        .unwrap();
    let lake = sink.finish().unwrap();
    assert_eq!(lake.added, ["tenant:acme"]);
    assert!(lake.kept.is_empty() && lake.dropped.is_empty());
    assert_eq!(lake.column_family, CF);

    let rows = rows(&db, CF).await;
    assert_eq!(
        members(&rows),
        [
            ("kinds".to_owned(), "tenant:acme".to_owned(), 0),
            ("kinds".to_owned(), "tenant:acme".to_owned(), 1),
            ("we\"ird".to_owned(), "tenant:acme".to_owned(), 0),
            ("we\"ird".to_owned(), "tenant:acme".to_owned(), 1),
        ]
    );
    let first = &rows[0].values;
    assert_eq!(first["id"], LakeValue::Integer(1));
    assert_eq!(first["i"], LakeValue::Integer(-5));
    assert_eq!(first["r"], LakeValue::Real(2.0));
    assert_eq!(first["t"], LakeValue::Text("a\tb\0c".to_owned()));
    assert_eq!(first["b"], LakeValue::Blob(vec![0, 0xFF]));
    assert_eq!(first["n"], LakeValue::Null);
    assert_eq!(first["big"], LakeValue::Real(f64::INFINITY));
    let second = &rows[1].values;
    assert_eq!(second["i"], LakeValue::Integer(i64::MAX));
    assert_eq!(second["r"], LakeValue::Real(-0.5));
    assert_eq!(second["t"], LakeValue::Text("héllo 'q'".to_owned()));
    assert_eq!(second["b"], LakeValue::Blob(Vec::new()));
    assert_eq!(second["big"], LakeValue::Real(f64::NEG_INFINITY));
    // A table without a rowid scans in key order.
    assert_eq!(rows[2].values["k"], LakeValue::Text("a".to_owned()));

    let manifests = catalog(&db, CF).await.unwrap();
    assert_eq!(manifests.len(), 1);
    assert_eq!(manifests[0].member, "tenant:acme");
    assert_eq!(manifests[0].generation, generation("g1"));
    assert_eq!(
        manifests[0].tables,
        BTreeMap::from([("kinds".to_owned(), 2), ("we\"ird".to_owned(), 2)])
    );
    assert_eq!(manifests[0].filter, None);
}

#[tokio::test]
async fn a_slot_member_is_named_by_its_slot() {
    let dir = tempfile::tempdir().unwrap();
    let db = db().await;
    let mut sink = RocksLakeSink::open(&db, CF).await.unwrap();
    let slot = FleetDbKey::slot(12).unwrap();
    sink.ingest(&slot, &generation("g"), &notes(dir.path(), "s.db", 2))
        .unwrap();
    sink.finish().unwrap();
    let rows = rows(&db, CF).await;
    assert!(rows.iter().all(|row| row.member == "slot:00012"));
    assert_eq!(rows.len(), 2);
    const { assert!(RocksLakeSink::TAKES_SLOTS) };
}

#[tokio::test]
async fn a_table_filter_copies_only_its_tables() {
    let dir = tempfile::tempdir().unwrap();
    let file = sqlite(
        dir.path(),
        "a.db",
        "CREATE TABLE notes (body TEXT); INSERT INTO notes VALUES ('x');\
         CREATE TABLE audit (body TEXT); INSERT INTO audit VALUES ('y');",
    );
    let db = db().await;
    let mut sink = RocksLakeSink::open(&db, CF)
        .await
        .unwrap()
        .with_tables(["NOTES"]);
    sink.ingest(&tenant("a"), &generation("g"), &file).unwrap();
    sink.finish().unwrap();
    let rows = rows(&db, CF).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].table, "notes");
    let manifest = &catalog(&db, CF).await.unwrap()[0];
    assert_eq!(manifest.filter, Some(vec!["NOTES".to_owned()]));
}

#[tokio::test]
async fn a_new_add_replaces_the_rows_of_the_member_only() {
    let dir = tempfile::tempdir().unwrap();
    let db = db().await;
    let mut sink = RocksLakeSink::open(&db, CF).await.unwrap();
    let both = sqlite(
        dir.path(),
        "a1.db",
        "CREATE TABLE notes (body TEXT); INSERT INTO notes VALUES ('1'), ('2'), ('3');\
         CREATE TABLE old (body TEXT); INSERT INTO old VALUES ('gone');",
    );
    sink.ingest(&tenant("a"), &generation("g1"), &both).unwrap();
    sink.ingest(
        &tenant("ab"),
        &generation("g1"),
        &notes(dir.path(), "ab.db", 2),
    )
    .unwrap();
    sink.finish().unwrap();
    assert_eq!(rows(&db, CF).await.len(), 6);

    // `a` now has one note and no `old` table.
    let mut sink = RocksLakeSink::open(&db, CF).await.unwrap();
    sink.ingest(
        &tenant("a"),
        &generation("g2"),
        &notes(dir.path(), "a2.db", 1),
    )
    .unwrap();
    sink.keep(&tenant("ab"), &generation("g1")).unwrap();
    let lake = sink.finish().unwrap();
    assert_eq!(lake.added, ["tenant:a"]);
    assert_eq!(lake.kept, ["tenant:ab"]);
    assert!(lake.dropped.is_empty());
    // Key order: `tenant:ab` sorts before `tenant:a` 0xFF.
    assert_eq!(
        members(&rows(&db, CF).await),
        [
            ("notes".to_owned(), "tenant:ab".to_owned(), 0),
            ("notes".to_owned(), "tenant:ab".to_owned(), 1),
            ("notes".to_owned(), "tenant:a".to_owned(), 0),
        ]
    );
    let held = catalog(&db, CF).await.unwrap();
    assert_eq!(held[0].generation, generation("g2"));
    assert_eq!(held[0].tables, BTreeMap::from([("notes".to_owned(), 1)]));
}

#[tokio::test]
async fn a_failed_add_writes_nothing_and_keeps_the_old_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = db().await;
    let mut sink = RocksLakeSink::open(&db, CF).await.unwrap();
    sink.ingest(
        &tenant("a"),
        &generation("g1"),
        &notes(dir.path(), "a1.db", 2),
    )
    .unwrap();
    sink.finish().unwrap();
    let before = rows(&db, CF).await;

    let mut sink = RocksLakeSink::open(&db, CF)
        .await
        .unwrap()
        .with_max_member_bytes(40);
    let error = sink
        .ingest(
            &tenant("a"),
            &generation("g2"),
            &notes(dir.path(), "a2.db", 5),
        )
        .unwrap_err();
    let (member, detail) = ingest_error(error);
    assert_eq!(member, "tenant:a");
    assert!(detail.contains("with_max_member_bytes"), "{detail}");
    assert_eq!(rows(&db, CF).await, before);
    assert_eq!(
        catalog(&db, CF).await.unwrap()[0].generation,
        generation("g1")
    );

    let missing = sink
        .ingest(&tenant("a"), &generation("g2"), &dir.path().join("none.db"))
        .unwrap_err();
    assert_eq!(ingest_error(missing).0, "tenant:a");
    let not_sqlite = dir.path().join("junk.db");
    std::fs::write(&not_sqlite, b"not a database file at all, not at all").unwrap();
    let junk = sink
        .ingest(&tenant("a"), &generation("g2"), &not_sqlite)
        .unwrap_err();
    assert_eq!(ingest_error(junk).0, "tenant:a");
    assert_eq!(rows(&db, CF).await, before);
}

#[tokio::test]
async fn a_row_over_the_size_limits_fails_the_member() {
    let dir = tempfile::tempdir().unwrap();
    let db = RocksDb::open(RocksDbConfig {
        max_value_bytes: 16,
        ..config()
    })
    .await
    .unwrap();
    let file = sqlite(
        dir.path(),
        "a.db",
        "CREATE TABLE notes (body TEXT); INSERT INTO notes VALUES ('a long body over the limit');",
    );
    let mut sink = RocksLakeSink::open(&db, CF).await.unwrap();
    let error = sink
        .ingest(&tenant("a"), &generation("g"), &file)
        .unwrap_err();
    let (_, detail) = ingest_error(error);
    assert!(detail.contains("value has"), "{detail}");
    assert!(
        !detail.contains("long body"),
        "no values in errors: {detail}"
    );
    sink.finish().unwrap();
    assert!(rows(&db, CF).await.is_empty());
    assert!(catalog(&db, CF).await.unwrap().is_empty());
}

#[tokio::test]
async fn has_needs_the_same_generation_and_the_same_filter() {
    let dir = tempfile::tempdir().unwrap();
    let db = db().await;
    let mut sink = RocksLakeSink::open(&db, CF).await.unwrap();
    sink.ingest(
        &tenant("a"),
        &generation("g1"),
        &notes(dir.path(), "a.db", 1),
    )
    .unwrap();
    sink.finish().unwrap();

    let sink = RocksLakeSink::open(&db, CF).await.unwrap();
    assert!(sink.has(&tenant("a"), &generation("g1")));
    assert!(!sink.has(&tenant("a"), &generation("g2")));
    let moved = LakeGeneration {
        segment: Some((1, 8)),
        ..generation("g1")
    };
    assert!(
        !sink.has(&tenant("a"), &moved),
        "a new WAL position is a change"
    );
    assert!(!sink.has(&tenant("b"), &generation("g1")));
    let filtered = sink.with_tables(["notes"]);
    assert!(!filtered.has(&tenant("a"), &generation("g1")));
}

#[tokio::test]
async fn keep_refuses_a_member_that_the_lake_does_not_hold() {
    let db = db().await;
    let mut sink = RocksLakeSink::open(&db, CF).await.unwrap();
    let error = sink.keep(&tenant("a"), &generation("g")).unwrap_err();
    assert_eq!(ingest_error(error).0, "tenant:a");
}

#[tokio::test]
async fn finish_drops_each_member_that_got_no_add_or_keep() {
    let dir = tempfile::tempdir().unwrap();
    let db = db().await;
    let mut sink = RocksLakeSink::open(&db, CF).await.unwrap();
    for id in ["a", "b", "c"] {
        sink.ingest(
            &tenant(id),
            &generation("g1"),
            &notes(dir.path(), &format!("{id}.db"), 2),
        )
        .unwrap();
    }
    sink.finish().unwrap();

    let mut sink = RocksLakeSink::open(&db, CF).await.unwrap();
    sink.keep(&tenant("b"), &generation("g1")).unwrap();
    let lake = sink.finish().unwrap();
    assert_eq!(lake.kept, ["tenant:b"]);
    assert_eq!(lake.dropped, ["tenant:a", "tenant:c"]);
    let rows = rows(&db, CF).await;
    assert!(rows.iter().all(|row| row.member == "tenant:b"));
    assert_eq!(rows.len(), 2);
    let held: Vec<String> = catalog(&db, CF)
        .await
        .unwrap()
        .into_iter()
        .map(|manifest| manifest.member)
        .collect();
    assert_eq!(held, ["tenant:b"]);
}

#[tokio::test]
async fn lakes_in_two_column_families_do_not_share_members() {
    let dir = tempfile::tempdir().unwrap();
    let db = db().await;
    let file = notes(dir.path(), "a.db", 1);
    for cf in [CF, "other"] {
        let mut sink = RocksLakeSink::open(&db, cf).await.unwrap();
        sink.ingest(&tenant("a"), &generation("g"), &file).unwrap();
        sink.finish().unwrap();
    }
    // An empty load of `other` drops its member only.
    let lake = RocksLakeSink::open(&db, "other")
        .await
        .unwrap()
        .finish()
        .unwrap();
    assert_eq!(lake.dropped, ["tenant:a"]);
    assert!(rows(&db, "other").await.is_empty());
    assert_eq!(rows(&db, CF).await.len(), 1);
    assert_eq!(catalog(&db, CF).await.unwrap().len(), 1);
}

#[tokio::test]
async fn the_lake_survives_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db").display().to_string();
    let open = || {
        RocksDb::open(RocksDbConfig {
            path: path.clone(),
            ..config()
        })
    };
    let db = open().await.unwrap();
    let mut sink = RocksLakeSink::open(&db, CF).await.unwrap();
    sink.ingest(
        &tenant("a"),
        &generation("g"),
        &notes(dir.path(), "a.db", 3),
    )
    .unwrap();
    sink.finish().unwrap();
    db.close().await;

    let db = open().await.unwrap();
    let sink = RocksLakeSink::open(&db, CF).await.unwrap();
    assert!(sink.has(&tenant("a"), &generation("g")));
    assert_eq!(rows(&db, CF).await.len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_close_fails_the_load_with_persist() {
    let dir = tempfile::tempdir().unwrap();
    let db = db().await;
    let mut sink = RocksLakeSink::open(&db, CF).await.unwrap();
    sink.ingest(
        &tenant("a"),
        &generation("g"),
        &notes(dir.path(), "a.db", 1),
    )
    .unwrap();
    let closing = tokio::spawn({
        let db = db.clone();
        async move { db.close().await }
    });
    while sink.lease.database().is_ok() {
        tokio::task::yield_now().await;
    }
    let file = notes(dir.path(), "b.db", 1);
    assert!(matches!(
        sink.ingest(&tenant("b"), &generation("g"), &file),
        Err(LakeError::Persist(_))
    ));
    assert!(matches!(
        sink.keep(&tenant("a"), &generation("g")),
        Err(LakeError::Persist(_))
    ));
    assert!(matches!(sink.finish(), Err(LakeError::Persist(_))));
    closing.await.unwrap();
    assert!(matches!(
        RocksLakeSink::open(&db, CF).await,
        Err(RocksDbError::ShuttingDown)
    ));
}

#[test]
fn decode_refuses_an_entry_that_is_not_a_row() {
    let entry = |key: &[u8], value: &[u8]| Entry {
        key: key.to_vec(),
        value: value.to_vec(),
    };
    let key = codec::row_key("t", "tenant:a", 0);
    assert!(matches!(
        LakeRow::decode(&entry(b"plain", b"{}")),
        Err(RocksDbError::Json { .. })
    ));
    assert!(matches!(
        LakeRow::decode(&entry(&key, b"not json")),
        Err(RocksDbError::Json { .. })
    ));
    assert!(matches!(
        LakeRow::decode(&entry(&key, b"[1]")),
        Err(RocksDbError::Json { .. })
    ));
    let row = LakeRow::decode(&entry(&key, br#"{"a":1}"#)).unwrap();
    assert_eq!(row.values["a"], LakeValue::Integer(1));
}

#[test]
fn only_app_tables_are_copied() {
    for name in [
        "sqlite_sequence",
        "_autumn_fleet_identity",
        "_AUTUMN_x",
        "__diesel_schema_migrations",
    ] {
        assert!(!source::is_app_table(name), "{name}");
    }
    for name in ["notes", "autumn_x", "_diesel"] {
        assert!(source::is_app_table(name), "{name}");
    }
    assert_eq!(source::quote_ident("a\"b"), "\"a\"\"b\"");
}

#[tokio::test]
async fn debug_output_has_no_rows() {
    let db = db().await;
    let sink = RocksLakeSink::open(&db, CF).await.unwrap();
    let text = format!("{sink:?}");
    assert!(
        text.contains("RocksLakeSink") && text.contains("lake"),
        "{text}"
    );
}
