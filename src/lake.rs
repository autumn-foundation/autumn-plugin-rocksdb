//! [`RocksLakeSink`]: an Autumn fleet lake in RocksDB (feature `lake`).
//!
//! Autumn's [`FleetLake`](autumn_web::db::fleet_lake::FleetLake) restores the replicas of a `SQLite` fleet.
//! The sink copies each restored member into one column family. The lake stays between loads.
//! A new load restores only the members that changed.
//!
//! ```text
//! open    ─► take a call slot, read the catalog of the lake
//! has     ─► the catalog holds this generation with the same table filter
//! keep    ─► the member stays, nothing is written
//! add     ─► read the restored SQLite file, then one atomic batch:
//!            remove the old rows, write each row, write the manifest
//! finish  ─► one atomic batch removes each member not added or kept
//! ```
//!
//! Read the lake with the user API. [`table_prefix`] and [`member_prefix`] give scan prefixes.
//! [`LakeRow::decode`] reads one entry. [`catalog`] gives the manifests.
//!
//! ```rust,no_run
//! use autumn_plugin_rocksdb::lake::{self, LakeRow, RocksLakeSink};
//! use autumn_plugin_rocksdb::{RocksDb, RocksDbConfig};
//! use autumn_web::db::fleet_lake::FleetLake;
//!
//! # async fn run(fleet_lake: FleetLake) -> Result<(), Box<dyn std::error::Error>> {
//! let mut config = RocksDbConfig::default();
//! config.path = "data/lake".into();
//! config.column_families = vec!["lake".into()];
//! config.lake = true;
//! let db = RocksDb::open(config).await?;
//!
//! let load = fleet_lake.load(RocksLakeSink::open(&db, "lake").await?).await?;
//! println!("restored {} members", load.lake.added.len());
//!
//! let page = db.cf("lake").scan().prefix(lake::table_prefix("notes")).fetch().await?;
//! for entry in &page.entries {
//!     let row = LakeRow::decode(entry)?;
//!     println!("{} {} {:?}", row.member, row.row, row.values.get("body"));
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Contract
//!
//! - [`RocksLakeSink::open`] refuses a tenant scope, a read-only database, a reserved or closed column family,
//!   and a database without `lake = true`.
//! - The sink holds one call slot from `open` until it drops. The wait for the slot has the call deadline.
//!   The reads and writes of a load have no deadline.
//! - The rows of a lake are in one user column family. Its catalog is in `autumn_lake` under `<cf> 0xFF`.
//!   Lakes in different column families do not share members.
//! - `add` copies each app table: not `sqlite_*`, `_autumn_*` or `__diesel*`.
//!   [`RocksLakeSink::with_tables`] limits the tables. The names match without case.
//! - Each row gets the number of its place in the table scan, from 0.
//!   The row key is `<table> 0xFF <member> 0xFF <row as a big-endian u64>`.
//! - The row value is a JSON object of the columns. `NULL`, integers, finite reals and text are JSON values.
//!   A blob is `{"blob": "<hex>"}`. A real that is not finite is `{"real": "inf"}`, `"-inf"` or `"nan"`.
//! - `add` removes the old rows of the member and writes the new rows and the manifest in one atomic batch.
//!   A failed `add` writes nothing, so the old rows and the old manifest stay.
//! - Each `add` commits at once. A load that fails keeps the members that it added.
//!   The `finish` of a later load drops the members that left the fleet.
//! - A row key or value over the size limits, or a member over [`RocksLakeSink::with_max_member_bytes`],
//!   fails the member with [`LakeError::Ingest`].
//! - `has` is `true` only when the catalog holds the same generation with the same table filter.
//! - `keep` of a member that `has` does not hold fails with [`LakeError::Ingest`].
//! - `finish` removes, in one atomic batch, the rows and the manifest of each member that got neither `add` nor `keep`.
//!   So a deleted member and a member that failed in this load leave the lake.
//! - After a close starts, `add`, `keep` and `finish` fail with [`LakeError::Persist`]. The load then fails.
//! - The sink takes slot databases. A slot member holds the rows of each tenant of the slot.
//! - Errors do not hold keys, values or RocksDB messages.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use autumn_web::db::fleet_lake::{LakeError, LakeGeneration, LakeMember, LakeSink, LakeValue};
use autumn_web::fleet_layout::FleetDbKey;
use rocksdb::{ColumnFamily, IteratorMode, ReadOptions, WriteBatch, WriteOptions};
use serde::{Deserialize, Serialize};

use crate::client::{Entry, Lease, RocksDb};
use crate::error::RocksDbError;
use crate::open::{Database, LAKE_CF};

mod codec;
mod source;

pub use codec::{member_prefix, table_prefix};

use codec::{catalog_key, catalog_prefix, decode_key, decode_row, encode_row, row_key};
use source::Source;

/// The largest member that one load copies when the app sets no limit: 256 MiB of keys and values.
pub const DEFAULT_MAX_MEMBER_BYTES: usize = 256 * 1024 * 1024;

/// The state of one member in the lake.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct LakeManifest {
    /// The member name, for example `tenant:acme` or `slot:00012`.
    pub member: String,
    /// The replica state that the lake holds.
    pub generation: LakeGeneration,
    /// The row count of each copied table.
    pub tables: BTreeMap<String, u64>,
    /// The table filter of the load that copied the member. `None` copies each app table.
    pub filter: Option<Vec<String>>,
}

/// One row of the lake.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct LakeRow {
    /// The table.
    pub table: String,
    /// The member, for example `tenant:acme`.
    pub member: String,
    /// The number of the row in the table scan, from 0.
    pub row: u64,
    /// The value of each column. Each value keeps its `SQLite` storage class.
    pub values: BTreeMap<String, LakeValue>,
}

impl LakeRow {
    /// Decodes an entry of a lake column family.
    ///
    /// # Errors
    ///
    /// Returns [`RocksDbError::Json`] if the entry is not a lake row.
    pub fn decode(entry: &Entry) -> Result<Self, RocksDbError> {
        let bad = |message: &str| {
            RocksDbError::json(
                "decode",
                &<serde_json::Error as serde::de::Error>::custom(message),
            )
        };
        let (table, member, row) =
            decode_key(&entry.key).ok_or_else(|| bad("not a lake row key"))?;
        let value: serde_json::Value = serde_json::from_slice(&entry.value)
            .map_err(|err| RocksDbError::json("decode", &err))?;
        let values = decode_row(&value).ok_or_else(|| bad("not a lake row value"))?;
        Ok(Self {
            table,
            member,
            row,
            values,
        })
    }
}

/// What [`RocksLakeSink`] gives at the end of a load. Each list holds member names in load order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RocksLake {
    /// The column family of the lake.
    pub column_family: String,
    /// The members that this load restored and copied.
    pub added: Vec<String>,
    /// The members that the lake held and kept.
    pub kept: Vec<String>,
    /// The members that left the lake: deleted, failed or not in the fleet now.
    pub dropped: Vec<String>,
}

/// Reads the manifests of the lake in `cf`, sorted by member name.
///
/// # Errors
///
/// Returns the errors of [`RocksLakeSink::open`] for the database and the column family,
/// [`RocksDbError::Json`] for a manifest that does not decode, or another [`RocksDbError`].
pub async fn catalog(db: &RocksDb, cf: &str) -> Result<Vec<LakeManifest>, RocksDbError> {
    check_lake(db, cf)?;
    let cf = cf.to_owned();
    let held = db.internal(move |db| read_catalog(db, &cf)).await?;
    Ok(held.into_values().collect())
}

/// A [`LakeSink`] that keeps the lake in a RocksDB column family. See the [module docs](self).
pub struct RocksLakeSink {
    lease: Lease,
    cf: String,
    filter: Option<Vec<String>>,
    max_member_bytes: usize,
    held: BTreeMap<String, LakeManifest>,
    seen: BTreeSet<String>,
    lake: RocksLake,
}

impl std::fmt::Debug for RocksLakeSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RocksLakeSink")
            .field("column_family", &self.cf)
            .field("filter", &self.filter)
            .field("max_member_bytes", &self.max_member_bytes)
            .field("held", &self.held.len())
            .finish_non_exhaustive()
    }
}

impl RocksLakeSink {
    /// Opens the lake in the user column family `cf` for one load.
    ///
    /// Give the sink to [`FleetLake::load`](autumn_web::db::fleet_lake::FleetLake::load).
    /// Make a new sink for each load.
    ///
    /// # Errors
    ///
    /// Returns [`RocksDbError::NotSupported`] in a tenant scope or without `lake = true`,
    /// [`RocksDbError::ReadOnly`], [`RocksDbError::ReservedColumnFamily`],
    /// [`RocksDbError::UnknownColumnFamily`], [`RocksDbError::Timeout`] if no call slot is free in time,
    /// or [`RocksDbError::Json`] for a manifest that does not decode.
    pub async fn open(db: &RocksDb, cf: &str) -> Result<Self, RocksDbError> {
        check_lake(db, cf)?;
        if db.config().is_read_only() {
            return Err(RocksDbError::ReadOnly);
        }
        let lease = db.lease().await?;
        let database = lease.database()?;
        let name = cf.to_owned();
        let held = tokio::task::spawn_blocking(move || read_catalog(&database, &name))
            .await
            .map_err(|_| RocksDbError::TaskFailed)??;
        Ok(Self {
            lease,
            cf: cf.to_owned(),
            filter: None,
            max_member_bytes: DEFAULT_MAX_MEMBER_BYTES,
            held,
            seen: BTreeSet::new(),
            lake: RocksLake {
                column_family: cf.to_owned(),
                ..RocksLake::default()
            },
        })
    }

    /// Copies only these tables. The names match without case.
    ///
    /// A member that the lake holds with another filter is restored again.
    #[must_use]
    pub fn with_tables<I, S>(mut self, tables: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.filter = Some(tables.into_iter().map(Into::into).collect());
        self
    }

    /// Sets the largest member in key and value bytes. The sink holds one member in memory.
    #[must_use]
    pub const fn with_max_member_bytes(mut self, bytes: usize) -> Self {
        self.max_member_bytes = bytes;
        self
    }

    /// Copies one restored member into the lake. Blocking.
    pub(crate) fn ingest(
        &mut self,
        key: &FleetDbKey,
        generation: &LakeGeneration,
        file: &Path,
    ) -> Result<(), LakeError> {
        let member = key.name();
        let database = self.lease.database().map_err(|err| persist(&err))?;
        let failed = |detail: String| LakeError::Ingest {
            tenant: member.clone(),
            detail,
        };
        let mut source = Source::open(file).map_err(&failed)?;
        let tables = source.tables(self.filter.as_deref()).map_err(&failed)?;
        let data = handle(&database, &self.cf).map_err(|err| failed(err.to_string()))?;
        let catalog = handle(&database, LAKE_CF).map_err(|err| failed(err.to_string()))?;

        let mut batch = WriteBatch::default();
        let old = self
            .held
            .get(&member)
            .map(|manifest| manifest.tables.keys());
        let names: BTreeSet<&String> = old.into_iter().flatten().chain(&tables).collect();
        for table in names {
            delete_member(&mut batch, data, table, &member).map_err(&failed)?;
        }

        let db = self.lease.handle();
        let limit = self.max_member_bytes;
        let mut bytes = 0_usize;
        let mut counts = BTreeMap::new();
        for table in &tables {
            let mut rows = 0_u64;
            source
                .for_each_row(table, |columns, values| {
                    let key = row_key(table, &member, rows);
                    let cells = columns.iter().map(String::as_str).zip(&values);
                    let value = serde_json::to_vec(&encode_row(cells))
                        .map_err(|err| RocksDbError::json("encode", &err).to_string())?;
                    db.check_key(&key).map_err(|err| err.to_string())?;
                    db.check_value(&value).map_err(|err| err.to_string())?;
                    bytes = bytes.saturating_add(key.len()).saturating_add(value.len());
                    if bytes > limit {
                        return Err(format!(
                            "the member has more than {limit} bytes: raise with_max_member_bytes"
                        ));
                    }
                    batch.put_cf(data, key, value);
                    rows += 1;
                    Ok(())
                })
                .map_err(&failed)?;
            counts.insert(table.clone(), rows);
        }

        let manifest = LakeManifest {
            member: member.clone(),
            generation: generation.clone(),
            tables: counts,
            filter: self.filter.clone(),
        };
        let encoded = serde_json::to_vec(&manifest)
            .map_err(|err| failed(RocksDbError::json("encode", &err).to_string()))?;
        batch.put_cf(catalog, catalog_key(&self.cf, &member), encoded);
        self.write(&database, batch)
            .map_err(|err| failed(err.to_string()))?;
        db.metrics().written(bytes);

        self.held.insert(member.clone(), manifest);
        self.seen.insert(member.clone());
        self.lake.added.push(member);
        Ok(())
    }

    /// Writes `batch` with the write options of the configuration.
    fn write(&self, database: &Database, batch: WriteBatch) -> Result<(), RocksDbError> {
        let mut options = WriteOptions::default();
        options.set_sync(self.lease.handle().config().sync_writes);
        Ok(database.write_opt(batch, &options)?)
    }
}

impl LakeSink for RocksLakeSink {
    type Lake = RocksLake;

    /// The lake keys each row by its member, so it takes slot databases.
    const TAKES_SLOTS: bool = true;

    fn add(&mut self, member: LakeMember<'_>) -> Result<(), LakeError> {
        self.ingest(member.key, member.generation, member.file)
    }

    fn has(&self, key: &FleetDbKey, generation: &LakeGeneration) -> bool {
        self.held.get(&key.name()).is_some_and(|manifest| {
            &manifest.generation == generation && manifest.filter == self.filter
        })
    }

    fn keep(&mut self, key: &FleetDbKey, generation: &LakeGeneration) -> Result<(), LakeError> {
        self.lease.database().map_err(|err| persist(&err))?;
        let member = key.name();
        if !self.has(key, generation) {
            return Err(LakeError::Ingest {
                tenant: member,
                detail: "the lake does not hold this generation".to_owned(),
            });
        }
        self.seen.insert(member.clone());
        self.lake.kept.push(member);
        Ok(())
    }

    fn finish(mut self) -> Result<RocksLake, LakeError> {
        let database = self.lease.database().map_err(|err| persist(&err))?;
        let gone: Vec<&LakeManifest> = self
            .held
            .values()
            .filter(|manifest| !self.seen.contains(&manifest.member))
            .collect();
        if gone.is_empty() {
            return Ok(self.lake);
        }
        let data = handle(&database, &self.cf).map_err(|err| persist(&err))?;
        let catalog = handle(&database, LAKE_CF).map_err(|err| persist(&err))?;
        let mut batch = WriteBatch::default();
        for manifest in &gone {
            for table in manifest.tables.keys() {
                delete_member(&mut batch, data, table, &manifest.member)
                    .map_err(LakeError::Persist)?;
            }
            batch.delete_cf(catalog, catalog_key(&self.cf, &manifest.member));
        }
        let dropped: Vec<String> = gone
            .iter()
            .map(|manifest| manifest.member.clone())
            .collect();
        self.write(&database, batch).map_err(|err| persist(&err))?;
        self.lake.dropped = dropped;
        Ok(self.lake)
    }
}

/// A [`LakeError`] for the whole load.
fn persist(error: &RocksDbError) -> LakeError {
    LakeError::Persist(error.to_string())
}

/// Refuses a scope, a column family that the user API refuses, and a database without the catalog.
fn check_lake(db: &RocksDb, cf: &str) -> Result<(), RocksDbError> {
    db.check_unscoped("a lake in a tenant scope")?;
    db.check_name(cf, false)?;
    if !db.column_families().iter().any(|name| name == LAKE_CF) {
        return Err(RocksDbError::NotSupported {
            operation: "a lake without `lake = true`",
        });
    }
    Ok(())
}

/// Gives the handle of an open column family.
fn handle<'a>(db: &'a Database, name: &str) -> Result<&'a ColumnFamily, RocksDbError> {
    db.cf_handle(name)
        .ok_or_else(|| RocksDbError::UnknownColumnFamily {
            name: name.to_owned(),
        })
}

/// Adds a range delete of each row of `member` in `table`.
fn delete_member(
    batch: &mut WriteBatch,
    data: &ColumnFamily,
    table: &str,
    member: &str,
) -> Result<(), String> {
    let prefix = member_prefix(table, member);
    let end =
        crate::bounds::prefix_end(&prefix).ok_or_else(|| "the member has no name".to_owned())?;
    batch.delete_range_cf(data, prefix, end);
    Ok(())
}

/// Reads the manifests of the lake in `cf`. Blocking.
fn read_catalog(db: &Database, cf: &str) -> Result<BTreeMap<String, LakeManifest>, RocksDbError> {
    let catalog = handle(db, LAKE_CF)?;
    let prefix = catalog_prefix(cf);
    let mut options = ReadOptions::default();
    options.set_iterate_lower_bound(prefix.clone());
    if let Some(end) = crate::bounds::prefix_end(&prefix) {
        options.set_iterate_upper_bound(end);
    }
    let mut held = BTreeMap::new();
    for item in db.iterator_cf_opt(catalog, options, IteratorMode::Start) {
        let (_, value) = item?;
        let manifest: LakeManifest =
            serde_json::from_slice(&value).map_err(|err| RocksDbError::json("decode", &err))?;
        held.insert(manifest.member.clone(), manifest);
    }
    Ok(held)
}

#[cfg(test)]
mod tests;
