//! Reads the tables and rows of one restored `SQLite` file.
//!
//! # Contract
//!
//! - The file opens read-only and immutable. The read never changes it.
//! - [`Source::tables`] gives the app tables in name order: not `sqlite_*`, `_autumn_*` or `__diesel*`.
//!   Views, virtual tables and shadow tables are not app tables.
//! - [`Source::for_each_row`] gives the columns and each row in the table scan order.
//!   Hidden columns of virtual tables are not columns. Generated columns are.
//! - Each value keeps its storage class. A text with a NUL byte or a tab stays whole.

use std::path::Path;

use autumn_web::db::fleet_lake::LakeValue;
use autumn_web::reexports::diesel;
use diesel::{Connection as _, RunQueryDsl as _, SqliteConnection};

use super::codec::parse_literal;

/// Columns for each `json_array` call. `SQLite` limits the arguments of a function.
const COLUMNS_PER_ARRAY: usize = 100;

#[derive(diesel::QueryableByName)]
struct ListedTable {
    #[diesel(sql_type = diesel::sql_types::Text)]
    name: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    kind: String,
}

#[derive(diesel::QueryableByName)]
struct Column {
    #[diesel(sql_type = diesel::sql_types::Text)]
    name: String,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    hidden: i32,
}

#[derive(diesel::QueryableByName)]
struct Encoded {
    #[diesel(sql_type = diesel::sql_types::Text)]
    row: String,
}

/// A read-only connection to one restored file.
pub(super) struct Source {
    conn: SqliteConnection,
}

impl Source {
    /// Opens `file` read-only and immutable.
    pub(super) fn open(file: &Path) -> Result<Self, String> {
        let uri = autumn_web::replication::file_uri(file)
            .ok_or_else(|| "the restored path is not valid Unicode".to_owned())?;
        let conn = SqliteConnection::establish(&format!("{uri}?mode=ro&immutable=1"))
            .map_err(|err| err.to_string())?;
        Ok(Self { conn })
    }

    /// The app tables in name order. `filter` keeps only these names, without case.
    pub(super) fn tables(&mut self, filter: Option<&[String]>) -> Result<Vec<String>, String> {
        let mut names: Vec<String> = diesel::sql_query(
            "SELECT name, type AS kind FROM pragma_table_list WHERE schema = 'main'",
        )
        .load::<ListedTable>(&mut self.conn)
        .map_err(|err| err.to_string())?
        .into_iter()
        .filter(|table| table.kind == "table" && is_app_table(&table.name))
        .map(|table| table.name)
        .filter(|name| filter.is_none_or(|only| only.iter().any(|t| t.eq_ignore_ascii_case(name))))
        .collect();
        names.sort();
        Ok(names)
    }

    /// Gives the column names and each row of `table` to `each`, in scan order.
    pub(super) fn for_each_row(
        &mut self,
        table: &str,
        mut each: impl FnMut(&[String], Vec<LakeValue>) -> Result<(), String>,
    ) -> Result<(), String> {
        let columns: Vec<String> =
            diesel::sql_query("SELECT name, hidden FROM pragma_table_xinfo(?, 'main')")
                .bind::<diesel::sql_types::Text, _>(table)
                .load::<Column>(&mut self.conn)
                .map_err(|err| err.to_string())?
                .into_iter()
                // 1: a hidden column of a virtual table. 2 and 3: generated columns.
                .filter(|column| column.hidden != 1)
                .map(|column| column.name)
                .collect();
        if columns.is_empty() {
            return Ok(());
        }
        let rows = diesel::sql_query(select(table, &columns))
            .load_iter::<Encoded, diesel::connection::DefaultLoadingMode>(&mut self.conn)
            .map_err(|err| err.to_string())?;
        for row in rows {
            let row = row.map_err(|err| err.to_string())?;
            let mut values = Vec::with_capacity(columns.len());
            for part in row.row.split('\t') {
                let literals: Vec<String> =
                    serde_json::from_str(part).map_err(|err| err.to_string())?;
                for literal in literals {
                    values.push(
                        parse_literal(&literal)
                            .ok_or_else(|| "SQLite gave a value of an unknown form".to_owned())?,
                    );
                }
            }
            if values.len() != columns.len() {
                return Err("SQLite gave a row of another width".to_owned());
            }
            each(&columns, values)?;
        }
        Ok(())
    }
}

/// The statement that encodes each row of `table` as text.
///
/// `quote()` keeps the storage class and the exact real. Text goes as `T` and hex, because `quote()` stops at a NUL.
/// A tab joins the arrays. JSON escapes each tab in a string.
fn select(table: &str, columns: &[String]) -> String {
    let arrays = columns
        .chunks(COLUMNS_PER_ARRAY)
        .map(|chunk| {
            let quoted = chunk
                .iter()
                .map(|column| {
                    let column = quote_ident(column);
                    format!(
                        "CASE typeof({column}) WHEN 'text' THEN 'T' || hex({column}) \
                         ELSE quote({column}) END"
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!("json_array({quoted})")
        })
        .collect::<Vec<_>>()
        .join(" || char(9) || ");
    format!("SELECT {arrays} AS row FROM main.{}", quote_ident(table))
}

/// A table that the app owns: not a table of `SQLite`, of Autumn or of diesel.
pub(super) fn is_app_table(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    !(lower.starts_with("sqlite_")
        || lower.starts_with("_autumn_")
        || lower.starts_with("__diesel"))
}

/// Quotes an identifier for `SQLite`.
pub(super) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
