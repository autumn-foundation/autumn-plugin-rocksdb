//! The lake keys, the row values and the `SQLite` literals.
//!
//! # Contract
//!
//! - A row key is `<table> 0xFF <member> 0xFF <row>`. `<row>` is a `u64` in big-endian order.
//!   UTF-8 text never has the byte `0xFF`, so no table prefix or member prefix starts another one.
//! - [`decode_key`] inverts [`row_key`]. It refuses a key that has no such form.
//! - A row value is a JSON object: each column name gives one cell.
//!   `NULL` is `null`, an integer is a JSON integer, a finite real is a JSON real and text is a JSON string.
//!   A real that is not finite is `{"real": "inf"}`, `{"real": "-inf"}` or `{"real": "nan"}`.
//!   A blob is `{"blob": "<lowercase hex>"}`.
//! - [`decode_row`] inverts [`encode_row`] for each value.
//! - A catalog key is `<column family> 0xFF <member>`.
//! - [`parse_literal`] reads one `quote()` literal of `SQLite`, or `T` and the hex of a text.

use std::collections::BTreeMap;

use autumn_web::db::fleet_lake::LakeValue;
use serde_json::{Map, Number, Value};

/// The separator in lake keys. UTF-8 text never has this byte.
pub(crate) const SEPARATOR: u8 = 0xFF;

/// The key prefix of each row of `table`, in each member.
#[must_use]
pub fn table_prefix(table: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(table.len() + 1);
    key.extend_from_slice(table.as_bytes());
    key.push(SEPARATOR);
    key
}

/// The key prefix of each row of `table` in `member`, for example `tenant:acme`.
#[must_use]
pub fn member_prefix(table: &str, member: &str) -> Vec<u8> {
    let mut key = table_prefix(table);
    key.extend_from_slice(member.as_bytes());
    key.push(SEPARATOR);
    key
}

/// The key of row number `row` of `table` in `member`.
pub(crate) fn row_key(table: &str, member: &str, row: u64) -> Vec<u8> {
    let mut key = member_prefix(table, member);
    key.extend_from_slice(&row.to_be_bytes());
    key
}

/// The parts of a row key: the table, the member and the row number.
pub(crate) fn decode_key(key: &[u8]) -> Option<(String, String, u64)> {
    let table_end = key.iter().position(|byte| *byte == SEPARATOR)?;
    let rest = key.get(table_end + 1..)?;
    let member_end = rest.iter().position(|byte| *byte == SEPARATOR)?;
    let row: [u8; 8] = rest.get(member_end + 1..)?.try_into().ok()?;
    let table = std::str::from_utf8(key.get(..table_end)?).ok()?;
    let member = std::str::from_utf8(rest.get(..member_end)?).ok()?;
    Some((table.to_owned(), member.to_owned(), u64::from_be_bytes(row)))
}

/// The catalog key of `member` in the lake of the column family `cf`.
pub(crate) fn catalog_key(cf: &str, member: &str) -> Vec<u8> {
    let mut key = catalog_prefix(cf);
    key.extend_from_slice(member.as_bytes());
    key
}

/// The prefix of each catalog key of the lake in `cf`.
pub(crate) fn catalog_prefix(cf: &str) -> Vec<u8> {
    table_prefix(cf)
}

/// Encodes one row as a JSON object.
pub(crate) fn encode_row<'a>(cells: impl IntoIterator<Item = (&'a str, &'a LakeValue)>) -> Value {
    Value::Object(
        cells
            .into_iter()
            .map(|(name, value)| (name.to_owned(), encode_cell(value)))
            .collect::<Map<_, _>>(),
    )
}

/// Decodes a JSON object that [`encode_row`] made.
pub(crate) fn decode_row(value: &Value) -> Option<BTreeMap<String, LakeValue>> {
    value
        .as_object()?
        .iter()
        .map(|(name, cell)| Some((name.clone(), decode_cell(cell)?)))
        .collect()
}

fn encode_cell(value: &LakeValue) -> Value {
    match value {
        LakeValue::Null => Value::Null,
        LakeValue::Integer(value) => Value::Number(Number::from(*value)),
        LakeValue::Real(value) => Number::from_f64(*value).map_or_else(
            || tagged("real", non_finite_name(*value).to_owned()),
            Value::Number,
        ),
        LakeValue::Text(value) => Value::String(value.clone()),
        LakeValue::Blob(value) => tagged("blob", encode_hex(value)),
    }
}

fn decode_cell(cell: &Value) -> Option<LakeValue> {
    Some(match cell {
        Value::Null => LakeValue::Null,
        Value::Number(number) => number.as_i64().map_or_else(
            || number.as_f64().map(LakeValue::Real),
            |value| Some(LakeValue::Integer(value)),
        )?,
        Value::String(text) => LakeValue::Text(text.clone()),
        Value::Object(object) if object.len() == 1 => {
            let (tag, body) = object.iter().next()?;
            let body = body.as_str()?;
            match tag.as_str() {
                "real" => LakeValue::Real(match body {
                    "inf" => f64::INFINITY,
                    "-inf" => f64::NEG_INFINITY,
                    "nan" => f64::NAN,
                    _ => return None,
                }),
                "blob" => LakeValue::Blob(decode_hex(body)?),
                _ => return None,
            }
        }
        Value::Bool(_) | Value::Array(_) | Value::Object(_) => return None,
    })
}

fn tagged(tag: &str, body: String) -> Value {
    let mut object = Map::new();
    object.insert(tag.to_owned(), Value::String(body));
    Value::Object(object)
}

const fn non_finite_name(value: f64) -> &'static str {
    if value.is_nan() {
        "nan"
    } else if value.is_sign_negative() {
        "-inf"
    } else {
        "inf"
    }
}

/// Reads one `quote()` literal, or `T` and the hex of a text, into a value.
pub(crate) fn parse_literal(literal: &str) -> Option<LakeValue> {
    if literal == "NULL" {
        return Some(LakeValue::Null);
    }
    if let Some(hex) = literal.strip_prefix('T') {
        let bytes = decode_hex(hex)?;
        return Some(LakeValue::Text(match String::from_utf8(bytes) {
            Ok(text) => text,
            Err(error) => String::from_utf8_lossy(error.as_bytes()).into_owned(),
        }));
    }
    if let Some(text) = literal.strip_prefix('\'') {
        return Some(LakeValue::Text(text.strip_suffix('\'')?.replace("''", "'")));
    }
    if let Some(hex) = literal.strip_prefix("X'") {
        return decode_hex(hex.strip_suffix('\'')?).map(LakeValue::Blob);
    }
    if !literal.contains(['.', 'e', 'E', 'n', 'N'])
        && let Ok(value) = literal.parse::<i64>()
    {
        return Some(LakeValue::Integer(value));
    }
    // A real. Rust reads an overflow such as `9.0e+999`, and `Inf`, as an infinity.
    literal.parse::<f64>().ok().map(LakeValue::Real)
}

/// Encodes bytes as lowercase hex.
pub(crate) fn encode_hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut hex = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        hex.push(char::from(DIGITS[usize::from(byte >> 4)]));
        hex.push(char::from(DIGITS[usize::from(byte & 0x0F)]));
    }
    hex
}

/// Decodes upper- or lowercase hex. `None` for an odd length or a bad digit.
pub(crate) fn decode_hex(hex: &str) -> Option<Vec<u8>> {
    if !hex.len().is_multiple_of(2) || !hex.is_ascii() {
        return None;
    }
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(hex.get(at..at + 2)?, 16).ok())
        .collect()
}

#[cfg(test)]
mod tests;
