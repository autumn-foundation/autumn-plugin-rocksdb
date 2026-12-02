use std::collections::BTreeMap;

use autumn_web::db::fleet_lake::LakeValue;
use proptest::prelude::*;
use serde_json::json;

use super::*;

/// Compares values. A NaN real equals a NaN real.
fn same(a: &LakeValue, b: &LakeValue) -> bool {
    match (a, b) {
        (LakeValue::Real(a), LakeValue::Real(b)) => {
            a.to_bits() == b.to_bits() || (a.is_nan() && b.is_nan())
        }
        _ => a == b,
    }
}

#[test]
fn a_row_key_has_the_table_the_member_and_the_row() {
    let key = row_key("notes", "tenant:acme", 258);
    assert_eq!(
        key,
        [
            b"notes\xFFtenant:acme\xFF".as_slice(),
            &258_u64.to_be_bytes()
        ]
        .concat()
    );
    assert!(key.starts_with(&table_prefix("notes")));
    assert!(key.starts_with(&member_prefix("notes", "tenant:acme")));
    assert_eq!(
        decode_key(&key),
        Some(("notes".to_owned(), "tenant:acme".to_owned(), 258))
    );
}

#[test]
fn row_keys_sort_by_row_number() {
    let low = row_key("t", "tenant:a", 255);
    let high = row_key("t", "tenant:a", 256);
    assert!(low < high);
}

#[test]
fn a_table_or_member_prefix_never_starts_another() {
    assert!(!table_prefix("ab").starts_with(&table_prefix("a")));
    assert!(!member_prefix("t", "tenant:ab").starts_with(&member_prefix("t", "tenant:a")));
    assert!(!row_key("t", "tenant:ab", 0).starts_with(&member_prefix("t", "tenant:a")));
}

#[test]
fn decode_key_refuses_other_keys() {
    assert_eq!(decode_key(b""), None);
    assert_eq!(decode_key(b"notes"), None);
    assert_eq!(decode_key(b"notes\xFFtenant:a"), None);
    assert_eq!(decode_key(b"notes\xFFtenant:a\xFF\x01"), None, "short row");
    let long = [b"t\xFFm\xFF".as_slice(), &[0; 9]].concat();
    assert_eq!(decode_key(&long), None, "long row");
    let bad = [b"\xC3\xFFm\xFF".as_slice(), &[0; 8]].concat();
    assert_eq!(decode_key(&bad), None, "table is not UTF-8");
}

#[test]
fn a_catalog_key_has_the_column_family_and_the_member() {
    assert_eq!(catalog_key("lake", "slot:00012"), b"lake\xFFslot:00012");
    assert!(catalog_key("lake", "x").starts_with(&catalog_prefix("lake")));
    assert!(!catalog_key("lake2", "x").starts_with(&catalog_prefix("lake")));
}

#[test]
fn a_row_encodes_each_storage_class() {
    let cells = [
        ("n", LakeValue::Null),
        ("i", LakeValue::Integer(-7)),
        ("r", LakeValue::Real(2.0)),
        ("t", LakeValue::Text("a\tb".to_owned())),
        ("b", LakeValue::Blob(vec![0, 0xAB, 0xFF])),
        ("inf", LakeValue::Real(f64::INFINITY)),
        ("ninf", LakeValue::Real(f64::NEG_INFINITY)),
        ("nan", LakeValue::Real(f64::NAN)),
    ];
    let value = encode_row(cells.iter().map(|(name, value)| (*name, value)));
    assert_eq!(
        value,
        json!({
            "n": null,
            "i": -7,
            "r": 2.0,
            "t": "a\tb",
            "b": {"blob": "00abff"},
            "inf": {"real": "inf"},
            "ninf": {"real": "-inf"},
            "nan": {"real": "nan"},
        })
    );
    // The text form keeps a real apart from an integer.
    let text = serde_json::to_string(&value).unwrap();
    let decoded = decode_row(&serde_json::from_str(&text).unwrap()).unwrap();
    for (name, expected) in &cells {
        assert!(same(&decoded[*name], expected), "{name}");
    }
}

#[test]
fn decode_row_refuses_other_json() {
    assert_eq!(decode_row(&json!([])), None);
    assert_eq!(decode_row(&json!({"a": true})), None);
    assert_eq!(decode_row(&json!({"a": [1]})), None);
    assert_eq!(decode_row(&json!({"a": {"real": "big"}})), None);
    assert_eq!(decode_row(&json!({"a": {"real": 1}})), None);
    assert_eq!(decode_row(&json!({"a": {"blob": "abc"}})), None);
    assert_eq!(decode_row(&json!({"a": {"other": "00"}})), None);
    assert_eq!(
        decode_row(&json!({"a": {"blob": "00", "real": "inf"}})),
        None
    );
    assert_eq!(decode_row(&json!({})), Some(BTreeMap::new()));
}

#[test]
fn parse_literal_reads_each_quote_form() {
    assert_eq!(parse_literal("NULL"), Some(LakeValue::Null));
    assert_eq!(parse_literal("42"), Some(LakeValue::Integer(42)));
    assert_eq!(
        parse_literal("-9223372036854775808"),
        Some(LakeValue::Integer(i64::MIN))
    );
    assert_eq!(parse_literal("2.0"), Some(LakeValue::Real(2.0)));
    assert_eq!(parse_literal("1.5e-07"), Some(LakeValue::Real(1.5e-7)));
    assert_eq!(
        parse_literal("9.0e+999"),
        Some(LakeValue::Real(f64::INFINITY))
    );
    assert_eq!(
        parse_literal("-9.0e+999"),
        Some(LakeValue::Real(f64::NEG_INFINITY))
    );
    assert_eq!(parse_literal("Inf"), Some(LakeValue::Real(f64::INFINITY)));
    assert_eq!(
        parse_literal("-Inf"),
        Some(LakeValue::Real(f64::NEG_INFINITY))
    );
    assert_eq!(
        parse_literal("'it''s'"),
        Some(LakeValue::Text("it's".to_owned()))
    );
    assert_eq!(
        parse_literal("T610962"),
        Some(LakeValue::Text("a\tb".to_owned()))
    );
    assert_eq!(parse_literal("T"), Some(LakeValue::Text(String::new())));
    assert_eq!(
        parse_literal("X'00FF'"),
        Some(LakeValue::Blob(vec![0, 0xFF]))
    );
    assert_eq!(parse_literal("X''"), Some(LakeValue::Blob(Vec::new())));
}

#[test]
fn parse_literal_keeps_bad_utf8_text_lossy() {
    assert_eq!(
        parse_literal("T61FF"),
        Some(LakeValue::Text("a\u{FFFD}".to_owned()))
    );
}

#[test]
fn parse_literal_refuses_bad_literals() {
    for bad in ["", "abc", "'open", "X'0'", "X'zz'", "T0", "Tzz", "X'00"] {
        assert_eq!(parse_literal(bad), None, "{bad:?}");
    }
}

#[test]
fn hex_decodes_both_cases() {
    assert_eq!(decode_hex("aBcD"), Some(vec![0xAB, 0xCD]));
    assert_eq!(decode_hex("é0"), None);
    assert_eq!(encode_hex(&[0x0F, 0xF0]), "0ff0");
}

fn value() -> impl Strategy<Value = LakeValue> {
    prop_oneof![
        Just(LakeValue::Null),
        any::<i64>().prop_map(LakeValue::Integer),
        any::<f64>().prop_map(LakeValue::Real),
        ".*".prop_map(LakeValue::Text),
        proptest::collection::vec(any::<u8>(), 0..32).prop_map(LakeValue::Blob),
    ]
}

proptest! {
    #[test]
    fn decode_key_inverts_row_key(table in "[^\u{0}]{0,12}", member in ".{0,12}", row in any::<u64>()) {
        prop_assert_eq!(decode_key(&row_key(&table, &member, row)), Some((table, member, row)));
    }

    #[test]
    fn decode_row_inverts_encode_row(cells in proptest::collection::btree_map(".{0,8}", value(), 0..8)) {
        let encoded = encode_row(cells.iter().map(|(name, value)| (name.as_str(), value)));
        let text = serde_json::to_vec(&encoded).unwrap();
        let decoded = decode_row(&serde_json::from_slice(&text).unwrap()).unwrap();
        prop_assert_eq!(decoded.len(), cells.len());
        for (name, expected) in &cells {
            prop_assert!(same(&decoded[name], expected), "{name}: {:?} != {:?}", decoded[name], expected);
        }
    }

    #[test]
    fn hex_round_trips(bytes in proptest::collection::vec(any::<u8>(), 0..64)) {
        prop_assert_eq!(decode_hex(&encode_hex(&bytes)), Some(bytes));
    }
}
