use bytes::Bytes;
use versal::foundation::io::protocol::serializer::format_double;
use versal::foundation::io::store::structure::hash::{HashHt, HashLp};
use versal::foundation::io::store::structure::list::ListLp;
use versal::foundation::io::store::structure::path_hash::{PathHash, PathHashPayload};
use versal::foundation::io::store::structure::set::{IntSet, SetLp, ValkeySet};
use versal::foundation::io::store::structure::stream::{StreamID, StreamLp, ValkeyStream};
use versal::foundation::io::store::structure::zset::{ZSetLp, ZSetSl};

use super::*;

fn json(value: &Robj) -> String {
    encode(value, &mut Budget::new(1024 * 1024))
        .unwrap()
        .as_ref()
        .clone()
}

#[test]
fn strings_escape_controls_and_preserve_utf8_without_byte_index_panics() {
    let bytes = "\u{e9}\"\\\n\r\t\u{0008}\u{000c}\0\u{001f}".as_bytes();
    assert_eq!(
        json(&Robj::string_raw(bytes.to_vec())),
        "\"\u{e9}\\\"\\\\\\n\\r\\t\\b\\f\\u0000\\u001f\""
    );
    assert_eq!(json(&Robj::string_raw(vec![255, 0])), "{\"$hex\":\"ff00\"}");
    assert_eq!(json(&Robj::from_i64(i64::MIN)), "\"-9223372036854775808\"");
    assert_eq!(json(&Robj::string("")), "\"\"");
}

#[test]
fn binary_hash_fields_switch_the_entire_mapping_to_sorted_entries() {
    let mut table = HashHt::new();
    let mut packed = HashLp::new();
    for hash in [&mut table as &mut dyn HashOps, &mut packed] {
        hash.set(b"\xff", b"\x00").unwrap();
        hash.set(b"z", b"\xfe").unwrap();
        hash.set(b"2", b"3").unwrap();
    }
    let expected =
        "{\"$entries\":[[\"2\",\"3\"],[\"z\",{\"$hex\":\"fe\"}],[{\"$hex\":\"ff\"},\"\\u0000\"]]}";
    assert_eq!(json(&Robj::HashHashtable(table)), expected);
    assert_eq!(json(&Robj::HashListpack(packed)), expected);
}

#[test]
fn binary_paths_and_fields_keep_both_fallback_levels_after_promotion() {
    for limit in [512, 0] {
        let mut paths = PathHash::new();
        paths.set_pairs(
            b"\xff",
            &[(Bytes::from_static(b"a"), Bytes::from_static(b"1"))],
            limit,
            64,
        );
        paths.set_pairs(
            b"a",
            &[
                (Bytes::from_static(b"\xfe"), Bytes::from_static(b"x")),
                (Bytes::from_static(b"2"), Bytes::from_static(b"3")),
            ],
            limit,
            64,
        );
        assert_eq!(
            json(&Robj::PathHash(Box::new(paths))),
            "{\"$entries\":[[\"a\",{\"$entries\":[[\"2\",\"3\"],[{\"$hex\":\"fe\"},\"x\"]]}],[{\"$hex\":\"ff\"},{\"a\":\"1\"}]]}"
        );
    }
}

#[test]
fn payload_iterator_borrows_strings_and_decodes_integers_without_mutation() {
    for limit in [512, 0] {
        let mut payload = PathHashPayload::default();
        payload.set_pairs(
            &[
                (Bytes::from_static(b"field"), Bytes::from_static(b"value")),
                (Bytes::from_static(b"2"), Bytes::from_static(b"3")),
            ],
            limit,
            64,
        );
        let before = payload.entries();
        let entries = payload.iter().map(Option::unwrap).collect::<Vec<_>>();
        let (field, value) = entries
            .iter()
            .find(|(field, _)| field.as_ref() == b"field")
            .unwrap();
        assert!(matches!(field, Cow::Borrowed(_)));
        assert!(matches!(value, Cow::Borrowed(_)));
        let (_, value) = entries
            .iter()
            .find(|(field, _)| field.as_ref() == b"2")
            .unwrap();
        assert_eq!(value.as_ref(), b"3");
        assert_eq!(payload.entries(), before);
    }
}

#[test]
fn sets_sort_decoded_decimal_bytes_not_integer_values() {
    let mut table = ValkeySet::new();
    let mut packed = SetLp::new();
    for set in [&mut table as &mut dyn SetOps, &mut packed] {
        for member in [b"2".as_slice(), b"10", b"-2", b"-10"] {
            set.add(member).unwrap();
        }
    }
    let expected = "[\"-10\",\"-2\",\"10\",\"2\"]";
    assert_eq!(json(&Robj::SetHashtable(table)), expected);
    assert_eq!(json(&Robj::SetListpack(packed)), expected);
    assert_eq!(
        json(&Robj::SetIntset(IntSet::from_slice(&[-10, -2, 2, 10]))),
        expected
    );
}

#[test]
fn zsets_sort_tied_scores_by_raw_member_and_normalize_negative_zero() {
    let mut table = ZSetSl::new();
    let mut packed = ZSetLp::new();
    for set in [&mut table as &mut dyn ZSetOps, &mut packed] {
        for (member, score) in [
            (b"z".as_slice(), f64::INFINITY),
            (b"b", -0.0),
            (b"\xff", 0.0),
            (b"a", 0.0),
            (b"n", f64::NEG_INFINITY),
        ] {
            set.add(member, score).unwrap();
        }
    }
    let expected = "[{\"member\":\"n\",\"score\":\"-inf\"},{\"member\":\"a\",\"score\":0},{\"member\":\"b\",\"score\":0},{\"member\":{\"$hex\":\"ff\"},\"score\":0},{\"member\":\"z\",\"score\":\"inf\"}]";
    assert_eq!(json(&Robj::ZSetSkiplist(table)), expected);
    assert_eq!(json(&Robj::ZSetListpack(packed)), expected);
}

const COMPACT_SCORE_CASES: &[(&str, &str, &str)] = &[
    ("1.5", "1.5", "1.5"),
    (" 1.5 ", "1.5", "1.5"),
    ("\t+1.500e0\r\n", "1.5", "1.5"),
    ("\u{2003}1.5\u{2003}", "1.5", "1.5"),
    ("inf", "\"inf\"", "inf"),
    (" inf ", "\"inf\"", "inf"),
    (" +iNfInItY ", "\"inf\"", "inf"),
    ("-inf", "\"-inf\"", "-inf"),
    ("\t-InFiNiTy\n", "\"-inf\"", "-inf"),
    ("-0", "0", "0"),
    (" -0.000 ", "0", "0"),
];

fn compact_score_bytes(score: &[u8], object_type: u8) -> Vec<u8> {
    assert!(score.len() < 64);
    // Encode short string entries independently of the production codec.
    let mut packed = match object_type {
        17 => vec![0; 6],
        12 => vec![0; 10],
        _ => panic!("Unexpected compact sorted-set type"),
    };
    if object_type == 17 {
        packed[4..6].copy_from_slice(&2u16.to_le_bytes());
        packed.extend_from_slice(&[0x81, b'm', 2, 0x80 | score.len() as u8]);
        packed.extend_from_slice(score);
        packed.push((score.len() + 1) as u8);
    } else {
        packed[4..8].copy_from_slice(&13u32.to_le_bytes());
        packed[8..10].copy_from_slice(&2u16.to_le_bytes());
        packed.extend_from_slice(&[0, 1, b'm', 3, score.len() as u8]);
        packed.extend_from_slice(score);
    }
    packed.push(0xff);
    let size = packed.len() as u32;
    packed[..4].copy_from_slice(&size.to_le_bytes());
    packed
}

fn compact_score_rdb(score: &[u8], object_type: u8) -> (Vec<u8>, u64) {
    let packed = compact_score_bytes(score, object_type);
    assert!(packed.len() < 64);
    let mut data = b"VALKEY081".to_vec();
    data.extend_from_slice(&[object_type, 1, b'z', packed.len() as u8]);
    data.extend_from_slice(&packed);
    data.push(0xff);
    data.extend_from_slice(&0u64.to_le_bytes());
    (data, (1 + packed.len()) as u64)
}

#[test]
fn compact_scores_json_matches_decoder_whitespace_semantics() {
    for object_type in [17, 12] {
        for &(score, expected, _) in COMPACT_SCORE_CASES {
            let (data, _) = compact_score_rdb(score.as_bytes(), object_type);
            crate::check::scan_rdb_at(&data, 1000).unwrap();
            let mut visited = 0;
            crate::check::visit_rdb_at(&data, 1000, &mut |record| {
                assert!(matches!(record.value, Robj::ZSetListpack(_)));
                let output = encode(record.value, &mut Budget::new(4096))?;
                assert_eq!(
                    output.as_str(),
                    format!("[{{\"member\":\"m\",\"score\":{expected}}}]"),
                    "type {object_type}, score {score:?}"
                );
                visited += 1;
                Ok(())
            })
            .unwrap();
            assert_eq!(visited, 1);
        }
    }
}

#[test]
fn compact_scores_value_length_uses_canonical_score_text() {
    for object_type in [17, 12] {
        for &(score, _, canonical) in COMPACT_SCORE_CASES {
            let (data, _) = compact_score_rdb(score.as_bytes(), object_type);
            let mut visited = 0;
            crate::check::visit_rdb_at(&data, 1000, &mut |record| {
                assert_eq!(
                    super::super::content::value_length(record.value)?,
                    (1 + canonical.len()) as u64,
                    "type {object_type}, score {score:?}"
                );
                visited += 1;
                Ok(())
            })
            .unwrap();
            assert_eq!(visited, 1);
        }
    }
}

#[test]
fn compact_scores_value_bytes_remains_the_scanned_encoding_size() {
    use super::super::{Query, QueryFormat};

    for object_type in [17, 12] {
        for &(score, _, _) in COMPACT_SCORE_CASES {
            let (data, encoded_bytes) = compact_score_rdb(score.as_bytes(), object_type);
            let mut query =
                Query::parse_at("SELECT value_bytes() AS bytes FROM data", 1000).unwrap();
            crate::check::visit_rdb_at(&data, 1000, &mut |record| {
                assert_eq!(record.value_bytes, encoded_bytes);
                assert_eq!(record.rdb_bytes, 3 + encoded_bytes);
                query.push(record)
            })
            .unwrap();
            let mut output = Vec::new();
            query
                .finish()
                .unwrap()
                .write(QueryFormat::Csv, &mut output)
                .unwrap();
            assert_eq!(
                String::from_utf8(output).unwrap(),
                format!("bytes\r\n{encoded_bytes}\r\n")
            );
        }
    }
}

#[test]
fn compact_scores_reject_nan_and_invalid_text_after_trimming() {
    for score in [
        b"NaN".as_slice(),
        b" nan ",
        b"+NaN",
        b"",
        b" \t\r\n ",
        b"1.5x",
        b"1 .5",
        b"inf x",
        b"1.5\0",
        b"\xff",
    ] {
        for object_type in [17, 12] {
            let (data, _) = compact_score_rdb(score, object_type);
            let failure = crate::check::scan_rdb_at(&data, 1000).unwrap_err();
            assert_eq!(failure.phase, crate::check::RdbCheckPhase::ReadObject);
        }
        let value =
            Robj::ZSetListpack(ZSetLp::from_raw_bytes(compact_score_bytes(score, 17)).unwrap());
        assert!(encode(&value, &mut Budget::new(4096)).is_err());
        assert!(super::super::content::value_length(&value).is_err());
    }
}

#[test]
fn score_formatting_matches_existing_formatter_for_finite_extremes() {
    for score in [
        f64::MIN,
        f64::MAX,
        f64::MIN_POSITIVE,
        f64::from_bits(1),
        -1e-300,
        1e17,
        1.5,
    ] {
        let mut budget = Budget::new(4096);
        let mut writer = Writer::new(&mut budget);
        writer.score(score).unwrap();
        assert_eq!(writer.output, format_double(score));
    }
    let mut budget = Budget::new(4096);
    let mut writer = Writer::new(&mut budget);
    assert!(writer.score(f64::NAN).unwrap_err().contains("NaN"));
}

#[test]
fn stream_serializes_history_duplicate_fields_and_binary_consumer_names() {
    let mut stream = ValkeyStream::new();
    let deleted = StreamID::new(1, 0);
    let id = StreamID::new(u64::MAX, u64::MAX);
    let fields = vec![
        (Bytes::from_static(b"f"), Bytes::from_static(b"x")),
        (Bytes::from_static(b"f"), Bytes::from_static(b"\xff")),
    ];
    stream
        .append(deleted, fields.clone(), true, false, 0)
        .unwrap();
    stream.append(id, fields, true, false, 0).unwrap();
    assert!(stream.delete(&deleted));
    stream
        .create_group(Bytes::from_static(b"\xfe"), StreamID::zero(), None)
        .unwrap();
    stream.create_consumer(b"\xfe", b"idle", -1).unwrap();
    stream
        .read_group_new(b"\xfe", b"\xff", 1, false, 17)
        .unwrap();
    let output = json(&Robj::StreamListpack(Box::new(stream)));
    assert!(output.contains("\"entries_added\":2"));
    assert!(output.contains("\"max_deleted_entry_id\":\"1-0\""));
    assert!(output
        .contains("\"recorded_first_entry_id\":\"18446744073709551615-18446744073709551615\""));
    assert!(output.contains("\"fields\":[[\"f\",\"x\"],[\"f\",{\"$hex\":\"ff\"}]]"));
    assert!(output.contains("\"name\":{\"$hex\":\"fe\"}"));
    assert!(output
        .contains("\"name\":\"idle\",\"seen_time_ms\":-1,\"active_time_ms\":null,\"pending\":[]"));
    assert!(output.contains("\"name\":{\"$hex\":\"ff\"},\"seen_time_ms\":17,\"active_time_ms\":17,\"pending\":[\"18446744073709551615-18446744073709551615\"]"));
    assert!(output
        .contains("\"consumer\":{\"$hex\":\"ff\"},\"delivery_time_ms\":17,\"delivery_count\":1"));
}

#[test]
fn empty_containers_and_unsupported_stream_have_explicit_results() {
    assert_eq!(json(&Robj::HashListpack(HashLp::new())), "{}");
    assert_eq!(json(&Robj::SetListpack(SetLp::new())), "[]");
    assert_eq!(json(&Robj::ZSetListpack(ZSetLp::new())), "[]");
    assert_eq!(json(&Robj::PathHash(Box::default())), "{}");
    assert_eq!(
        json(&Robj::StreamListpack(Box::default())),
        "{\"entries\":[],\"last_id\":\"0-0\",\"entries_added\":0,\"max_deleted_entry_id\":\"0-0\",\"recorded_first_entry_id\":\"0-0\",\"groups\":[]}"
    );
    assert!(encode(&Robj::StreamRadix(StreamLp), &mut Budget::new(1024))
        .unwrap_err()
        .contains("Unsupported stream"));
}

#[test]
fn large_string_expansion_is_rejected_before_reserving_output() {
    let mut budget = Budget::new(1024);
    let mut writer = Writer::new(&mut budget);
    assert!(writer.leaf(&vec![0; 1024]).is_err());
    assert_eq!(writer.output.capacity(), 0);
    assert_eq!(writer.budget.remaining(), 1024);
    assert!(writer.leaf(&vec![255; 1024]).is_err());
    assert_eq!(writer.output.capacity(), 0);
}

#[test]
fn output_growth_is_geometric_and_capacity_increases_are_charged() {
    let mut budget = Budget::new(8192);
    let mut writer = Writer::new(&mut budget);
    let mut expansions = 0;
    let mut capacity = 0;
    for _ in 0..4096 {
        writer.raw("x").unwrap();
        if writer.output.capacity() != capacity {
            capacity = writer.output.capacity();
            expansions += 1;
        }
    }
    assert!(expansions <= 8);
    assert_eq!(writer.budget.remaining(), 8192 - capacity);
}

#[test]
fn arc_overhead_and_sorting_metadata_cannot_bypass_small_budgets() {
    assert!(encode(&Robj::string(""), &mut Budget::new(JSON_OVERHEAD + 1)).is_err());
    let mut budget = Budget::new(JSON_OVERHEAD + 2);
    assert_eq!(
        encode(&Robj::string(""), &mut budget).unwrap().as_str(),
        "\"\""
    );
    assert_eq!(budget.remaining(), 0);
    let mut budget = Budget::new(4096);
    let mut writer = Writer::new(&mut budget);
    let mut entries: Vec<Cow<'_, [u8]>> = Vec::new();
    writer.reserve_item(&mut entries).unwrap();
    assert_eq!(
        writer.budget.remaining(),
        4096 - entries.capacity() * std::mem::size_of::<Cow<'_, [u8]>>()
    );
    let mut hash = HashHt::new();
    for index in 0..256 {
        hash.set(index.to_string().as_bytes(), b"v").unwrap();
    }
    assert!(encode(&Robj::HashHashtable(hash), &mut Budget::new(4096)).is_err());
}

#[test]
fn decoder_allocation_budget_is_checked_before_advancing_iterator() {
    let mut budget = Budget::new(DECIMAL_CAPACITY - 1);
    let mut writer = Writer::new(&mut budget);
    let mut called = false;
    let mut values = std::iter::from_fn(|| {
        called = true;
        Some(Some(Cow::Borrowed(b"1".as_slice())))
    });
    assert!(writer.packed_next(&mut values).is_err());
    assert!(!called);
}

#[test]
fn compact_integers_and_binary_members_preserve_list_order() {
    let mut list = ListLp::new();
    for member in [b"10".as_slice(), b"-2", b"\xff", b""] {
        list.push_back(member).unwrap();
    }
    assert_eq!(
        json(&Robj::ListListpack(list)),
        "[\"10\",\"-2\",{\"$hex\":\"ff\"},\"\"]"
    );
}

#[test]
fn json_budget_listpack_prepayment_matches_the_retained_capacity() {
    for value in [
        Cow::Borrowed(b"borrowed".as_slice()),
        Cow::Owned(b"1".to_vec()),
        Cow::Owned(Vec::with_capacity(DECIMAL_CAPACITY + 17)),
    ] {
        let capacity = match &value {
            Cow::Borrowed(_) => 0,
            Cow::Owned(bytes) => bytes.capacity(),
        };
        let mut values = std::iter::once(Some(value));
        let mut budget = Budget::new(128);
        let mut writer = Writer::new(&mut budget);
        let value = writer.packed_next(&mut values).unwrap();
        assert_eq!(128 - writer.budget.remaining(), capacity);
        drop(value);
    }
}

#[test]
fn json_budget_packed_lists_release_each_decoded_member() {
    for member in [b"borrowed".as_slice(), b"1"] {
        let mut list = ListLp::new();
        for _ in 0..400 {
            list.push_back(member).unwrap();
        }
        let limit = JSON_OVERHEAD + 8192 + DECIMAL_CAPACITY;
        let mut budget = Budget::new(limit);
        let output = encode(&Robj::ListListpack(list), &mut budget).unwrap();
        let member = std::str::from_utf8(member).unwrap();
        let expected = format!("[{}]", vec![format!("\"{member}\""); 400].join(","));
        assert_eq!(output.as_str(), expected);
        assert_eq!(
            limit - budget.remaining(),
            JSON_OVERHEAD + output.capacity()
        );
    }
}

#[test]
fn json_budget_zset_scores_do_not_accumulate_after_parsing() {
    for score in [1.0, 1.5] {
        let mut zset = ZSetLp::new();
        for index in 0..128 {
            zset.add(format!("m{index:03}").as_bytes(), score).unwrap();
        }
        let limit = JSON_OVERHEAD + 128 * std::mem::size_of::<(Cow<'_, [u8]>, f64)>() + 4096;
        let mut budget = Budget::new(limit);
        let output = encode(&Robj::ZSetListpack(zset), &mut budget).unwrap();
        assert_eq!(output.matches("\"member\"").count(), 128);
        assert_eq!(
            limit - budget.remaining(),
            JSON_OVERHEAD + output.capacity()
        );
    }
}

#[test]
fn json_budget_sets_and_owned_zset_members_leave_only_the_output() {
    let mut set = SetLp::new();
    let mut zset = ZSetLp::new();
    for index in 0..64 {
        let member = index.to_string();
        set.add(member.as_bytes()).unwrap();
        zset.add(member.as_bytes(), index as f64).unwrap();
    }
    for value in [
        Robj::SetListpack(set),
        Robj::SetIntset(IntSet::from_slice(&[1, 2, 3])),
        Robj::ZSetListpack(zset),
    ] {
        let limit = 16384;
        let mut budget = Budget::new(limit);
        let output = encode(&value, &mut budget).unwrap();
        assert_eq!(
            limit - budget.remaining(),
            JSON_OVERHEAD + output.capacity()
        );
    }
}

#[test]
fn json_budget_path_payloads_release_sorting_storage_before_the_next_path() {
    for max_entries in [512, 0] {
        let mut paths = PathHash::new();
        for index in 0..500 {
            paths.set_pairs(
                format!("p{index:03}").as_bytes(),
                &[(Bytes::from_static(b"f"), Bytes::from_static(b"v"))],
                max_entries,
                64,
            );
        }
        let limit = 32768;
        let mut budget = Budget::new(limit);
        let output = encode(&Robj::PathHash(Box::new(paths)), &mut budget).unwrap();
        assert_eq!(output.matches("\"f\":\"v\"").count(), 500);
        assert_eq!(
            limit - budget.remaining(),
            JSON_OVERHEAD + output.capacity()
        );
    }
}

#[test]
fn json_budget_hash_errors_release_temporary_storage_but_keep_existing_output() {
    let mut budget = Budget::new(8192);
    let mut writer = Writer::new(&mut budget);
    writer.raw("prefix").unwrap();
    let remaining = writer.budget.remaining();
    let values = std::iter::once(Some((
        Cow::Borrowed(b"f".as_slice()),
        Cow::Borrowed(b"v".as_slice()),
    )));
    assert!(writer.hash(values, 2, DECIMAL_CAPACITY * 2).is_err());
    assert_eq!(writer.output, "prefix");
    assert_eq!(writer.budget.remaining(), remaining);
}

#[test]
fn json_budget_hash_output_failure_keeps_only_the_partial_output() {
    let limit = 4096;
    let mut budget = Budget::new(limit);
    let mut writer = Writer::new(&mut budget);
    let value = vec![0; 1024];
    let values = std::iter::once(Some((
        Cow::Borrowed(b"f".as_slice()),
        Cow::Borrowed(value.as_slice()),
    )));
    assert!(writer.hash(values, 1, 0).is_err());
    assert!(!writer.output.is_empty());
    assert_eq!(limit - writer.budget.remaining(), writer.output.capacity());
}

#[test]
fn json_budget_temporary_scope_does_not_underflow_on_undercharged_output_growth() {
    let mut budget = Budget::new(128);
    let mut writer = Writer::new(&mut budget);
    writer.budget.charge(7).unwrap();
    let error = writer
        .temporary(|writer| {
            writer.budget.charge(1)?;
            // Simulate output allocation succeeding before its excess charge fails.
            writer.output.try_reserve_exact(64).unwrap();
            Err("Simulated output allocation overrun".into())
        })
        .unwrap_err();
    assert_eq!(error, "Simulated output allocation overrun");
    assert!(writer.output.capacity() >= 64);
    assert_eq!(writer.budget.remaining(), 128 - 8);
}

#[test]
fn json_budget_hash_pair_is_prepaid_before_advancing_the_iterator() {
    let limit =
        64 * std::mem::size_of::<(Cow<'_, [u8]>, Cow<'_, [u8]>)>() + DECIMAL_CAPACITY * 2 - 1;
    let mut budget = Budget::new(limit);
    let mut writer = Writer::new(&mut budget);
    let mut is_called = false;
    let values = std::iter::from_fn(|| {
        is_called = true;
        Some(Some((
            Cow::Borrowed(b"f".as_slice()),
            Cow::Borrowed(b"v".as_slice()),
        )))
    });
    assert!(writer.hash(values, 1, DECIMAL_CAPACITY * 2).is_err());
    assert!(!is_called);
    assert_eq!(writer.budget.remaining(), limit);
}

#[test]
fn json_budget_owned_set_members_stay_charged_while_collecting_members() {
    let member_capacity = 8;
    let limit = 64 * std::mem::size_of::<Cow<'_, [u8]>>() + member_capacity + DECIMAL_CAPACITY - 1;
    let mut budget = Budget::new(limit);
    let mut writer = Writer::new(&mut budget);
    let mut calls = 0;
    let values = std::iter::from_fn(|| {
        calls += 1;
        let mut bytes = Vec::with_capacity(member_capacity);
        bytes.push(b'1');
        Some(Some(Cow::Owned(bytes)))
    });
    assert!(writer.set(values, 2, DECIMAL_CAPACITY).is_err());
    assert_eq!(calls, 1);
}
