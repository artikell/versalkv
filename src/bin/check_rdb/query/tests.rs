use super::*;
use versal::foundation::io::store::Robj;

fn record<'a>(key: &'a [u8], value: &'a Robj, id: u64) -> RdbRecord<'a> {
    RdbRecord {
        record_id: id,
        db: 0,
        key,
        object_type: 0,
        value,
        expire_at_ms: None,
        analysis_time_ms: 1000,
        offset: id * 20,
        rdb_bytes: 20,
        key_bytes: key.len() as u64,
        value_bytes: 12,
    }
}

fn record_eval<'a, 'r>(row: &'a RdbRecord<'r>, limit: usize) -> Eval<'a, 'r> {
    Eval {
        source: RowSource::Data(row),
        groups: &[],
        aggregates: &[],
        analysis_time_ms: 1000,
        budget: Budget::new(limit),
        value_length: None,
        value_json: None,
    }
}

#[test]
fn metadata_wildcard_is_separate_and_qualifiers_follow_table_aliases() {
    let plan = Plan::parse("SELECT m.* FROM meta AS m").unwrap();
    assert_eq!(plan.headers, schema::META_COLUMNS);
    let plan = Plan::parse("SELECT data.* FROM data").unwrap();
    assert_eq!(plan.headers, schema::DATA_COLUMNS);
    for sql in [
        "SELECT meta.key FROM meta AS m",
        "SELECT db FROM meta GROUP BY db",
        "SELECT key,COUNT(*) FROM meta",
        "SELECT key FROM data WHERE mem>0",
    ] {
        assert!(Plan::parse(sql).is_err(), "{sql}");
    }
}

#[test]
fn metadata_aux_values_remain_raw_and_duplicates_remain_independent() {
    let mut query = Query::parse_at(
        "SELECT value FROM meta WHERE type='aux' AND key='used-mem'",
        1000,
    )
    .unwrap();
    let values = [
        b"00123".as_slice(),
        b"invalid",
        b"-1",
        b"18446744073709551616",
        b"",
        b"\xff",
    ];
    for value in values {
        query
            .push_event(ScanEvent::Aux {
                key: b"used-mem",
                value,
            })
            .unwrap();
    }
    query.complete_scan(&RdbState::new(), 10).unwrap();
    let result = query.finish().unwrap();
    assert_eq!(result.rows.len(), values.len());
    for (row, expected) in result.rows.iter().zip(values) {
        let Cell::BinaryText(value) = &row.values[0] else {
            panic!("Expected raw metadata text");
        };
        assert_eq!(value, expected);
    }
    let mut query = Query::parse_at(
        "SELECT CAST(value AS INTEGER) FROM meta WHERE key='used-mem'",
        1000,
    )
    .unwrap();
    assert!(query
        .push_event(ScanEvent::Aux {
            key: b"used-mem",
            value: b"9223372036854775808"
        })
        .is_err());
    assert!(query.finish().is_err());
}

#[test]
fn metadata_rows_support_filter_group_order_and_numeric_aggregation() {
    let mut query = Query::parse_at(
        "SELECT key,COUNT(*) AS n,SUM(CAST(value AS INTEGER)) AS total FROM meta WHERE type='aux' GROUP BY key HAVING n>1 ORDER BY total DESC",
        1000,
    ).unwrap();
    for (key, value) in [
        (b"a".as_slice(), b"2".as_slice()),
        (b"a", b"3"),
        (b"b", b"7"),
        (b"\xff", b"1"),
    ] {
        query.push_event(ScanEvent::Aux { key, value }).unwrap();
    }
    query.complete_scan(&RdbState::new(), 10).unwrap();
    let mut output = Vec::new();
    query
        .finish()
        .unwrap()
        .write(QueryFormat::Csv, &mut output)
        .unwrap();
    assert_eq!(output, b"key,n,total\r\na,2,5\r\n");
}

#[test]
fn metadata_filters_skip_unselected_large_values() {
    let mut query = Query::parse_at(
        "SELECT value FROM meta WHERE type='aux' AND key='used-mem'",
        1000,
    )
    .unwrap();
    let initial = query.memory_bytes;
    query
        .push_event(ScanEvent::Aux {
            key: b"unused",
            value: &[0; 4096],
        })
        .unwrap();
    assert_eq!(query.memory_bytes, initial);
    query
        .push_event(ScanEvent::Aux {
            key: b"used-mem",
            value: b"42",
        })
        .unwrap();
    query.complete_scan(&RdbState::new(), 10).unwrap();
    let result = query.finish().unwrap();
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0].values[0].text().unwrap(), "42");
}

#[test]
fn metadata_aux_budget_failures_remain_terminal() {
    let mut query = Query::parse_at("SELECT value FROM meta", 1000).unwrap();
    query.memory_bytes = MEMORY_LIMIT - 128;
    assert!(query
        .push_event(ScanEvent::Aux {
            key: b"k",
            value: &[0; 256]
        })
        .is_err());
    assert!(query.complete_scan(&RdbState::new(), 10).is_err());
    assert!(query.finish().is_err());

    let mut query = Query::parse_at("SELECT * FROM meta", 1000).unwrap();
    query.memory_bytes = MEMORY_LIMIT - 1;
    assert!(query.complete_scan(&RdbState::new(), 10).is_err());
    assert!(query.finish().is_err());
}

#[test]
fn metadata_binary_text_has_total_order_and_safe_text_comparisons() {
    let mut query = Query::parse_at(
        "SELECT hex(key) AS k FROM meta WHERE type='aux' AND key IN ('a','b') ORDER BY key",
        1000,
    )
    .unwrap();
    for key in [b"\xff".as_slice(), b"b", b"a"] {
        query
            .push_event(ScanEvent::Aux { key, value: b"v" })
            .unwrap();
    }
    let mut output = Vec::new();
    query
        .finish()
        .unwrap()
        .write(QueryFormat::Csv, &mut output)
        .unwrap();
    assert_eq!(output, b"k\r\n61\r\n62\r\n");
    let a = Cell::BinaryText(b"a".to_vec());
    assert_eq!(a, Cell::Text("a".into()));
    assert_ne!(a, Cell::Bytes(b"a".to_vec()));
    assert!(Cell::BinaryText(vec![0xff])
        .compare(&Cell::Text("z".into()))
        .unwrap()
        .is_gt());
}

fn csv(sql: &str, records: &[RdbRecord<'_>]) -> Result<String, String> {
    let mut query = Query::parse_at(sql, 1000)?;
    for record in records {
        query.push(record)?;
    }
    let mut output = Vec::new();
    query
        .finish()?
        .write(QueryFormat::Csv, &mut output)
        .unwrap();
    Ok(String::from_utf8(output).unwrap())
}

fn json_value(value: &Robj) -> Result<String, String> {
    let mut query = Query::parse_at("SELECT value() FROM data", 1000)?;
    query.push(&record(b"k", value, 0))?;
    let result = query.finish()?;
    Ok(result.rows[0].values[0].text()?.to_owned())
}

#[test]
fn value_is_json_text_for_strings_and_binary_content() {
    assert_eq!(json_value(&Robj::string("123")).unwrap(), "\"123\"");
    assert_eq!(json_value(&Robj::string("")).unwrap(), "\"\"");
    assert_eq!(
        json_value(&Robj::string_raw(b"a\"\\\n\0".to_vec())).unwrap(),
        "\"a\\\"\\\\\\n\\u0000\""
    );
    assert_eq!(
        json_value(&Robj::string_raw(vec![0xff, 0])).unwrap(),
        "{\"$hex\":\"ff00\"}"
    );
}

#[test]
fn json_values_compare_and_group_as_sql_text() {
    let a = Robj::string("abc");
    let b = Robj::string("def");
    let rows = [
        record(b"a", &a, 0),
        record(b"b", &b, 1),
        record(b"c", &a, 2),
    ];
    assert_eq!(
        csv(
            "SELECT COUNT(*) AS n FROM data WHERE value='\"abc\"'",
            &rows
        )
        .unwrap(),
        "n\r\n2\r\n"
    );
    assert_eq!(
        csv(
            "SELECT COUNT(*) AS n FROM data GROUP BY value ORDER BY value",
            &rows
        )
        .unwrap(),
        "n\r\n2\r\n1\r\n"
    );
    assert_eq!(
        csv(
            "SELECT length(value) AS n,value_length() AS bytes,hex(value) AS h FROM data LIMIT 1",
            &rows
        )
        .unwrap(),
        "n,bytes,h\r\n5,3,2261626322\r\n"
    );
}

#[test]
fn collections_use_the_same_json_across_storage_encodings() {
    use bytes::Bytes;
    use std::collections::{HashSet, VecDeque};
    use versal::foundation::io::store::structure::{
        hash::{HashHt, HashLp},
        list::{ListLp, ListValue},
        path_hash::PathHash,
        set::{IntSet, SetLp, ValkeySet},
        zset::{ZSetLp, ZSetSl},
    };
    use versal::foundation::memory::value::{HashOps, ListOps, SetOps, ZSetOps};

    let mut hash = HashHt::new();
    let mut packed_hash = HashLp::new();
    for target in [&mut hash as &mut dyn HashOps, &mut packed_hash] {
        target.set(b"b", b"\xff").unwrap();
        target.set(b"a", b"1").unwrap();
    }
    let list = ListValue::from_vecdeque(VecDeque::from([
        Bytes::from_static(b"b"),
        Bytes::from_static(b"a"),
    ]));
    let mut packed_list = ListLp::new();
    packed_list.push_back(b"b").unwrap();
    packed_list.push_back(b"a").unwrap();
    let set = ValkeySet::from_hashset(HashSet::from([
        Bytes::from_static(b"2"),
        Bytes::from_static(b"-1"),
    ]));
    let mut packed_set = SetLp::new();
    packed_set.add(b"2").unwrap();
    packed_set.add(b"-1").unwrap();
    let mut zset = ZSetSl::new();
    let mut packed_zset = ZSetLp::new();
    for target in [&mut zset as &mut dyn ZSetOps, &mut packed_zset] {
        target.add(b"b", 2.0).unwrap();
        target.add(b"a", f64::NEG_INFINITY).unwrap();
    }
    let mut paths = PathHash::new();
    paths.set_pairs(
        b"p",
        &[(Bytes::from_static(b"a"), Bytes::from_static(b"1"))],
        512,
        64,
    );
    for (values, expected) in [
        (
            vec![Robj::HashHashtable(hash), Robj::HashListpack(packed_hash)],
            "{\"a\":\"1\",\"b\":{\"$hex\":\"ff\"}}",
        ),
        (
            vec![Robj::ListQuicklist(list), Robj::ListListpack(packed_list)],
            "[\"b\",\"a\"]",
        ),
        (
            vec![
                Robj::SetHashtable(set),
                Robj::SetListpack(packed_set),
                Robj::SetIntset(IntSet::from_slice(&[-1, 2])),
            ],
            "[\"-1\",\"2\"]",
        ),
        (
            vec![Robj::ZSetSkiplist(zset), Robj::ZSetListpack(packed_zset)],
            "[{\"member\":\"a\",\"score\":\"-inf\"},{\"member\":\"b\",\"score\":2}]",
        ),
        (
            vec![Robj::PathHash(Box::new(paths))],
            "{\"p\":{\"a\":\"1\"}}",
        ),
    ] {
        for value in values {
            assert_eq!(json_value(&value).unwrap(), expected);
        }
    }
}

#[test]
fn json_expansion_is_budgeted_but_measurements_do_not_encode_values() {
    let value = Robj::string_raw(vec![0; 12 * 1024 * 1024]);
    let rows = [record(b"k", &value, 0)];
    assert!(csv("SELECT value FROM data", &rows).is_err());
    assert_eq!(
        csv("SELECT value_length() AS n FROM data", &rows).unwrap(),
        "n\r\n12582912\r\n"
    );
}

#[test]
fn many_small_paths_do_not_accumulate_released_sorting_buffers() {
    use bytes::Bytes;
    use versal::foundation::io::store::structure::path_hash::PathHash;

    let mut paths = PathHash::new();
    for index in 0..22000 {
        paths.set_pairs(
            format!("p{index:05}").as_bytes(),
            &[(Bytes::from_static(b"f"), Bytes::from_static(b"v"))],
            512,
            64,
        );
    }
    let text = json_value(&Robj::PathHash(Box::new(paths))).unwrap();
    assert!(text.len() < 1024 * 1024);
    assert_eq!(text.matches("\"f\":\"v\"").count(), 22000);
}

#[test]
fn json_budget_keeps_only_the_output_after_temporary_storage_is_released() {
    use versal::foundation::io::store::structure::hash::HashLp;
    use versal::foundation::memory::value::HashOps;

    let mut hash = HashLp::new();
    for index in 0..200 {
        hash.set(format!("f{index}").as_bytes(), index.to_string().as_bytes())
            .unwrap();
    }
    let limit = 1024 * 1024;
    let mut budget = Budget::new(limit);
    let output = json::encode(&Robj::HashListpack(hash), &mut budget).unwrap();
    assert_eq!(
        limit - budget.remaining(),
        output.capacity() + cell::JSON_OVERHEAD
    );
}

#[test]
fn stream_json_preserves_duplicate_fields_and_consumer_state() {
    use bytes::Bytes;
    use versal::foundation::io::store::structure::stream::{StreamID, ValkeyStream};

    let mut stream = ValkeyStream::new();
    let id = StreamID::new(123, 4);
    stream
        .append(
            id,
            vec![
                (Bytes::from_static(b"f"), Bytes::from_static(b"1")),
                (Bytes::from_static(b"f"), Bytes::from_static(b"\xff")),
            ],
            true,
            false,
            0,
        )
        .unwrap();
    stream
        .create_group(Bytes::from_static(b"g"), StreamID::new(0, 0), Some(0))
        .unwrap();
    stream.create_consumer(b"g", b"idle", 500).unwrap();
    stream.read_group_new(b"g", b"c", 1, false, 700).unwrap();
    let json = json_value(&Robj::StreamListpack(Box::new(stream))).unwrap();
    assert!(json.contains("\"fields\":[[\"f\",\"1\"],[\"f\",{\"$hex\":\"ff\"}]]"));
    assert!(json.contains("\"id\":\"123-4\""));
    assert!(json.contains("\"last_id\":\"123-4\""));
    assert!(json.contains("\"entries_added\":1"));
    assert!(json.contains("\"name\":\"g\""));
    assert!(json.contains("\"name\":\"idle\""));
    assert!(json.contains("\"seen_time_ms\":500"));
    assert!(json.contains("\"active_time_ms\":null"));
    assert!(json.contains("\"consumer\":\"c\""));
    assert!(json.contains("\"delivery_time_ms\":700"));
    assert!(json.contains("\"delivery_count\":1"));
}

#[test]
fn json_binary_map_keys_preserve_entries_instead_of_replacing_names() {
    use bytes::Bytes;
    use versal::foundation::io::store::structure::{hash::HashLp, path_hash::PathHash};
    use versal::foundation::memory::value::HashOps;

    let mut hash = HashLp::new();
    hash.set(b"\xff", b"1").unwrap();
    hash.set(b"a", b"2").unwrap();
    assert_eq!(
        json_value(&Robj::HashListpack(hash)).unwrap(),
        "{\"$entries\":[[\"a\",\"2\"],[{\"$hex\":\"ff\"},\"1\"]]}"
    );
    for threshold in [0, 512] {
        let mut paths = PathHash::new();
        paths.set_pairs(
            b"\xff",
            &[(Bytes::from_static(b"\xfe"), Bytes::from_static(b"v"))],
            threshold,
            64,
        );
        assert_eq!(
            json_value(&Robj::PathHash(Box::new(paths))).unwrap(),
            "{\"$entries\":[[{\"$hex\":\"ff\"},{\"$entries\":[[{\"$hex\":\"fe\"},\"v\"]]}]]}"
        );
    }
}

#[test]
fn repeated_json_references_share_the_encoded_buffer() {
    let value = Robj::string_raw(vec![b'x'; 1024 * 1024]);
    let mut query = Query::parse_at(
        "SELECT value,CAST(value AS TEXT),value FROM data ORDER BY value",
        1000,
    )
    .unwrap();
    query.push(&record(b"k", &value, 0)).unwrap();
    let cells = &query.rows[0].values;
    let Cell::Json(first) = &cells[0] else {
        panic!("Expected shared JSON text")
    };
    for cell in &cells[1..] {
        let Cell::Json(other) = cell else {
            panic!("Expected shared JSON text")
        };
        assert!(std::sync::Arc::ptr_eq(first, other));
    }
}

#[test]
fn shared_json_allocations_are_charged_once_in_rows_and_groups() {
    let value = Robj::string_raw(vec![b'x'; 24 * 1024 * 1024]);
    for sql in [
        "SELECT value,value,value FROM data ORDER BY value",
        "SELECT value,MIN(value),MAX(value) FROM data GROUP BY value ORDER BY value",
        "SELECT MIN(value),MAX(value),MIN(value) FROM data",
    ] {
        let mut query = Query::parse_at(sql, 1000).unwrap();
        query.push(&record(b"k", &value, 0)).unwrap();
        assert!(query.memory_bytes < 30 * 1024 * 1024);
        if query.plan.is_grouped {
            query.push(&record(b"k", &value, 1)).unwrap();
            assert!(query.memory_bytes < 30 * 1024 * 1024);
        }
        let result = query.finish().unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values.len(), 3);
    }
}

#[test]
fn group_replacements_account_for_shared_and_distinct_json_buffers() {
    let a = Robj::string("a");
    let b = Robj::string("b");
    let mut query = Query::parse_at("SELECT MIN(value),MAX(value) FROM data", 1000).unwrap();
    query.push(&record(b"k", &a, 0)).unwrap();
    let first = query.memory_bytes;
    query.push(&record(b"k", &b, 1)).unwrap();
    assert!(query.memory_bytes > first);
    query.push(&record(b"k", &b, 2)).unwrap();
    assert_eq!(
        query.memory_bytes,
        first + json::encode(&b, &mut Budget::new(1024)).unwrap().capacity() + cell::JSON_OVERHEAD
    );
    let result = query.finish().unwrap();
    assert_eq!(result.rows[0].values[0].text().unwrap(), "\"a\"");
    assert_eq!(result.rows[0].values[1].text().unwrap(), "\"b\"");
}

#[test]
fn json_text_output_is_streamed_in_bounded_chunks() {
    struct ChunkWriter(usize);
    impl std::io::Write for ChunkWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            assert!(bytes.len() <= 1024);
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let value = Robj::string_raw(vec![b'x'; 1024 * 1024]);
    let mut query = Query::parse_at("SELECT value FROM data", 1000).unwrap();
    query.push(&record(b"k", &value, 0)).unwrap();
    let result = query.finish().unwrap();
    let mut writer = ChunkWriter(0);
    result.write(QueryFormat::Csv, &mut writer).unwrap();
    assert_eq!(writer.0, 1024 * 1024 + 15);
    result.write(QueryFormat::Tsv, &mut writer).unwrap();
    result.write(QueryFormat::Table, &mut writer).unwrap();
}

#[test]
fn empty_aggregates_have_sql_defaults() {
    assert_eq!(
        csv("SELECT COUNT(*) AS n, SUM(rdb_bytes) AS s, MIN(db) AS lo, MAX(db) AS hi, AVG(db) AS a FROM rdb", &[]).unwrap(),
        "n,s,lo,hi,a\r\n0,,,,\r\n"
    );
    assert_eq!(csv("SELECT key FROM rdb", &[]).unwrap(), "key\r\n");
    assert_eq!(
        csv("SELECT db, COUNT(*) AS n FROM rdb GROUP BY db", &[]).unwrap(),
        "db,n\r\n"
    );
}

#[test]
fn explicit_data_and_legacy_rdb_sources_read_the_same_records() {
    let value = Robj::string("x");
    let rows = [
        record(b"user:1", &value, 1),
        record(b"cache:1", &value, 2),
        record(b"user:2", &value, 3),
    ];
    for (data, legacy) in [
        (
            "SELECT type,COUNT(*) AS n FROM data GROUP BY type HAVING n>1 ORDER BY 2 DESC LIMIT 1",
            "SELECT type,COUNT(*) AS n FROM rdb GROUP BY type HAVING n>1 ORDER BY 2 DESC LIMIT 1",
        ),
        (
            "SELECT rdb.key,hex(value) AS value FROM data AS rdb WHERE key LIKE 'user:%' ORDER BY record_id",
            "SELECT rdb.key,hex(value) AS value FROM rdb WHERE key LIKE 'user:%' ORDER BY record_id",
        ),
        ("SELECT rdb.* FROM data AS rdb LIMIT 1", "SELECT rdb.* FROM rdb LIMIT 1"),
        ("SELECT 1 AS one FROM data", "SELECT 1 AS one FROM rdb"),
    ] {
        assert_eq!(csv(data, &rows).unwrap(), csv(legacy, &rows).unwrap());
    }
    assert_eq!(
        csv(
            "SELECT COUNT(*) AS n,SUM(rdb_bytes) AS bytes FROM data",
            &[]
        )
        .unwrap(),
        "n,bytes\r\n0,\r\n"
    );
}

#[test]
fn missing_source_is_rejected_before_compiling_expressions() {
    for sql in [
        "SELECT *",
        "SELECT 1",
        "SELECT key",
        "SELECT COUNT(*)",
        "SELECT value_bytes()",
        "SELECT 'FROM data'",
    ] {
        let error = Query::parse(sql).err().expect("A source table is required");
        assert!(error.contains("FROM is required"), "{sql}: {error}");
    }
}

#[test]
fn invalid_read_only_queries_remain_rejected() {
    for sql in [
        "SELECT unknown FROM data",
        "SELECT (SELECT key FROM data) FROM data",
        "SELECT key FROM data UNION SELECT key FROM data",
        "WITH other AS (SELECT key FROM data) SELECT key FROM other",
        "SELECT key FROM data; SELECT key FROM data",
        "SELECT key,COUNT(*) FROM data",
        "UPDATE rdb SET key='x'",
        "DELETE FROM rdb",
    ] {
        assert!(Query::parse(sql).is_err(), "{sql}");
    }
}

#[test]
fn strings_are_single_elements_including_empty_values() {
    let integer = Robj::string("123");
    let text = Robj::string("hello");
    let empty = Robj::string_raw(Vec::new());
    let rows = [
        record(b"integer", &integer, 1),
        record(b"text", &text, 2),
        record(b"empty", &empty, 3),
    ];
    assert_eq!(
        csv(
            "SELECT key,elements,value_length FROM data ORDER BY record_id",
            &rows
        )
        .unwrap(),
        "key,elements,value_length\r\ninteger,1,3\r\ntext,1,5\r\nempty,1,0\r\n"
    );
}

#[test]
fn value_measurement_operators_work_in_projection_filter_and_aggregates() {
    use versal::foundation::io::store::structure::hash::HashHt;
    use versal::foundation::memory::value::HashOps;

    let string = Robj::string("abc");
    let mut hash = HashHt::new();
    hash.set(b"a", b"bc").unwrap();
    let hash = Robj::HashHashtable(hash);
    let mut rows = [record(b"s", &string, 0), record(b"h", &hash, 1)];
    rows[0].value_bytes = 4;
    rows[1].value_bytes = 6;
    let sql = "SELECT key,value_length() AS length,value_bytes() AS bytes FROM data WHERE value_length()>0 ORDER BY value_bytes()";
    assert_eq!(
        csv(sql, &rows).unwrap(),
        "key,length,bytes\r\ns,3,4\r\nh,3,6\r\n"
    );
    assert_eq!(
        csv("SELECT key,value_length AS length,value_bytes AS bytes FROM data WHERE value_length>0 ORDER BY value_bytes", &rows).unwrap(),
        csv(sql, &rows).unwrap()
    );
    assert_eq!(
        csv(
            "SELECT SUM(value_length()) AS length,SUM(value_bytes()) AS bytes FROM data",
            &rows
        )
        .unwrap(),
        "length,bytes\r\n6,10\r\n"
    );
    assert_eq!(
        csv("SELECT value_length() AS length,COUNT(*) AS n FROM data GROUP BY value_length() HAVING SUM(value_bytes())>9 ORDER BY length", &rows).unwrap(),
        "length,n\r\n3,2\r\n"
    );
    assert_eq!(
        csv(
            "SELECT SUM(value_length()) AS length,SUM(value_bytes()) AS bytes FROM data",
            &[]
        )
        .unwrap(),
        "length,bytes\r\n,\r\n"
    );
}

#[test]
fn record_measurement_operators_keep_grouping_and_arity_validation() {
    for sql in [
        "SELECT value_length(),COUNT(*) FROM data",
        "SELECT COUNT(*) FROM data ORDER BY value_bytes()",
        "SELECT value_bytes() FROM data GROUP BY type",
        "SELECT value_length(value) FROM data",
        "SELECT value_bytes(1) FROM data",
        "SELECT value_length(*) FROM data",
    ] {
        assert!(Query::parse(sql).is_err(), "{sql}");
    }
    let a = Robj::string("a");
    let b = Robj::string("bb");
    let c = Robj::string("c");
    let rows = [
        record(b"a", &a, 0),
        record(b"b", &b, 1),
        record(b"c", &c, 2),
    ];
    assert_eq!(
        csv(
            "SELECT 99 AS value_length,COUNT(*) AS n FROM data GROUP BY value_length ORDER BY n DESC",
            &rows
        )
        .unwrap(),
        "value_length,n\r\n99,2\r\n99,1\r\n"
    );
}

#[test]
fn value_operator_wildcards_skip_json_encoding() {
    let value = Robj::string_raw(vec![0; 512 * 1024]);
    for sql in [
        "SELECT * FROM data",
        "SELECT d.* FROM data AS d",
        "SELECT rdb.* FROM rdb",
    ] {
        let mut query = Query::parse_at_with_memory_limit(sql, 1000, 1024 * 1024).unwrap();
        query.push(&record(b"k", &value, 0)).unwrap();
        let result = query.finish().unwrap();
        assert_eq!(result.headers.len(), 14);
        assert!(!result.headers.iter().any(|name| name == "value"));
        assert!(result.rows[0]
            .values
            .iter()
            .all(|cell| !matches!(cell, Cell::Json(_))));
    }
}

#[test]
fn value_operator_explicit_calls_and_aliases_share_json() {
    use std::sync::Arc;
    let value = Robj::string_raw(vec![b'x'; 256 * 1024]);
    let mut query = Query::parse_at_with_memory_limit(
        "SELECT value() AS a,value() AS b,value AS c FROM data",
        1000,
        1024 * 1024,
    )
    .unwrap();
    query.push(&record(b"k", &value, 0)).unwrap();
    let result = query.finish().unwrap();
    let cells = &result.rows[0].values;
    assert!(
        matches!((&cells[0], &cells[1], &cells[2]), (Cell::Json(a), Cell::Json(b), Cell::Json(c)) if Arc::ptr_eq(a,b) && Arc::ptr_eq(a,c))
    );
}

#[test]
fn value_operator_grouping_and_table_binding_are_checked() {
    let a = Robj::string("a");
    let b = Robj::string("b");
    let mut query = Query::parse_at(
        "SELECT value() AS payload,COUNT(*) AS n FROM data GROUP BY value() HAVING length(value())>0 ORDER BY payload",
        1000,
    )
    .unwrap();
    for row in [
        record(b"a", &a, 0),
        record(b"b", &b, 1),
        record(b"c", &a, 2),
    ] {
        query.push(&row).unwrap();
    }
    let result = query.finish().unwrap();
    assert_eq!(result.rows.len(), 2);
    assert_eq!(result.rows[0].values[0].text().unwrap(), "\"a\"");
    assert_eq!(result.rows[0].values[1], Cell::Int(2));
    assert_eq!(result.rows[1].values[0].text().unwrap(), "\"b\"");
    assert_eq!(result.rows[1].values[1], Cell::Int(1));
    for sql in [
        "SELECT value(1) FROM data",
        "SELECT value(*) FROM data",
        "SELECT value() FROM meta",
        "SELECT value(),COUNT(*) FROM data",
        "SELECT value() FROM data GROUP BY type",
    ] {
        assert!(Query::parse(sql).is_err(), "{sql}");
    }
}

#[test]
fn wildcard_contains_base_fields_without_record_operators() {
    let value = Robj::string("abc");
    let output = csv("SELECT * FROM data", &[record(b"k", &value, 0)]).unwrap();
    let headers: Vec<_> = output.lines().next().unwrap().split(',').collect();
    assert_eq!(headers.len(), 14);
    assert!(!headers.contains(&"value"));
    assert!(headers.contains(&"elements"));
    assert!(!headers.contains(&"value_length"));
    assert!(!headers.contains(&"value_bytes"));
}

#[test]
fn value_length_sums_decoded_collection_content_across_encodings() {
    use bytes::Bytes;
    use std::collections::{HashSet, VecDeque};
    use versal::foundation::io::store::structure::{
        hash::{HashHt, HashLp},
        list::{ListLp, ListValue},
        path_hash::PathHash,
        set::{IntSet, SetLp, ValkeySet},
        stream::{StreamID, ValkeyStream},
        zset::{ZSetLp, ZSetSl},
    };
    use versal::foundation::memory::value::{HashOps, ListOps, SetOps, ZSetOps};

    let mut hash = HashHt::new();
    hash.set(b"a", b"bc").unwrap();
    let mut hash_lp = HashLp::new();
    hash_lp.set(b"a", b"bc").unwrap();
    let list = ListValue::from_vecdeque(VecDeque::from([
        Bytes::from_static(b"a"),
        Bytes::from_static(b"bc"),
    ]));
    let mut list_lp = ListLp::new();
    list_lp.push_back(b"a").unwrap();
    list_lp.push_back(b"bc").unwrap();
    let set = ValkeySet::from_hashset(HashSet::from([
        Bytes::from_static(b"0"),
        Bytes::from_static(b"-12"),
        Bytes::from_static(b"345"),
    ]));
    let mut set_lp = SetLp::new();
    for member in [b"0".as_slice(), b"-12", b"345"] {
        set_lp.add(member).unwrap();
    }
    let mut zset = ZSetSl::new();
    let mut zset_lp = ZSetLp::new();
    for (member, score) in [(b"m".as_slice(), 42.0), (b"n", f64::NEG_INFINITY)] {
        zset.add(member, score).unwrap();
        zset_lp.add(member, score).unwrap();
    }
    let mut stream = ValkeyStream::new();
    stream
        .append(
            StreamID::new(999999, 9999),
            vec![(Bytes::from_static(b"a"), Bytes::from_static(b"bc"))],
            true,
            false,
            0,
        )
        .unwrap();
    let mut path_hash = PathHash::new();
    path_hash.set_pairs(
        b"p1",
        &[(Bytes::from_static(b"a"), Bytes::from_static(b"bc"))],
        512,
        64,
    );
    let mut path_hash_ht = PathHash::new();
    path_hash_ht.set_pairs(
        b"p1",
        &[(Bytes::from_static(b"a"), Bytes::from_static(b"bc"))],
        0,
        64,
    );
    let values = [
        Robj::HashHashtable(hash),
        Robj::HashListpack(hash_lp),
        Robj::ListQuicklist(list),
        Robj::ListListpack(list_lp),
        Robj::SetHashtable(set),
        Robj::SetIntset(IntSet::from_slice(&[0, -12, 345])),
        Robj::SetListpack(set_lp),
        Robj::ZSetSkiplist(zset),
        Robj::ZSetListpack(zset_lp),
        Robj::StreamListpack(Box::new(stream)),
        Robj::PathHash(Box::new(path_hash)),
        Robj::PathHash(Box::new(path_hash_ht)),
    ];
    let rows: Vec<_> = values
        .iter()
        .enumerate()
        .map(|(id, value)| record(b"k", value, id as u64))
        .collect();
    assert_eq!(
        csv("SELECT type,elements,value_length FROM data ORDER BY record_id", &rows).unwrap(),
        "type,elements,value_length\r\nhash,1,3\r\nhash,1,3\r\nlist,2,3\r\nlist,2,3\r\nset,3,7\r\nset,3,7\r\nset,3,7\r\nzset,2,8\r\nzset,2,8\r\nstream,1,3\r\npathhash,1,5\r\npathhash,1,5\r\n"
    );
    assert_eq!(
        csv(
            "SELECT COUNT(*) AS n,SUM(value_length) AS bytes FROM data WHERE value_length>0",
            &rows
        )
        .unwrap(),
        "n,bytes\r\n12,62\r\n"
    );
}

#[test]
fn empty_collections_have_zero_content_length() {
    use versal::foundation::io::store::structure::{
        hash::HashLp, list::ListLp, path_hash::PathHash, set::SetLp, stream::ValkeyStream,
        zset::ZSetLp,
    };
    let values = [
        Robj::HashListpack(HashLp::new()),
        Robj::ListListpack(ListLp::new()),
        Robj::SetListpack(SetLp::new()),
        Robj::ZSetListpack(ZSetLp::new()),
        Robj::StreamListpack(Box::new(ValkeyStream::new())),
        Robj::PathHash(Box::new(PathHash::new())),
    ];
    let rows: Vec<_> = values
        .iter()
        .enumerate()
        .map(|(id, value)| record(b"k", value, id as u64))
        .collect();
    assert_eq!(
        csv(
            "SELECT COUNT(*) AS n,SUM(value_length) AS bytes FROM data WHERE value_length=0",
            &rows
        )
        .unwrap(),
        "n,bytes\r\n6,0\r\n"
    );
}

#[test]
fn content_lengths_count_binary_bytes_and_follow_path_hash_mutations() {
    use bytes::Bytes;
    use versal::foundation::io::store::structure::{
        hash::{HashHt, HashLp},
        path_hash::PathHash,
    };
    use versal::foundation::memory::value::HashOps;

    let mut hash = HashHt::new();
    let mut packed = HashLp::new();
    for target in [&mut hash as &mut dyn HashOps, &mut packed] {
        target.set(b"\xe4\xb8\xad", b"\xff\0").unwrap();
    }
    let values = [Robj::HashHashtable(hash), Robj::HashListpack(packed)];
    let rows: Vec<_> = values
        .iter()
        .enumerate()
        .map(|(id, value)| record(b"k", value, id as u64))
        .collect();
    assert_eq!(
        csv(
            "SELECT value_length AS n FROM data ORDER BY record_id",
            &rows
        )
        .unwrap(),
        "n\r\n5\r\n5\r\n"
    );

    let mut paths = PathHash::new();
    let check = |paths: &PathHash, expected| {
        let value = Robj::PathHash(Box::new(paths.clone()));
        assert_eq!(
            csv(
                "SELECT value_length AS n FROM data WHERE value_length>=0",
                &[record(b"k", &value, 0)]
            )
            .unwrap(),
            format!("n\r\n{expected}\r\n")
        );
    };
    paths.set_pairs(
        b"p1",
        &[(Bytes::from_static(b"a"), Bytes::from_static(b"bc"))],
        512,
        64,
    );
    check(&paths, 5);
    paths.set_pairs(
        b"p2",
        &[(Bytes::from_static(b"x"), Bytes::from_static(b"yy"))],
        512,
        64,
    );
    check(&paths, 10);
    paths.set_pairs(
        b"p1",
        &[
            (Bytes::from_static(b"a"), Bytes::from_static(b"1234")),
            (Bytes::from_static(b"b"), Bytes::from_static(b"z")),
        ],
        0,
        64,
    );
    check(&paths, 14);
    assert_eq!(paths.delete_fields(b"p1", &[Bytes::from_static(b"a")]), 1);
    check(&paths, 9);
    assert_eq!(paths.delete_prefix(b"p2"), 1);
    check(&paths, 4);
}

#[test]
fn invalid_plans_are_rejected_without_records() {
    for sql in [
        "SELECT unknown FROM rdb",
        "SELECT mystery(key) FROM rdb",
        "SELECT key, COUNT(*) FROM rdb",
        "SELECT key FROM rdb GROUP BY db",
        "SELECT SUM(COUNT(*)) FROM rdb",
        "SELECT key FROM rdb WHERE SUM(db)>0",
        "SELECT key FROM rdb GROUP BY COUNT(*)",
        "SELECT SUM(*) FROM rdb",
        "SELECT key FROM rdb ORDER BY missing",
        "SELECT length() FROM rdb",
        "SELECT COUNT(DISTINCT db) FROM rdb",
        "SELECT COUNT(*) FILTER(WHERE db=0) FROM rdb",
        "SELECT COUNT(*) OVER() FROM rdb",
        "SELECT * FROM other",
        "SELECT * FROM rdb JOIN rdb b ON rdb.db=b.db",
        "SELECT * FROM rdb, rdb b",
        "SELECT * FROM (SELECT * FROM rdb) b",
        "WITH b AS (SELECT * FROM rdb) SELECT * FROM b",
        "SELECT (SELECT db FROM rdb) FROM rdb",
        "SELECT db FROM rdb UNION SELECT db FROM rdb",
        "SELECT DISTINCT db FROM rdb",
        "SELECT * INTO output FROM rdb",
        "DELETE FROM rdb",
        "UPDATE rdb SET db=1",
        "SELECT * FROM rdb; SELECT * FROM rdb",
        "SELECT * FROM rdb LIMIT -1",
        "SELECT * FROM rdb LIMIT 1.0",
        "SELECT * FROM rdb LIMIT 1 OFFSET 1",
        "SELECT * FROM rdb FOR UPDATE",
        "SELECT * FROM rdb GROUP BY ALL",
        "SELECT * FROM rdb WHERE db IN (db)",
        "SELECT * FROM rdb WHERE db IN (SELECT db FROM rdb)",
        "SELECT * EXCLUDE key FROM rdb",
        "SELECT db FROM rdb ORDER BY db WITH FILL",
        "SELECT * FROM rdb TABLESAMPLE BERNOULLI (10)",
        "SELECT * FROM rdb QUALIFY db=0",
        "SELECT * FROM rdb LIMIT ALL",
    ] {
        assert!(Query::parse(sql).is_err(), "Accepted invalid query: {sql}");
    }
}

#[test]
fn grouping_aliases_and_expression_coverage() {
    let value = Robj::string("Hello World");
    let records = [
        record(b"a:1", &value, 1),
        record(b"b:2", &value, 2),
        record(b"a:3", &value, 3),
    ];
    assert_eq!(
        csv("SELECT split_part(key, ':', 1) AS prefix, SUM(rdb_bytes) AS bytes FROM rdb GROUP BY prefix HAVING bytes>20 ORDER BY bytes DESC", &records).unwrap(),
        "prefix,bytes\r\na,40\r\n"
    );
    assert!(Query::parse("SELECT key FROM rdb GROUP BY split_part(key, ':', 1)").is_err());
    assert!(Query::parse("SELECT db+1 FROM rdb GROUP BY db+1").is_ok());
    assert!(Query::parse("SELECT db+1 FROM rdb GROUP BY db").is_ok());
    assert!(Query::parse("SELECT db FROM rdb GROUP BY db+1").is_err());
    assert!(Query::parse("SELECT (db+1.0)/2 FROM rdb GROUP BY db+1").is_err());
    assert!(Query::parse("SELECT (db+1)/2 FROM rdb GROUP BY db+1.0").is_err());
}

#[test]
fn binary_fields_and_original_encoding() {
    let value = Robj::string("Hello World");
    let mut row = record(b"\xff", &value, 1);
    row.object_type = 0;
    row.expire_at_ms = Some(999);
    assert_eq!(
        csv("SELECT key,key_raw,value,encoding,expired,ttl_ms,source_rdb_bytes FROM rdb", &[row]).unwrap(),
        "key,key_raw,value,encoding,expired,ttl_ms,source_rdb_bytes\r\n,ff,\"\"\"Hello World\"\"\",string,1,-1,20\r\n"
    );
}

#[test]
fn predicates_case_and_scalar_functions() {
    let value = Robj::string("abc");
    let rows = [record(b"user_1", &value, 1), record(b"User_2", &value, 2)];
    assert_eq!(
        csv("SELECT CASE WHEN db BETWEEN 0 AND 1 THEN substr(key,1,4)||':'||CAST(record_id AS TEXT) ELSE 'x' END AS label, hex(value) AS h, length(value) AS n, coalesce(ttl_ms,7) AS t, round(1.25,1) AS r FROM rdb WHERE key LIKE 'user_%' AND db IN (0,1,NULL)", &rows).unwrap(),
        "label,h,n,t,r\r\nuser:1,2261626322,5,7,1.3\r\n"
    );
    assert_eq!(csv("SELECT NOT NULL AS a,NULL AND FALSE AS b,NULL OR TRUE AS c,NULL IN(1,NULL) AS d FROM rdb LIMIT 1", &rows).unwrap(), "a,b,c,d\r\n,0,1,\r\n");
}

#[test]
fn review_eval_reclaims_sequential_long_key_function_arguments() {
    let key = vec![b'x'; 24 * 1024 * 1024];
    let value = Robj::string("v");
    let rows = [record(&key, &value, 0)];
    for predicate in [
        "length(key)>0 AND length(key)>1 AND length(key)>2",
        "CASE WHEN length(key)=0 THEN 0 WHEN length(key)=1 THEN 0 WHEN length(key)>2 THEN 1 END",
        "length(key)+length(key)+length(key)>0",
        "round(length(key),length(key)-25165824)>0 AND length(key)>0",
    ] {
        assert_eq!(
            csv(
                &format!("SELECT COUNT(*) AS n FROM data WHERE {predicate}"),
                &rows,
            )
            .unwrap(),
            "n\r\n1\r\n",
            "{predicate}",
        );
    }
}

#[test]
fn review_eval_reclaims_consumed_in_and_case_text_conditions() {
    use expr::Node;

    let key = vec![b'x'; 24 * 1024 * 1024];
    let value = Robj::string("v");
    let rows = [record(&key, &value, 0)];
    for expression in [
        "CASE 'missing' WHEN key THEN 0 WHEN key THEN 0 WHEN key THEN 0 ELSE 1 END",
        "CASE key WHEN CASE WHEN length(key)>0 THEN key ELSE '' END THEN 1 ELSE 0 END",
    ] {
        assert_eq!(
            csv(&format!("SELECT {expression} AS n FROM data"), &rows,).unwrap(),
            "n\r\n1\r\n",
            "{expression}",
        );
    }
    let mut eval = record_eval(&rows[0], MEMORY_LIMIT);
    assert_eq!(
        eval.eval(&Node::In(
            Box::new(Node::Constant(Cell::Text("missing".into()))),
            vec![Node::Column(2); 3],
            true,
        ))
        .unwrap(),
        Cell::Int(1),
    );
    assert_eq!(eval.budget.remaining(), MEMORY_LIMIT);
}

#[test]
fn review_eval_reclaims_substr_copies_but_keeps_long_json_cache() {
    let value = Robj::string_raw(vec![b'x'; 24 * 1024 * 1024]);
    let rows = [record(b"k", &value, 0)];
    assert_eq!(
        csv(
            "SELECT length(substr(value,1,24000000))+length(substr(value,1,24000000)) AS n FROM data",
            &rows,
        )
        .unwrap(),
        "n\r\n48000000\r\n",
    );
}

#[test]
fn review_eval_keeps_live_parents_and_rejects_real_memory_peaks() {
    use expr::{Function, Node};

    let key = vec![b'x'; 24 * 1024 * 1024];
    let value = Robj::string("v");
    for expression in [
        "length(key||key)",
        "length(hex(key))",
        "key,key,key",
        "split_part(key,key,CASE WHEN length(key)>0 THEN 1 END)",
        "CASE key WHEN hex(key) THEN 1 ELSE 0 END",
    ] {
        let mut query = Query::parse_at(&format!("SELECT {expression} FROM data"), 1000).unwrap();
        let error = query.push(&record(&key, &value, 0)).unwrap_err();
        assert!(
            error.contains("memory budget exceeded"),
            "{expression}: {error}"
        );
        assert!(query.finish().is_err());
    }
    let row = record(&key, &value, 0);
    let mut eval = record_eval(&row, MEMORY_LIMIT);
    let error = eval
        .eval(&Node::In(
            Box::new(Node::Column(2)),
            vec![Node::Call(Function::Hex, vec![Node::Column(2)])],
            false,
        ))
        .unwrap_err();
    assert!(error.contains("memory budget exceeded"), "{error}");
    assert_eq!(eval.budget.remaining(), MEMORY_LIMIT);
}

#[test]
fn review_eval_settles_owned_returns_errors_and_cached_json() {
    use expr::{Function, Node, RecordOperator};
    use sqlparser::ast::UnaryOperator;
    use std::sync::Arc;

    let value = Robj::string("value");
    let row = record(b"key", &value, 0);
    let mut eval = Eval {
        source: RowSource::Data(&row),
        groups: &[],
        aggregates: &[],
        analysis_time_ms: 1000,
        budget: Budget::new(1024),
        value_length: None,
        value_json: None,
    };
    let output = eval
        .eval(&Node::Call(
            Function::Substr,
            vec![
                Node::Constant(Cell::Text("x".repeat(128))),
                Node::Constant(Cell::Int(1)),
                Node::Constant(Cell::Int(16)),
            ],
        ))
        .unwrap();
    assert_eq!(1024 - eval.budget.remaining(), output.payload_bytes());
    let owned_bytes = output.payload_bytes();
    let value_node = Node::Call(Function::Record(RecordOperator::Value), Vec::new());
    let first = eval.eval(&value_node).unwrap();
    let cached_bytes = first.payload_bytes();
    assert_eq!(1024 - eval.budget.remaining(), owned_bytes + cached_bytes);
    for _ in 0..3 {
        let other = eval.eval(&value_node).unwrap();
        assert!(matches!((&first, &other), (Cell::Json(a), Cell::Json(b)) if Arc::ptr_eq(a, b)));
        let length = eval
            .eval(&Node::Call(Function::Length, vec![value_node.clone()]))
            .unwrap();
        assert_eq!(length, Cell::Int(7));
        assert_eq!(1024 - eval.budget.remaining(), owned_bytes + cached_bytes);
    }
    assert!(eval
        .eval(&Node::Unary(UnaryOperator::Not, Box::new(Node::Column(2)),))
        .is_err());
    assert_eq!(1024 - eval.budget.remaining(), owned_bytes + cached_bytes);

    let mut fresh = record_eval(&row, 1024);
    assert!(fresh
        .eval(&Node::Unary(UnaryOperator::Not, Box::new(value_node),))
        .is_err());
    assert_eq!(
        1024 - fresh.budget.remaining(),
        fresh.value_json.as_ref().unwrap().capacity() + cell::JSON_OVERHEAD,
    );

    let groups = [first];
    let mut eval = Eval {
        source: RowSource::Group,
        groups: &groups,
        aggregates: &groups,
        analysis_time_ms: 1000,
        budget: Budget::new(0),
        value_length: None,
        value_json: None,
    };
    assert_eq!(eval.eval(&Node::Group(0)).unwrap(), groups[0]);
    assert_eq!(eval.eval(&Node::Aggregate(0)).unwrap(), groups[0]);
    assert_eq!(
        eval.eval(&Node::Constant(groups[0].clone())).unwrap(),
        groups[0],
    );
    assert_eq!(eval.budget.remaining(), 0);
}

#[test]
fn review_like_repeated_prefixes_and_unicode_keep_exact_results() {
    let value = Robj::string("v");
    let key = "x".repeat(128 * 1024);
    for pattern in [
        format!("%{}y", "x".repeat(16384)),
        format!("%{}y%", "x".repeat(16384)),
    ] {
        assert_eq!(
            csv(
                &format!("SELECT key LIKE '{pattern}' AS n FROM data"),
                &[record(key.as_bytes(), &value, 0)],
            )
            .unwrap(),
            "n\r\n0\r\n",
        );
    }
    for (text, pattern, is_match) in [
        ("", "", true),
        ("", "%%", true),
        ("", "_", false),
        ("abc", "abc", true),
        ("abc", "a%c", true),
        ("abc", "abc%abc", false),
        ("ababa", "%aba%ba", true),
        ("ababa", "%aba%aba", false),
        ("ababc", "%ab%bc", true),
        ("abc", "%b%", true),
        ("abc", "%%%a%%b%%%c%%", true),
        ("\u{4e2d}\u{6587}", "\u{4e2d}%\u{6587}", true),
        ("\u{4e2d}\u{6587}", "_\u{6587}", true),
        ("\u{4e2d}\u{6587}", "_", false),
        ("\u{4e2d}x\u{6587}", "%_\u{6587}", true),
        ("a\u{4e2d}bx\u{6587}", "%_\u{6587}", true),
    ] {
        let sql =
            format!("SELECT key LIKE '{pattern}' AS a,key NOT LIKE '{pattern}' AS b FROM data",);
        assert_eq!(
            csv(&sql, &[record(text.as_bytes(), &value, 0)]).unwrap(),
            format!("a,b\r\n{},{}\r\n", u8::from(is_match), u8::from(!is_match)),
            "{text:?} LIKE {pattern:?}",
        );
    }
    assert_eq!(
        csv(
            "SELECT NULL LIKE '%' AS a,key LIKE NULL AS b,NULL NOT LIKE '_' AS c FROM data",
            &[record(b"x", &value, 0)],
        )
        .unwrap(),
        "a,b,c\r\n,,\r\n",
    );
}

#[test]
fn review_like_underscore_work_limit_returns_terminal_error() {
    let key = "x".repeat(4096);
    let pattern = format!("%{}_y", "x".repeat(1024));
    let value = Robj::string("v");
    for operator in ["LIKE", "NOT LIKE"] {
        let mut query = Query::parse_at(
            &format!("SELECT key {operator} '{pattern}' FROM data"),
            1000,
        )
        .unwrap();
        let error = query.push(&record(key.as_bytes(), &value, 0)).unwrap_err();
        assert!(error.contains("LIKE work budget exceeded"), "{error}");
        assert!(query.finish().is_err());
    }
}

#[test]
fn review_like_small_unicode_patterns_match_reference() {
    use expr::Node;

    fn reference(text: &str, pattern: &str) -> bool {
        let Some(token) = pattern.chars().next() else {
            return text.is_empty();
        };
        let rest = &pattern[token.len_utf8()..];
        if token == '%' && reference(text, rest) {
            return true;
        }
        let Some(character) = text.chars().next() else {
            return false;
        };
        let next = &text[character.len_utf8()..];
        if token == '%' {
            reference(next, pattern)
        } else {
            (token == '_' || token == character) && reference(next, rest)
        }
    }

    fn words(alphabet: &[char]) -> Vec<String> {
        let mut all = vec![String::new()];
        let mut level = all.clone();
        for _ in 0..3 {
            let mut next = Vec::new();
            for word in &level {
                for character in alphabet {
                    next.push(format!("{word}{character}"));
                }
            }
            all.extend(next.iter().cloned());
            level = next;
        }
        all
    }

    let value = Robj::string("v");
    let patterns = words(&['a', '\u{4e2d}', '_', '%']);
    for text in words(&['a', '\u{4e2d}']) {
        let row = record(text.as_bytes(), &value, 0);
        let mut eval = record_eval(&row, 1024);
        for pattern in &patterns {
            for is_negated in [false, true] {
                let actual = eval
                    .eval(&Node::Like(
                        Box::new(Node::Column(2)),
                        Box::new(Node::Constant(Cell::Text(pattern.clone()))),
                        is_negated,
                    ))
                    .unwrap();
                assert_eq!(
                    actual,
                    Cell::Int(i64::from(reference(&text, pattern) != is_negated)),
                    "{text:?} LIKE {pattern:?}, negated: {is_negated}",
                );
                assert_eq!(eval.budget.remaining(), 1024);
            }
        }
    }
}

#[test]
fn checked_arithmetic_and_limit_keeps_scanning() {
    let value = Robj::string("abc");
    let rows = [record(b"a", &value, 1), record(b"b", &value, 2)];
    for sql in [
        "SELECT 9223372036854775807+1 FROM rdb",
        "SELECT 1/0 FROM rdb",
        "SELECT 1%0 FROM rdb",
        "SELECT 1e308*1e308 FROM rdb",
        "SELECT CAST('NaN' AS DOUBLE) FROM rdb",
        "SELECT 1/(2-record_id) FROM rdb LIMIT 1",
    ] {
        assert!(csv(sql, &rows).is_err(), "Expected evaluation error: {sql}");
    }
}

#[test]
fn stable_sort_and_null_placement() {
    let value = Robj::string("abc");
    let rows = [
        record(b"b", &value, 1),
        record(b"a", &value, 2),
        record(b"a", &value, 3),
        record(b"\xff", &value, 4),
    ];
    assert_eq!(
        csv(
            "SELECT record_id FROM rdb ORDER BY key ASC NULLS LAST",
            &rows
        )
        .unwrap(),
        "record_id\r\n2\r\n3\r\n1\r\n4\r\n"
    );
    assert_eq!(
        csv(
            "SELECT record_id FROM rdb ORDER BY key DESC NULLS FIRST LIMIT 2",
            &rows
        )
        .unwrap(),
        "record_id\r\n4\r\n1\r\n"
    );
}

#[test]
fn sql_and_plan_limits_are_enforced() {
    assert!(Query::parse(&" ".repeat(65537)).is_err());
    assert!(Query::parse(&format!(
        "SELECT {} FROM rdb",
        "(".repeat(100) + "db" + &")".repeat(100)
    ))
    .is_err());
    assert!(Query::parse(&format!("SELECT {} FROM rdb", vec!["db"; 5000].join(","))).is_err());
}

#[test]
fn timestamp_is_fixed_and_expiration_boundary_is_strict() {
    let value = Robj::string("x");
    let mut row = record(b"k", &value, 1);
    row.expire_at_ms = Some(1000);
    assert_eq!(
        csv(
            "SELECT analysis_time_ms() AS t,ttl_ms,expired,elements FROM rdb",
            &[row]
        )
        .unwrap(),
        "t,ttl_ms,expired,elements\r\n1000,0,0,1\r\n"
    );
    assert_eq!(
        csv("SELECT analysis_time_ms() AS t,COUNT(*) AS n FROM rdb", &[]).unwrap(),
        "t,n\r\n1000,0\r\n"
    );
    let mut query = Query::parse_at("SELECT COUNT(*) FROM rdb", 999).unwrap();
    assert!(query.push(&record(b"k", &value, 1)).is_err());
    assert!(query.finish().is_err());
}

#[test]
fn output_formats_escape_headers_and_cells() {
    let value = Robj::string("x");
    let row = record(b"a,\"b\"\t\r\n\0\x1b\\", &value, 1);
    let mut query = Query::parse_at("SELECT key AS \"h,a\",key_raw FROM rdb", 1000).unwrap();
    query.push(&row).unwrap();
    let result = query.finish().unwrap();
    let mut output = Vec::new();
    result.write(QueryFormat::Csv, &mut output).unwrap();
    assert_eq!(
        String::from_utf8(output).unwrap(),
        "\"h,a\",key_raw\r\n\"a,\"\"b\"\"\t\r\n\0\x1b\\\",612c226222090d0a001b5c\r\n"
    );
    let mut output = Vec::new();
    result.write(QueryFormat::Tsv, &mut output).unwrap();
    assert_eq!(
        String::from_utf8(output).unwrap(),
        "h,a\tkey_raw\na,\"b\"\\t\\r\\n\\0\\x1b\\\\\t612c226222090d0a001b5c\n"
    );
    let mut output = Vec::new();
    result.write(QueryFormat::Table, &mut output).unwrap();
    let output = String::from_utf8(output).unwrap();
    assert!(output.contains("\\t\\r\\n\\0\\x1b\\\\"));
    assert!(!output.contains('\x1b'));
}

#[test]
fn unordered_limit_retention_stays_within_budget() {
    let value = Robj::string_raw(vec![b'x'; 1024]);
    for limit in [0, 1, 100] {
        let sql = format!("SELECT * FROM data LIMIT {limit}");
        let mut query = Query::parse_at_with_memory_limit(&sql, 1000, 1024 * 1024).unwrap();
        for id in 0..10_000 {
            query.push(&record(b"k", &value, id)).unwrap();
        }
        let result = query.finish().unwrap();
        assert_eq!(result.rows.len(), limit);
        for (id, row) in result.rows.iter().enumerate() {
            assert_eq!(row.values[0], Cell::Int(id as i64));
        }
    }
}

#[test]
fn unordered_limit_retention_keeps_late_projection_errors_terminal() {
    let value = Robj::string("x");
    for limit in [0, 1] {
        let sql = format!("SELECT 1/(2-record_id) FROM data LIMIT {limit}");
        let mut query = Query::parse_at(&sql, 1000).unwrap();
        query.push(&record(b"k", &value, 0)).unwrap();
        query.push(&record(b"k", &value, 1)).unwrap();
        assert!(query.push(&record(b"k", &value, 2)).is_err());
        assert!(query.finish().is_err());
    }
}

#[test]
fn query_memory_limits_are_independent_for_results_and_groups() {
    let value = Robj::string_raw(vec![b'x'; 128 * 1024]);
    for sql in [
        "SELECT value FROM data",
        "SELECT record_id,MIN(value) FROM data GROUP BY record_id",
    ] {
        let mut small = Query::parse_at_with_memory_limit(sql, 1000, 1024 * 1024).unwrap();
        let mut large = Query::parse_at_with_memory_limit(sql, 1000, 4 * 1024 * 1024).unwrap();
        let mut has_small_failed = false;
        for id in 0..10 {
            let row = record(b"k", &value, id);
            large.push(&row).unwrap();
            if !has_small_failed {
                has_small_failed = small.push(&row).is_err();
            }
        }
        assert!(has_small_failed, "{sql}");
        assert!(small.finish().is_err());
        assert_eq!(large.finish().unwrap().rows.len(), 10, "{sql}");
    }
}

#[test]
fn query_plan_uses_the_configured_memory_limit() {
    let sql = "SELECT key FROM data";
    let required = Plan::parse(sql).unwrap().memory_bytes;
    let error = match Query::parse_at_with_memory_limit(sql, 1000, required - 1) {
        Ok(_) => panic!("An undersized plan budget must fail"),
        Err(error) => error,
    };
    assert!(
        error.contains("Query plan memory budget exceeded"),
        "{error}"
    );
    assert!(Query::parse_at_with_memory_limit(sql, 1000, required).is_ok());
}

#[test]
fn stored_output_and_group_accumulators_enforce_real_budget() {
    let value = Robj::string_raw(vec![b'x'; 512 * 1024]);
    for sql in [
        "SELECT value FROM rdb",
        "SELECT record_id,MIN(value) FROM rdb GROUP BY record_id",
    ] {
        let mut query = Query::parse_at(sql, 1000).unwrap();
        let mut failed = false;
        for id in 0..150 {
            if query.push(&record(b"k", &value, id)).is_err() {
                failed = true;
                break;
            }
        }
        assert!(failed, "Expected real 64 MiB budget failure for {sql}");
        assert!(query.finish().is_err());
    }
    let mut query = Query::parse_at("SELECT COUNT(*) AS n FROM rdb", 1000).unwrap();
    for id in 0..1000 {
        query.push(&record(b"k", &value, id)).unwrap();
    }
    assert!(query.memory_bytes < 1024);
    let mut output = Vec::new();
    query
        .finish()
        .unwrap()
        .write(QueryFormat::Csv, &mut output)
        .unwrap();
    assert_eq!(output, b"n\r\n1000\r\n");
}

#[test]
fn aggregate_nulls_overflow_and_mixed_sort_types() {
    let value = Robj::string("x");
    let rows = [record(b"a", &value, 1), record(b"b", &value, 2)];
    assert_eq!(csv("SELECT COUNT(NULL) AS n,SUM(NULL) AS s,MIN(NULL) AS lo,MAX(NULL) AS hi,AVG(NULL) AS a FROM rdb", &rows).unwrap(),
        "n,s,lo,hi,a\r\n0,,,,\r\n");
    assert!(csv("SELECT SUM(9223372036854775807) FROM rdb", &rows).is_err());
    assert!(csv(
        "SELECT record_id FROM rdb ORDER BY CASE WHEN record_id=1 THEN 1 ELSE 'a' END",
        &rows
    )
    .is_err());
    assert_eq!(
        csv("SELECT AVG(record_id) AS a FROM rdb", &rows).unwrap(),
        "a\r\n1.5\r\n"
    );
    assert_eq!(
        csv(
            "SELECT CAST(-9223372036854775808 AS INTEGER) AS n FROM rdb LIMIT 1",
            &rows
        )
        .unwrap(),
        "n\r\n-9223372036854775808\r\n"
    );
}

#[test]
fn substring_before_first_character_has_a_clipped_span() {
    let value = Robj::string("abc");
    let rows = [record(b"abcd", &value, 1)];
    assert_eq!(csv("SELECT substr(key,0,0) AS a,substr(key,-2,1) AS b,substr(key,0,2) AS c,substr(value,0,0) AS d FROM rdb", &rows).unwrap(),
        "a,b,c,d\r\n,,a,\r\n");
}

#[test]
fn hexadecimal_output_is_streamed_in_small_chunks() {
    struct ChunkWriter(usize);
    impl std::io::Write for ChunkWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > 1024 {
                return Err(std::io::Error::other("Oversized output chunk"));
            }
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let value = Robj::string_raw(vec![b'x'; 1024 * 1024]);
    let mut query = Query::parse_at("SELECT key_raw AS value FROM rdb", 1000).unwrap();
    query.push(&record(value.as_bytes(), &value, 1)).unwrap();
    let result = query.finish().unwrap();
    let mut writer = ChunkWriter(0);
    result.write(QueryFormat::Csv, &mut writer).unwrap();
    assert_eq!(writer.0, 2 * 1024 * 1024 + 9);
    result.write(QueryFormat::Tsv, &mut writer).unwrap();
    result.write(QueryFormat::Table, &mut writer).unwrap();
}

#[test]
fn review_group_by_prefers_source_columns_over_same_named_aliases() {
    let value = Robj::string("x");
    let rows = [
        record(b"a:1", &value, 1),
        record(b"a:2", &value, 2),
        record(b"b:1", &value, 3),
    ];
    assert_eq!(
        csv(
            "SELECT substr(key,1,1) AS key,COUNT(*) AS n FROM rdb GROUP BY key ORDER BY key,n",
            &rows,
        )
        .unwrap(),
        "key,n\r\na,1\r\na,1\r\nb,1\r\n"
    );
    assert_eq!(
        csv(
            "SELECT substr(key,1,1) AS prefix,COUNT(*) AS n FROM rdb GROUP BY prefix ORDER BY prefix",
            &rows,
        )
        .unwrap(),
        "prefix,n\r\na,2\r\nb,1\r\n"
    );
}

#[test]
fn review_order_by_ordinals_reference_projection_columns() {
    let value = Robj::string("x");
    let mut rows = [
        record(b"a", &value, 1),
        record(b"b", &value, 2),
        record(b"c", &value, 3),
    ];
    for (row, bytes) in rows.iter_mut().zip([10, 30, 20]) {
        row.rdb_bytes = bytes;
    }
    assert_eq!(
        csv(
            "SELECT key,rdb_bytes FROM rdb ORDER BY 2 DESC LIMIT 2",
            &rows,
        )
        .unwrap(),
        "key,rdb_bytes\r\nb,30\r\nc,20\r\n"
    );
    assert_eq!(
        csv(
            "SELECT db,COUNT(*) AS n FROM rdb GROUP BY 1 ORDER BY 2 DESC",
            &rows,
        )
        .unwrap(),
        "db,n\r\n0,3\r\n"
    );
    for sql in [
        "SELECT key FROM rdb ORDER BY 0",
        "SELECT key FROM rdb ORDER BY 2",
        "SELECT key FROM rdb ORDER BY -1",
        "SELECT COUNT(*) FROM rdb GROUP BY 1",
        "SELECT db FROM rdb GROUP BY 0",
        "SELECT db FROM rdb GROUP BY 2",
    ] {
        assert!(Query::parse(sql).is_err(), "{sql}");
    }
}

#[test]
fn review_alias_constant_copies_are_budgeted_before_expansion() {
    let sql = format!(
        "SELECT '{}' AS a FROM rdb GROUP BY {}",
        "x".repeat(56000),
        vec!["a"; 2000].join(",")
    );
    assert!(sql.len() < 65536);
    assert!(Query::parse(&sql).is_err());
    let sql = format!(
        "SELECT '{}' AS a FROM rdb GROUP BY {}",
        "x".repeat(32000),
        vec!["a"; 1500].join(",")
    );
    let mut query = Query::parse_at(&sql, 1000).unwrap();
    let value = Robj::string("x");
    assert!(query.push(&record(b"k", &value, 1)).is_err());
    assert!(query.finish().is_err());
}

#[test]
fn review_aggregate_arguments_always_resolve_input_columns() {
    let value = Robj::string("x");
    let rows = [record(b"a", &value, 1), record(b"b", &value, 2)];
    assert_eq!(
        csv(
            "SELECT SUM(rdb_bytes) AS rdb_bytes FROM rdb HAVING SUM(rdb_bytes)>0 ORDER BY SUM(rdb_bytes)",
            &rows,
        )
        .unwrap(),
        "rdb_bytes\r\n40\r\n"
    );
    assert_eq!(
        csv(
            "SELECT 1 AS rdb_bytes,SUM(rdb_bytes) AS n FROM rdb HAVING SUM(rdb_bytes)>30",
            &rows,
        )
        .unwrap(),
        "rdb_bytes,n\r\n1,40\r\n"
    );
}
