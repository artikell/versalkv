use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static NEXT_DIRECTORY_ID: AtomicU64 = AtomicU64::new(0);
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock should follow the Unix epoch")
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "versal-checker-cli-{}-{}-{}",
            std::process::id(),
            nonce,
            NEXT_DIRECTORY_ID.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).expect("checker test directory should be creatable");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn check_aof_process_reports_valid_file_and_success_exit() {
    let directory = TempDir::new();
    let path = directory.path().join("appendonly.aof");
    fs::write(&path, b"*1\r\n$4\r\nPING\r\n").unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-aof"))
        .arg(&path)
        .output()
        .expect("versal-check-aof should run");

    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.starts_with("Start checking Old-Style AOF\n"));
    assert!(stdout.contains("AOF analyzed:"));
    assert!(stdout.contains(&format!("AOF {} is valid", path.display())));
    assert!(output.stderr.is_empty());
}

#[test]
fn check_rdb_quicklist_encoded_nodes_preserve_metadata_and_list_values() {
    let directory = TempDir::new();
    let input = directory.path().join("dump.rdb");
    for (kind, node) in [
        (
            14,
            vec![17, 0, 0, 0, 13, 0, 0, 0, 2, 0, 0, 1, b'x', 3, 1, b'y', 255],
        ),
        (18, vec![13, 0, 0, 0, 2, 0, 129, b'x', 2, 129, b'y', 2, 255]),
    ] {
        let mut data = b"REDIS0011\xfa\x03lua\x08return 1".to_vec();
        data.extend_from_slice(&[kind, 1, b'k', 1]);
        if kind == 18 {
            data.push(2);
        }
        data.extend_from_slice(&[
            0xc3,
            (node.len() + 1) as u8,
            node.len() as u8,
            (node.len() - 1) as u8,
        ]);
        data.extend_from_slice(&node);
        data.push(255);
        data.extend_from_slice(&[0; 8]);
        fs::write(&input, data).unwrap();
        for (sql, expected) in [
            (
                "SELECT type,key,value FROM meta WHERE key='lua' OR key='lua_scripts'",
                "type,key,value\r\naux,lua,return 1\r\nrdb,lua_scripts,1\r\n",
            ),
            (
                "SELECT elements,value() AS value,value_length() AS length FROM data",
                "elements,value,length\r\n2,\"[\"\"x\"\",\"\"y\"\"]\",2\r\n",
            ),
        ] {
            let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
                .arg(&input)
                .args(["--sql", sql, "--format", "csv"])
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "type {kind}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(output.stderr.is_empty());
            assert_eq!(output.stdout, expected.as_bytes());
        }
    }
}

#[test]
fn check_rdb_sql_value_operator_is_required_for_json_in_wildcard_queries() {
    let directory = TempDir::new();
    let input = directory.path().join("dump.rdb");
    let mut data = b"REDIS0004\x00\x01k\x80".to_vec();
    data.extend_from_slice(&(512u32 * 1024).to_be_bytes());
    data.resize(data.len() + 512 * 1024, 0);
    data.push(0xff);
    fs::write(&input, data).unwrap();
    for sql in ["SELECT * FROM data", "SELECT d.* FROM data AS d"] {
        let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
            .env("VERSAL_RDB_QUERY_MEMORY_MB", "1")
            .arg(&input)
            .args(["--sql", sql, "--format", "csv"])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{sql}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stderr.is_empty());
        let text = std::str::from_utf8(&output.stdout).unwrap();
        let headers: Vec<_> = text.lines().next().unwrap().split(',').collect();
        assert_eq!(headers.len(), 14);
        assert!(!headers.contains(&"value"));
    }
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .env("VERSAL_RDB_QUERY_MEMORY_MB", "1")
        .arg(&input)
        .args([
            "--sql",
            "SELECT *,value() AS value FROM data",
            "--format",
            "csv",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("memory budget exceeded"));
}

#[test]
fn check_rdb_sql_unordered_limit_retention_stays_within_budget() {
    let directory = TempDir::new();
    let input = directory.path().join("dump.rdb");
    let mut data = b"REDIS0004".to_vec();
    for _ in 0..2000 {
        data.extend_from_slice(b"\x00\x01k\x80");
        data.extend_from_slice(&2048u32.to_be_bytes());
        data.resize(data.len() + 2048, b'a');
    }
    data.push(0xff);
    fs::write(&input, data).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .env("VERSAL_RDB_QUERY_MEMORY_MB", "1")
        .arg(&input)
        .args(["--sql", "select * from data limit 100", "--format", "csv"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    let text = std::str::from_utf8(&output.stdout).unwrap();
    assert_eq!(text.lines().count(), 101);
    for (id, line) in text.lines().skip(1).enumerate() {
        assert_eq!(line.split(',').next().unwrap(), id.to_string());
    }
}

#[test]
fn check_rdb_sql_unordered_limit_retention_preserves_tail_validation() {
    let directory = TempDir::new();
    let input = directory.path().join("dump.rdb");
    let report = directory.path().join("result.csv");
    let mut data = b"REDIS0004".to_vec();
    for _ in 0..200 {
        data.extend_from_slice(b"\x00\x01k\x01v");
    }
    data.push(127);
    fs::write(&input, data).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .env("VERSAL_RDB_QUERY_MEMORY_MB", "1")
        .arg(&input)
        .args(["--sql", "SELECT * FROM data LIMIT 100", "--output"])
        .arg(&report)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("Invalid object type: 127"));
    assert!(!report.exists());
}

#[test]
fn check_rdb_sql_memory_env_rejects_invalid_values_before_reading_input() {
    let directory = TempDir::new();
    let input = directory.path().join("missing.rdb");
    for value in [
        "",
        "0",
        "-1",
        "+1",
        "1.5",
        "1GiB",
        " 64",
        "64 ",
        "18446744073709551615",
        "18446744073709551616",
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
            .env("VERSAL_RDB_QUERY_MEMORY_MB", value)
            .arg(&input)
            .args(["--sql", "SELECT COUNT(*) FROM data"])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "{value:?}");
        assert!(output.stdout.is_empty());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("VERSAL_RDB_QUERY_MEMORY_MB"),
            "{value:?}: {stderr}"
        );
        assert!(!stderr.contains("Cannot read"), "{value:?}: {stderr}");
    }
}

#[cfg(unix)]
#[test]
fn check_rdb_sql_memory_env_rejects_non_utf8_values() {
    use std::os::unix::ffi::OsStrExt;
    let directory = TempDir::new();
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .env(
            "VERSAL_RDB_QUERY_MEMORY_MB",
            std::ffi::OsStr::from_bytes(b"\xff"),
        )
        .arg(directory.path().join("missing.rdb"))
        .args(["--sql", "SELECT COUNT(*) FROM data"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("VERSAL_RDB_QUERY_MEMORY_MB"));
}

#[test]
fn check_rdb_sql_memory_env_can_lower_the_default_budget() {
    let directory = TempDir::new();
    let input = directory.path().join("dump.rdb");
    let length = 2 * 1024 * 1024;
    let mut data = b"REDIS0004\x00\x01k\x80".to_vec();
    data.extend_from_slice(&(length as u32).to_be_bytes());
    data.resize(data.len() + length, b'a');
    data.push(0xff);
    fs::write(&input, data).unwrap();

    for (limit, should_succeed) in [(None, true), (Some("1"), false), (Some("4"), true)] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"));
        command.env_remove("VERSAL_RDB_QUERY_MEMORY_MB");
        if let Some(limit) = limit {
            command.env("VERSAL_RDB_QUERY_MEMORY_MB", limit);
        }
        let output = command
            .arg(&input)
            .args(["--sql", "SELECT value FROM data", "--format", "csv"])
            .output()
            .unwrap();
        assert_eq!(
            output.status.success(),
            should_succeed,
            "{limit:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        if should_succeed {
            assert!(output.stderr.is_empty());
            assert!(output.stdout.len() > length);
        } else {
            assert!(output.stdout.is_empty());
            assert!(String::from_utf8_lossy(&output.stderr).contains("memory budget exceeded"));
        }
    }
}

#[test]
fn check_rdb_sql_memory_env_allows_json_above_the_default_budget() {
    let directory = TempDir::new();
    let input = directory.path().join("dump.rdb");
    let report = directory.path().join("result.csv");
    let length = 12 * 1024 * 1024;
    let mut data = b"REDIS0004\x00\x01k\x80".to_vec();
    data.extend_from_slice(&(length as u32).to_be_bytes());
    data.resize(data.len() + length, 0);
    data.push(0xff);
    fs::write(&input, data).unwrap();

    for (limit, should_succeed) in [(None, false), (Some("128"), true)] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"));
        command.env_remove("VERSAL_RDB_QUERY_MEMORY_MB");
        if let Some(limit) = limit {
            command.env("VERSAL_RDB_QUERY_MEMORY_MB", limit);
        }
        let output = command
            .arg(&input)
            .args([
                "--sql",
                "SELECT value FROM data",
                "--format",
                "csv",
                "--output",
            ])
            .arg(&report)
            .output()
            .unwrap();
        assert_eq!(
            output.status.success(),
            should_succeed,
            "{limit:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stdout.is_empty());
        if should_succeed {
            assert!(output.stderr.is_empty());
            assert!(fs::metadata(&report).unwrap().len() > 64 * 1024 * 1024);
        } else {
            assert!(!report.exists());
            assert!(String::from_utf8_lossy(&output.stderr).contains("memory budget exceeded"));
        }
    }
}

#[test]
fn check_rdb_sql_memory_env_does_not_affect_integrity_checks() {
    let directory = TempDir::new();
    let input = directory.path().join("dump.rdb");
    fs::write(&input, b"REDIS0004\xff").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .env("VERSAL_RDB_QUERY_MEMORY_MB", "invalid")
        .arg(&input)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn check_rdb_sql_selects_data_and_meta_as_separate_tables() {
    let directory = TempDir::new();
    let path = directory.path().join("dump.rdb");
    let data = b"REDIS0005\xfa\x08used-mem\x041024\x00\x01k\x01v\xff\0\0\0\0\0\0\0\0";
    fs::write(&path, data).unwrap();
    for (sql, expected) in [
        (
            "SELECT d.key AS key,value_bytes() AS bytes FROM data AS d",
            "key,bytes\r\nk,2\r\n".to_string(),
        ),
        (
            "SELECT m.type AS type,m.key AS key,value FROM meta AS m WHERE key IN ('version','used-mem') ORDER BY type",
            "type,key,value\r\naux,used-mem,1024\r\nrdb,version,5\r\n".to_string(),
        ),
        (
            "SELECT type,COUNT(*) AS n,SUM(CAST(value AS INTEGER)) AS bytes FROM meta WHERE type='aux' GROUP BY type HAVING n=1 ORDER BY bytes",
            "type,n,bytes\r\naux,1,1024\r\n".to_string(),
        ),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
            .arg(&path)
            .args(["--sql", sql, "--format", "csv"])
            .output()
            .unwrap();
        assert!(output.status.success(), "{sql}: {}", String::from_utf8_lossy(&output.stderr));
        assert_eq!(output.stdout, expected.as_bytes(), "{sql}");
        assert!(output.stderr.is_empty());
    }
}

#[test]
fn check_rdb_sql_meta_preserves_duplicate_and_binary_aux_entries() {
    let directory = TempDir::new();
    let path = directory.path().join("dump.rdb");
    fs::write(
        &path,
        b"REDIS0004\xfa\x08used-mem\x011\xfa\x08used-mem\x012\xfa\x01\xff\x02\xfe\0\xff",
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(&path)
        .args([
            "--sql",
            "SELECT * FROM meta WHERE type='aux'",
            "--format",
            "tsv",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout, b"type\tkey\tvalue\naux\tused-mem\t1\naux\tused-mem\t2\naux\t{\"$hex\":\"ff\"}\t{\"$hex\":\"fe00\"}\n");
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(&path)
        .args([
            "--sql",
            "SELECT value FROM meta WHERE type='aux' AND key='used-mem'",
            "--format",
            "csv",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout, b"value\r\n1\r\n2\r\n");
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(&path)
        .args([
            "--sql",
            "SELECT hex(key) AS k,hex(value) AS v FROM meta WHERE type='aux' AND hex(key)='ff'",
            "--format",
            "csv",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout, b"k,v\r\nff,fe00\r\n");
}

#[test]
fn check_rdb_sql_meta_returns_properties_for_an_empty_dataset() {
    let directory = TempDir::new();
    let path = directory.path().join("dump.rdb");
    fs::write(&path, b"REDIS0004\xff").unwrap();
    for (sql, expected) in [
        (
            "SELECT key,value FROM meta WHERE key IN ('version','keys') ORDER BY key",
            "key,value\r\nkeys,0\r\nversion,4\r\n",
        ),
        ("SELECT COUNT(*) AS n FROM meta", "n\r\n10\r\n"),
        ("SELECT COUNT(*) AS n FROM data", "n\r\n0\r\n"),
        ("SELECT * FROM meta WHERE type='aux'", "type,key,value\r\n"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
            .arg(&path)
            .args(["--sql", sql, "--format", "csv"])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{sql}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.stdout, expected.as_bytes());
    }
}

#[test]
fn check_rdb_sql_rejects_columns_and_operators_from_the_other_table() {
    let directory = TempDir::new();
    let path = directory.path().join("dump.rdb");
    fs::write(&path, b"REDIS0004\xff").unwrap();
    for sql in [
        "SELECT version FROM data",
        "SELECT db FROM meta",
        "SELECT version FROM meta",
        "SELECT mem FROM meta",
        "SELECT aux FROM meta",
        "SELECT value_bytes() FROM meta",
        "SELECT value_length FROM meta",
        "SELECT data.key FROM meta",
        "SELECT meta.* FROM data",
        "SELECT * FROM data,meta",
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
            .arg(&path)
            .args(["--sql", sql])
            .output()
            .unwrap();
        assert!(!output.status.success(), "{sql}");
        assert!(output.stdout.is_empty(), "{sql}");
    }
}

#[test]
fn check_rdb_sql_meta_validates_checksum_before_publishing_output() {
    let directory = TempDir::new();
    let path = directory.path().join("dump.rdb");
    let target = directory.path().join("meta.csv");
    fs::write(&path, b"REDIS0005\xff\x01\0\0\0\0\0\0\0").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(&path)
        .args([
            "--sql",
            "SELECT value FROM meta WHERE key='version' LIMIT 0",
            "--output",
        ])
        .arg(&target)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("CRC"));
    assert!(output.stdout.is_empty());
    assert!(!target.exists());
}

#[test]
fn check_rdb_sql_meta_uses_physical_and_logical_sizes_for_compressed_files() {
    use versal::foundation::io::compression::{StreamEncoder, StreamKind};
    let directory = TempDir::new();
    let path = directory.path().join("dump.rdb");
    let data = b"REDIS0005\xff\0\0\0\0\0\0\0\0";
    let mut encoder = StreamEncoder::new(StreamKind::Rdb, true, true);
    let mut compressed = encoder.flush_batch(data).unwrap();
    compressed.extend(encoder.finish().unwrap());
    fs::write(&path, &compressed).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(&path)
        .args([
            "--sql",
            "SELECT key,value FROM meta WHERE key IN ('version','physical_bytes','logical_bytes') ORDER BY key",
            "--format",
            "csv",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        output.stdout,
        format!(
            "key,value\r\nlogical_bytes,{}\r\nphysical_bytes,{}\r\nversion,5\r\n",
            data.len(),
            compressed.len()
        )
        .as_bytes()
    );
}

#[test]
fn check_rdb_process_reports_disabled_checksum_and_success_exit() {
    let directory = TempDir::new();
    let path = directory.path().join("dump.rdb");
    let mut bytes = b"REDIS0005\xff".to_vec();
    bytes.extend_from_slice(&0u64.to_le_bytes());
    fs::write(&path, bytes).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(&path)
        .output()
        .expect("versal-check-rdb should run");

    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("RDB file was saved with checksum disabled"));
    assert!(stdout.contains("\\o/ RDB looks OK! \\o/"));
    assert!(output.stderr.is_empty());
}

#[test]
fn check_rdb_help_succeeds_without_opening_an_input_file() {
    let directory = TempDir::new();
    let missing_path = directory.path().join("missing.rdb");
    for args in [
        vec!["-h"],
        vec!["--help"],
        vec![missing_path.to_str().unwrap(), "--help"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
            .args(args)
            .output()
            .expect("versal-check-rdb should run");

        assert!(output.status.success());
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(stdout.contains("Usage:"));
        for option in ["--help", "--version", "--stats", "--format", "--output"] {
            assert!(stdout.contains(option), "missing help for {option}");
        }
        assert!(stdout.contains("default: table"));
        assert!(stdout.contains("Only used with --stats"));
        assert!(stdout.contains("Examples:"));
        assert!(stdout.contains("FROM is required"));
        assert!(stdout.contains("SQL fields:"));
        for field in [
            "record_id",
            "db",
            "key",
            "key_raw",
            "type",
            "encoding",
            "value",
            "elements",
            "expire_at_ms",
            "ttl_ms",
            "expired",
            "rdb_bytes",
            "source_rdb_bytes",
            "key_bytes",
            "offset",
        ] {
            assert!(
                stdout.lines().any(|line| {
                    line.split_whitespace().next() == Some(field)
                        && line.split_whitespace().count() >= 4
                }),
                "missing field description for {field}"
            );
        }
        assert!(stdout.contains("SQL record operators:"));
        for operator in ["value()", "value_length()", "value_bytes()"] {
            assert!(
                stdout.lines().any(|line| {
                    line.split_whitespace().next() == Some(operator)
                        && line.split_whitespace().count() >= 4
                }),
                "missing record operator description for {operator}"
            );
        }
        let data_fields = stdout
            .split_once("SQL fields: data\n")
            .unwrap()
            .1
            .split_once("\nSQL fields: meta\n")
            .unwrap()
            .0;
        assert!(!data_fields
            .lines()
            .any(|line| line.split_whitespace().next() == Some("value")));
        assert!(stdout.contains("analysis_time_ms()"));
        assert!(stdout.contains("CAST(value() AS TEXT)"));
        assert!(stdout.contains("not runtime memory"));
        assert!(!stdout.contains("[info] Checking RDB file"));
        assert!(output.stderr.is_empty());
    }
}

#[test]
fn check_rdb_sql_groups_real_records_without_diagnostics_in_csv() {
    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("thirdparty/valkey/tests/assets/encodings.rdb");
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(&fixture)
        .args([
            "--sql",
            "SELECT type, COUNT(*) AS records, SUM(rdb_bytes) AS bytes \
             FROM rdb GROUP BY type ORDER BY bytes DESC, type",
            "--format",
            "csv",
        ])
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        output.stdout,
        b"type,records,bytes\r\nset,4,175\r\nlist,2,153\r\nzset,2,148\r\nhash,2,122\r\nstring,3,57\r\n"
    );
}

#[test]
fn check_rdb_sql_requires_from_before_opening_the_input_or_output() {
    let directory = TempDir::new();
    let input = directory.path().join("missing.rdb");
    let target = directory.path().join("result.csv");
    let rules = directory.path().join("query.sql");
    for sql in [
        "SELECT *",
        "SELECT 1",
        "SELECT key",
        "SELECT COUNT(*) AS n",
        "SELECT 'FROM data' AS text",
    ] {
        fs::write(&rules, sql).unwrap();
        for arguments in [
            vec!["--sql", sql],
            vec!["--sql-file", rules.to_str().unwrap()],
        ] {
            let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
                .arg(&input)
                .args(arguments)
                .arg("--output")
                .arg(&target)
                .output()
                .unwrap();
            assert!(!output.status.success(), "{sql}");
            assert!(output.stdout.is_empty(), "{sql}");
            assert!(
                String::from_utf8_lossy(&output.stderr).contains("FROM is required"),
                "{sql}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(!target.exists());
        }
    }
}

#[test]
fn check_rdb_sql_reads_string_values_from_the_file() {
    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("thirdparty/valkey/tests/assets/encodings.rdb");
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(fixture)
        .args([
            "--sql",
            "SELECT key, CAST(value AS TEXT) AS text FROM rdb \
             WHERE type = 'string' AND key = 'string'",
            "--format",
            "csv",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(
        output.stdout,
        b"key,text\r\nstring,\"\"\"Hello World\"\"\"\r\n"
    );
}

#[test]
fn check_rdb_sql_json_preserves_persisted_paths_and_stream_groups() {
    use bytes::Bytes;
    use versal::foundation::io::persistence::serialize_all;
    use versal::foundation::io::store::kv_engine::DbSet;
    use versal::foundation::io::store::structure::{
        path_hash::PathHash,
        stream::{StreamID, ValkeyStream},
    };
    use versal::foundation::io::store::Robj;

    let directory = TempDir::new();
    let input = directory.path().join("dump.rdb");
    let mut paths = PathHash::new();
    paths.set_pairs(
        b"p",
        &[(Bytes::from_static(b"f"), Bytes::from_static(b"\xff"))],
        512,
        64,
    );
    let mut stream = ValkeyStream::new();
    stream
        .append(
            StreamID::new(123, 4),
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
    stream.read_group_new(b"g", b"c", 1, false, 700).unwrap();
    let mut dbs = DbSet::new(1);
    let db = dbs.get_mut(0).unwrap();
    db.set(b"paths".to_vec(), Robj::PathHash(Box::new(paths)));
    db.set(b"stream".to_vec(), Robj::StreamListpack(Box::new(stream)));
    fs::write(&input, serialize_all(&dbs, 0)).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(input)
        .args([
            "--sql",
            "SELECT key,value FROM data ORDER BY key",
            "--format",
            "tsv",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8(output.stdout).unwrap();
    let rows: Vec<_> = text.lines().collect();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[1], "paths\t{\"p\":{\"f\":{\"$hex\":\"ff\"}}}");
    assert!(rows[2].contains("\"fields\":[[\"f\",\"1\"],[\"f\",{\"$hex\":\"ff\"}]]"));
    assert!(rows[2].contains("\"name\":\"g\""));
    assert!(rows[2].contains("\"consumer\":\"c\""));
    assert!(rows[2].contains("\"delivery_time_ms\":700"));
}

#[test]
fn check_rdb_sql_content_length_is_independent_of_hash_encoding() {
    use versal::foundation::io::store::structure::hash::HashLp;
    use versal::foundation::memory::value::HashOps;

    let directory = TempDir::new();
    let input = directory.path().join("dump.rdb");
    let mut packed = HashLp::new();
    packed.set(b"a", b"bc").unwrap();
    let mut data = b"REDIS0004\x04\x02h1\x01\x01a\x02bc\x10\x02h2".to_vec();
    data.push(packed.raw_bytes().len() as u8);
    data.extend_from_slice(packed.raw_bytes());
    data.push(0xff);
    fs::write(&input, data).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(input)
        .args([
            "--sql",
            "SELECT key,elements,value_length() AS value_length,value_bytes() AS value_bytes FROM data ORDER BY record_id",
            "--format",
            "csv",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        output.stdout,
        b"key,elements,value_length,value_bytes\r\nh1,1,3,6\r\nh2,1,3,15\r\n"
    );
}

#[test]
fn check_rdb_sql_content_length_excludes_expired_hash_field_metadata() {
    let directory = TempDir::new();
    let input = directory.path().join("dump.rdb");
    let mut data = b"VALKEY080\x16\x01h\x01\x01a\x02bc".to_vec();
    data.extend_from_slice(&0i64.to_le_bytes());
    data.push(0xff);
    data.extend_from_slice(&0u64.to_le_bytes());
    fs::write(&input, data).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(input)
        .args([
            "--sql",
            "SELECT elements,value_length,value_bytes FROM data",
            "--format",
            "csv",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        output.stdout,
        b"elements,value_length,value_bytes\r\n1,3,14\r\n"
    );
}

#[test]
fn check_rdb_sql_uses_logical_bytes_and_rejects_truncated_compressed_streams() {
    use versal::foundation::io::persistence::rdb::compression::encode_rdb_stream;

    let directory = TempDir::new();
    let input = directory.path().join("compressed.rdb");
    let report = directory.path().join("report.csv");
    let original = b"REDIS0004\x00\x01k\x01v\xff";
    for checksum in [false, true] {
        let compressed = encode_rdb_stream(original, checksum).unwrap();
        fs::write(&input, &compressed).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
            .arg(&input)
            .args([
                "--sql",
                "SELECT key, rdb_bytes, key_bytes, value_bytes FROM rdb",
                "--format",
                "csv",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            output.stdout,
            b"key,rdb_bytes,key_bytes,value_bytes\r\nk,5,2,2\r\n"
        );
        assert_eq!(fs::read(&input).unwrap(), compressed);
        fs::write(&input, &compressed[..compressed.len() - 1]).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
            .arg(&input)
            .args(["--sql", "SELECT COUNT(*) FROM rdb LIMIT 0", "--output"])
            .arg(&report)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert!(!report.exists());
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
    }
}

#[test]
fn check_rdb_sql_rejects_mutations_and_multiple_statements() {
    let directory = TempDir::new();
    let path = directory.path().join("dump.rdb");
    let original = b"REDIS0004\xff";
    fs::write(&path, original).unwrap();
    for sql in [
        "DELETE FROM rdb",
        "UPDATE rdb SET key = 'other'",
        "SELECT * FROM rdb; SELECT * FROM rdb",
        "SELECT * FROM rdb JOIN rdb AS other ON rdb.key = other.key",
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
            .arg(&path)
            .args(["--sql", sql])
            .output()
            .unwrap();
        assert!(!output.status.success(), "{sql}");
        assert!(output.stdout.is_empty(), "{sql}");
        assert_eq!(fs::read(&path).unwrap(), original);
    }
}

#[test]
fn check_rdb_sql_validates_the_file_even_with_limit_zero() {
    let directory = TempDir::new();
    let path = directory.path().join("broken.rdb");
    let mut data = b"REDIS0005\xff".to_vec();
    data.extend_from_slice(&1u64.to_le_bytes());
    fs::write(&path, data).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(path)
        .args(["--sql", "SELECT key FROM rdb LIMIT 0", "--format", "csv"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("CRC"));
}

#[test]
fn check_rdb_sql_output_cannot_overwrite_its_input() {
    let directory = TempDir::new();
    let path = directory.path().join("dump.rdb");
    let original = b"REDIS0004\xff";
    fs::write(&path, original).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(&path)
        .args(["--sql", "SELECT COUNT(*) FROM rdb", "--output"])
        .arg(&path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert_eq!(fs::read(&path).unwrap(), original);
    assert!(output.stdout.is_empty());
}

#[test]
fn check_rdb_sql_file_publishes_a_single_csv_after_validation() {
    let directory = TempDir::new();
    let input = directory.path().join("dump.rdb");
    let rules = directory.path().join("query.sql");
    let report = directory.path().join("report.csv");
    fs::write(&input, b"REDIS0004\x00\x01k\x01v\xff").unwrap();
    fs::write(&rules, "SELECT key, hex(value) AS value FROM rdb").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(&input)
        .arg("--sql-file")
        .arg(&rules)
        .args(["--format", "csv", "--output"])
        .arg(&report)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stdout.is_empty());
    assert_eq!(fs::read(&report).unwrap(), b"key,value\r\nk,227622\r\n");
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 3);
    fs::remove_file(&report).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(&input)
        .arg("--sql-file")
        .arg(&rules)
        .args(["--format", "csv", "--output"])
        .arg(&rules)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert_eq!(
        fs::read_to_string(&rules).unwrap(),
        "SELECT key, hex(value) AS value FROM rdb"
    );
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 2);
}

#[test]
fn check_rdb_sql_preserves_binary_and_duplicate_keys_with_absolute_ttl() {
    let directory = TempDir::new();
    let input = directory.path().join("dump.rdb");
    let mut data = b"REDIS0004\xfe\x02\xfc".to_vec();
    data.extend_from_slice(&0i64.to_le_bytes());
    data.extend_from_slice(b"\x00\x01\xff\x01v\x00\x01k\x01a\x00\x01k\x01b\xff");
    fs::write(&input, data).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(&input)
        .args([
            "--sql",
            "SELECT db, key, hex(key_raw) AS raw, expired, expire_at_ms \
             FROM rdb ORDER BY record_id",
            "--format",
            "csv",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(
        output.stdout,
        b"db,key,raw,expired,expire_at_ms\r\n2,,ff,1,0\r\n2,k,6b,0,\r\n2,k,6b,0,\r\n"
    );
}

#[test]
fn check_rdb_sql_formats_control_characters_without_extra_tsv_columns() {
    let directory = TempDir::new();
    let input = directory.path().join("dump.rdb");
    fs::write(&input, b"REDIS0004\x00\x03a\tb\x03x\ny\xff").unwrap();
    for (format, expected) in [
        ("csv", b"key,text\r\na\tb,\"\"\"x\\ny\"\"\"\r\n".as_slice()),
        ("tsv", b"key\ttext\na\\tb\t\"x\\\\ny\"\n".as_slice()),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
            .arg(&input)
            .args([
                "--sql",
                "SELECT key, CAST(value AS TEXT) AS text FROM rdb",
                "--format",
                format,
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.stdout, expected);
    }
}

#[test]
fn check_rdb_sql_checks_expressions_on_empty_inputs() {
    let directory = TempDir::new();
    let input = directory.path().join("dump.rdb");
    fs::write(&input, b"REDIS0004\xff").unwrap();
    for sql in [
        "SELECT unknown FROM rdb",
        "SELECT made_up(key) FROM rdb",
        "SELECT key, COUNT(*) FROM rdb",
        "SELECT key FROM rdb WHERE COUNT(*) > 0",
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
            .arg(&input)
            .args(["--sql", sql])
            .output()
            .unwrap();
        assert!(!output.status.success(), "{sql}");
        assert!(output.stdout.is_empty());
    }
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(&input)
        .args([
            "--sql",
            "SELECT COUNT(*) AS n, SUM(rdb_bytes) AS bytes FROM rdb",
            "--format",
            "csv",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(output.stdout, b"n,bytes\r\n0,\r\n");
}

#[test]
fn check_rdb_sql_rejects_excessive_inputs_without_panicking() {
    let directory = TempDir::new();
    let input = directory.path().join("dump.rdb");
    fs::write(&input, b"REDIS0004\xff").unwrap();
    let oversized = format!("SELECT '{}' FROM rdb", "a".repeat(65536));
    let nested = format!("SELECT {}1{} FROM rdb", "(".repeat(128), ")".repeat(128));
    for sql in [oversized, nested] {
        let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
            .arg(&input)
            .args(["--sql", &sql])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!stderr.contains("panicked"));
        assert!(stderr.contains("limit"), "{stderr}");
    }
}

#[test]
fn check_rdb_sql_rejects_conflicting_modes_and_formats() {
    let directory = TempDir::new();
    let input = directory.path().join("dump.rdb");
    fs::write(&input, b"REDIS0004\xff").unwrap();
    for arguments in [
        vec!["--sql", "SELECT key FROM rdb", "--stats"],
        vec!["--sql", "SELECT key FROM rdb", "--format", "info"],
        vec!["--sql", "SELECT key FROM rdb", "--sql-file", "query.sql"],
        vec!["--format", "tsv"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
            .arg(&input)
            .args(arguments)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
    }
}

#[test]
fn check_rdb_sql_expression_failure_does_not_publish_partial_rows() {
    let directory = TempDir::new();
    let input = directory.path().join("dump.rdb");
    let report = directory.path().join("report.csv");
    fs::write(&input, b"REDIS0004\x00\x01a\x01x\x00\x01b\x01y\xff").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-rdb"))
        .arg(&input)
        .args([
            "--sql",
            "SELECT key, 1 / (1 - record_id) AS ratio FROM rdb",
            "--format",
            "csv",
            "--output",
        ])
        .arg(&report)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(!report.exists());
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
}

#[test]
fn check_aof_declined_repair_keeps_abort_message_on_stdout() {
    let directory = TempDir::new();
    let path = directory.path().join("broken.aof");
    fs::write(&path, b"*1\r\n$4\r\nPING\r\nbroken").unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-aof"))
        .args(["--fix", path.to_str().unwrap()])
        .output()
        .expect("versal-check-aof should run");

    assert!(!output.status.success());
    assert!(String::from_utf8(output.stdout)
        .unwrap()
        .contains("Aborting..."));
    assert!(!String::from_utf8(output.stderr)
        .unwrap()
        .contains("Aborting..."));
}

#[test]
fn check_aof_timestamp_zero_checks_without_truncating() {
    let directory = TempDir::new();
    let path = directory.path().join("timestamp-zero.aof");
    let contents = b"#TS:10\r\n*1\r\n$4\r\nPING\r\n#TS:20\r\n";
    fs::write(&path, contents).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_versal-check-aof"))
        .args(["--truncate-to-timestamp", "0", path.to_str().unwrap()])
        .output()
        .expect("versal-check-aof should run");

    assert!(output.status.success());
    assert_eq!(fs::read(&path).unwrap(), contents);
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains(&format!("AOF {} is valid", path.display())));
    assert!(!stdout.contains("Successfully truncated"));
    assert!(!stdout.contains("Truncate nothing"));
    assert!(output.stderr.is_empty());
}
