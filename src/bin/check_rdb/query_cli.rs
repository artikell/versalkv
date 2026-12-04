use crate::check::visit_rdb_events_at;
use crate::cli::{RdbCheckOptions, RdbOutputFormat, RdbSqlInput};
use crate::query::{Query, QueryFormat, QueryResult, MEMORY_LIMIT};
use crate::state::state_now_ms;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

const MAX_SQL_BYTES: usize = 64 * 1024;
const MEMORY_ENV: &str = "VERSAL_RDB_QUERY_MEMORY_MB";
const MIB: usize = 1024 * 1024;

pub fn execute(options: &RdbCheckOptions, input: &RdbSqlInput) -> Result<(), String> {
    let memory_limit = read_memory_limit()?;
    let sql = read_sql(input)?;
    let analysis_time_ms = state_now_ms();
    let mut query = Query::parse_at_with_memory_limit(&sql, analysis_time_ms, memory_limit)?;
    let data = fs::read(&options.file)
        .map_err(|error| format!("Cannot read {}: {error}", options.file.display()))?;
    let report = visit_rdb_events_at(&data, analysis_time_ms, &mut |event| {
        query.push_event(event)
    })
    .map_err(|failure| {
        format!(
            "RDB {} at logical offset {}: {}",
            failure.phase.as_str(),
            failure.offset,
            failure.message
        )
    })?;
    query.complete_scan(&report.state, data.len() as u64)?;
    let result = query.finish()?;
    let format = match options.format {
        RdbOutputFormat::Table => QueryFormat::Table,
        RdbOutputFormat::Csv => QueryFormat::Csv,
        RdbOutputFormat::Tsv => QueryFormat::Tsv,
        RdbOutputFormat::Info => return Err("SQL queries do not support info format".into()),
    };
    if let Some(path) = &options.output_file {
        write_file(&result, format, path)
            .map_err(|error| format!("Cannot write query output {}: {error}", path.display()))
    } else {
        result
            .write(format, &mut io::stdout().lock())
            .map_err(|error| format!("Cannot write query output: {error}"))
    }
}

fn read_memory_limit() -> Result<usize, String> {
    let error = format!(
        "{MEMORY_ENV} must be a positive integer in MiB (maximum {})",
        usize::MAX / MIB
    );
    let value = match std::env::var(MEMORY_ENV) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return Ok(MEMORY_LIMIT),
        Err(std::env::VarError::NotUnicode(_)) => return Err(error),
    };
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(error);
    }
    value
        .parse::<usize>()
        .ok()
        .filter(|value| *value != 0)
        .and_then(|value| value.checked_mul(MIB))
        .ok_or(error)
}

fn read_sql(input: &RdbSqlInput) -> Result<String, String> {
    let sql = match input {
        RdbSqlInput::Inline(sql) => sql.clone(),
        RdbSqlInput::File(path) => {
            let file = File::open(path)
                .map_err(|error| format!("Cannot read SQL file {}: {error}", path.display()))?;
            let mut sql = String::new();
            file.take((MAX_SQL_BYTES + 1) as u64)
                .read_to_string(&mut sql)
                .map_err(|error| format!("Cannot read SQL file {}: {error}", path.display()))?;
            sql
        }
    };
    if sql.len() > MAX_SQL_BYTES {
        return Err("SQL input exceeds the 64 KiB limit".into());
    }
    Ok(sql)
}

fn write_file(result: &QueryResult, format: QueryFormat, path: &Path) -> io::Result<()> {
    let mut output = PendingOutput::create(path)?;
    result.write(format, &mut output.file)?;
    output.file.flush()?;
    output.file.sync_all()?;
    // Publishing with a hard link never replaces an existing input or output.
    fs::hard_link(&output.path, path)
}

struct PendingOutput {
    path: PathBuf,
    file: File,
}

impl PendingOutput {
    fn create(target: &Path) -> io::Result<Self> {
        static NEXT_OUTPUT_ID: AtomicU64 = AtomicU64::new(0);
        let parent = target
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        for _ in 0..32 {
            let path = parent.join(format!(
                ".versal-rdb-query-{}-{}.tmp",
                std::process::id(),
                NEXT_OUTPUT_ID.fetch_add(1, Ordering::Relaxed)
            ));
            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(file) => return Ok(Self { path, file }),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "Cannot allocate a temporary query output",
        ))
    }
}

impl Drop for PendingOutput {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}
