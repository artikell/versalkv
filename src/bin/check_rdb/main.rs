// versal-check-rdb - Valkey-compatible RDB file integrity checker in Rust

#![forbid(unsafe_code)]

use check::{scan_rdb, RdbCheckFailure, RdbCheckReport, RdbNotice};
use cli::{parse_args, RdbCheckOptions, RdbCliAction};
use constants::RDB_VERSION;
use state::{print_info, rdb_check_error, write_stats};
use std::fs;
use std::io;
use std::process::ExitCode;

mod check;
mod cli;
mod constants;
mod query;
mod query_cli;
mod record;
mod state;

fn print_usage(program: &str) {
    eprintln!(
        "Usage: {program} <rdb-file> [--sql <query> | --sql-file <file>] \
         [--format table|info|csv|tsv] [--stats] [--output <file>]\n\
         Try '{program} --help' for more information."
    );
}

fn print_help(program: &str) {
    println!(
        r#"Valkey-compatible RDB file integrity checker.

Usage: {program} <rdb-file> [options]
       {program} --help
       {program} --version

Arguments:
  <rdb-file>          RDB file to check (required unless showing help or version).

Options:
  -h, --help         Show this help and exit successfully.
  -v, --version      Show the tool version and exit; must be the first argument.
      --stats        Show per-database key counts by data type (default: off).
      --sql <query>  Run one read-only SELECT over the input RDB's data or meta table.
                     Use FROM data for keys or FROM meta for file metadata.
                     FROM is required; FROM rdb remains a data-table compatibility alias.
      --sql-file <file>
                     Read the SELECT from a UTF-8 file (maximum 64 KiB).
                     Cannot combine SQL with --stats or with another SQL input.
      --format <fmt> Output format (default: table); names are case-sensitive.
                     Check statistics: table, info, csv. SQL: table, csv, tsv.
                     Only used with --stats in check mode.
      --output <file>
                     Write check statistics to a file, overwriting it.
                     SQL creates a new result file; existing files are never replaced.
                     SQL stdout contains only the result table; errors go to stderr.

Environment:
  VERSAL_RDB_QUERY_MEMORY_MB
                     SQL memory budget in MiB (default: 64).
                     Must be a positive decimal integer; invalid or overflowing values fail.
                     Applies to plans, result rows, grouping state, and expression temporaries.
                     Input and decoded RDB storage are outside this budget.
                     Integrity checks do not use this setting.

Formats:
  table              Check: tab-separated metrics. SQL: aligned columns with a header.
  info               [info] prefix, with metric name and count separated by a colon.
  csv                Check: comma-separated metrics without a header.
                     SQL: standard quoted CSV with one header and CRLF line endings.
  tsv                SQL only: a header and escaped tab-separated fields.

Examples:
  {program} dump.rdb
  {program} dump.rdb --stats
  {program} dump.rdb --stats --format csv --output stats.csv
  {program} dump.rdb --sql "SELECT key, type, rdb_bytes FROM data LIMIT 20"
  {program} dump.rdb --sql "SELECT key, value_length() AS length, value_bytes() AS bytes FROM data LIMIT 20"
  {program} dump.rdb --sql "SELECT type, COUNT(*) AS records FROM data GROUP BY type"
  {program} dump.rdb --sql "SELECT key, value() AS value FROM data WHERE type = 'hash'"
  {program} dump.rdb --sql "SELECT key, type FROM data LIMIT 20"
  {program} dump.rdb --sql "SELECT type, key, value FROM meta"
  {program} dump.rdb --sql "SELECT value FROM meta WHERE type = 'aux' AND key = 'used-mem'"
  {program} dump.rdb --sql-file query.sql --format csv --output result.csv

SQL:
  SELECT, WHERE, GROUP BY, HAVING, ORDER BY, LIMIT, and standard aggregates.
  Every complete key record is one row, including expired and duplicate keys.
  FROM data selects key records; FROM meta selects metadata properties as rows.
  Each AUX is one row; file-summary properties exist even for an empty dataset.
  All output is published only after complete file validation.
  LIMIT bounds retained rows for ungrouped queries without ORDER BY.
  Later records are still validated and evaluated.
  FROM is required for every SELECT, including constants and aggregates.
  Use FROM data or FROM meta; FROM rdb remains a compatibility alias for data.
  Keys and JSON values remain binary-safe. SQL never modifies the RDB.
  SELECT * FROM data excludes JSON values; request value() explicitly when needed.
  Joins, subqueries, window functions, and write statements are not supported.
  LIKE patterns containing _ reject excessive backtracking with a work-budget error.

SQL fields: data
  record_id         INTEGER  Zero-based record number in file order.
  db                INTEGER  Zero-based database number.
  key               TEXT     UTF-8 key name; NULL when the key is not valid UTF-8.
  key_raw           BYTES    Original key bytes; displayed as lowercase hex.
  type              TEXT     Value type: string, list, set, hash, zset, stream,
                             or pathhash.
  encoding          TEXT     Original RDB object encoding, before load-time conversion.
  elements          INTEGER  Collection member count or stream entry count;
                             1 for strings, including empty strings.
  expire_at_ms      INTEGER  Absolute Unix expiration time in milliseconds;
                             NULL for persistent keys.
  ttl_ms            INTEGER  expire_at_ms minus the fixed analysis time;
                             NULL for persistent keys, negative after expiration.
  expired           INTEGER  1 if expiration is strictly before analysis time,
                             otherwise 0.
  rdb_bytes         INTEGER  Encoded key record bytes, including type and metadata.
  source_rdb_bytes  INTEGER  Original record bytes; identical to rdb_bytes here.
  key_bytes         INTEGER  Encoded key bytes, including length/encoding markers.
  offset            INTEGER  Record start byte offset in the logical RDB stream.

SQL fields: meta
  type              TEXT     rdb for file-summary properties; aux for persisted AUX.
  key               TEXT     Property name or original AUX field name.
  value             TEXT     Property value or decoded AUX bytes, without JSON quoting.
                             Numeric properties are decimal text; use CAST for numbers.
  AUX rows preserve file order, duplicates, original spelling, and empty values.
  Missing AUX fields produce no rows; malformed values stay unchanged.
  Non-UTF-8 key/value bytes display as {{"$hex":"..."}}.
  hex(key) and hex(value) return original bytes; text functions require valid UTF-8.
  The rdb properties follow AUX rows: version, signature, physical_bytes,
  logical_bytes, keys, expires, already_expired, databases, functions, lua_scripts.
  version is the header's RDB format version; signature is REDIS or VALKEY.
  physical_bytes is the input size; logical_bytes ends after EOF and checksum.
  keys includes expired and duplicate records; expires counts key-level TTLs.
  already_expired uses the fixed analysis time; databases counts IDs with keys.
  functions counts libraries; lua_scripts counts AUX names equal to lua.

SQL record operators:
  value()           TEXT     JSON-encoded value for every supported data type.
  value_length()    INTEGER  Total decoded content bytes across all value elements.
  value_bytes()     INTEGER  Original RDB value bytes, including length/encoding markers.
  All operate on the current data record and accept no arguments; unavailable on meta.
  Use them in SELECT, WHERE, GROUP BY, ORDER BY, or aggregate arguments.
  Bare value, value_length, and value_bytes remain compatibility aliases on data.
  SELECT * returns only the selected table's fields, without record operators.
  SELECT *, value() AS value FROM data explicitly includes JSON values.

Field notes:
  rdb_bytes, key_bytes, and value_bytes() measure RDB encoding, not runtime memory.
  Compressed streams use logical RDB bytes, not per-key physical compressed sizes.
  rdb_bytes excludes shared headers, AUX metadata, and file checksums.
  AUX used-mem is producer-recorded memory, not current RSS or encoded bytes.
  Query it with WHERE type = 'aux' AND key = 'used-mem'; duplicates remain rows.
  CAST(value AS INTEGER) rejects invalid text and signed 64-bit overflow.
  Module AUX payloads are excluded; producer versions and ctime are normal AUX rows.
  analysis_time_ms() returns the fixed Unix time used by ttl_ms and expired.
  value() returns JSON text: strings, arrays, hash/path objects, and stream metadata.
  CAST(value() AS TEXT) preserves JSON; length(value()) measures JSON text characters.
  Non-UTF-8 leaves use {{"$hex":"..."}}; binary map keys use {{"$entries":[[key,value],...]}}.
  Sets and map keys are sorted by decoded bytes; sorted sets by score then member.
  Sorted-set JSON entries have member and score; infinite scores are strings.
  value_length() counts string/member bytes and both hash field names and values.
  Sorted sets include member names and scores in canonical decimal text.
  Streams count message field names and values; IDs and group metadata are excluded.
  Path hashes include each path name once plus its field names and values.
  Content lengths exclude encoding headers, expiration times, and container overhead.
  NULL is displayed as an empty cell; add IS NULL to distinguish it from empty text.

Exit status:
  0                  Help, version, or a successful check.
  1                  Invalid arguments, check failure, or file I/O failure."#
    );
}

fn run(args: &[String], program: &str) -> ExitCode {
    match parse_args(args) {
        Ok(RdbCliAction::Help) => {
            print_help(program);
            ExitCode::SUCCESS
        }
        Ok(RdbCliAction::Version) => {
            println!("versal-check-rdb {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        Ok(RdbCliAction::Check(options)) => run_check(&options),
        Err(_) => {
            print_usage(program);
            ExitCode::FAILURE
        }
    }
}

fn run_check(options: &RdbCheckOptions) -> ExitCode {
    if let Some(sql) = &options.sql {
        return match query_cli::execute(options, sql) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("{error}");
                ExitCode::FAILURE
            }
        };
    }
    let data = match fs::read(&options.file) {
        Ok(data) => data,
        Err(error) => {
            eprintln!("Cannot open file {}: {}", options.file.display(), error);
            return ExitCode::FAILURE;
        }
    };
    println!("[info] Checking RDB file {}", options.file.display());
    match scan_rdb(&data) {
        Ok(report) => finish_success(options, report),
        Err(failure) => finish_failure(failure),
    }
}

fn finish_success(options: &RdbCheckOptions, mut report: RdbCheckReport) -> ExitCode {
    print_notices(&report.notices);
    if report.state.rdbver > RDB_VERSION || (12..=79).contains(&report.state.rdbver) {
        println!(
            "[offset {}] \\o/ RDB looks OK, but loading requires config 'rdb-version-check relaxed'",
            report.state.final_offset
        );
    } else {
        println!(
            "[offset {}] \\o/ RDB looks OK! \\o/",
            report.state.final_offset
        );
    }
    print_info(&report.state);
    match write_requested_stats(options, &mut report.state) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{}", error);
            ExitCode::FAILURE
        }
    }
}

fn finish_failure(failure: RdbCheckFailure) -> ExitCode {
    print_notices(&failure.notices);
    rdb_check_error(&failure);
    ExitCode::FAILURE
}

fn print_notices(notices: &[RdbNotice]) {
    for notice in notices {
        if let Some(physical) = notice.physical_offset {
            println!(
                "[logical offset {}, physical offset {}] {}",
                notice.offset, physical, notice.message
            );
        } else {
            println!("[offset {}] {}", notice.offset, notice.message);
        }
    }
}

fn write_requested_stats(options: &RdbCheckOptions, state: &mut state::RdbState) -> io::Result<()> {
    if !options.show_stats {
        return Ok(());
    }
    if let Some(path) = &options.output_file {
        let mut output = fs::File::create(path)?;
        write_stats(state, options.format, &mut output)
    } else {
        write_stats(state, options.format, &mut io::stdout())
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    run(&args[1..], &args[0])
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
