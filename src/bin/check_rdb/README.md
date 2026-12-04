# versal-check-rdb

`versal-check-rdb` validates Valkey-compatible RDB files, reports key counts,
and runs read-only SQL queries over decoded key records and file metadata.
SQL queries do not modify the input RDB or provide SQL updates, deletion, or
RDB export.

Run the commands below from the repository root.

## Build and quick start

```bash
cargo build --bin versal-check-rdb

target/debug/versal-check-rdb --help
target/debug/versal-check-rdb --version
target/debug/versal-check-rdb dump.rdb
target/debug/versal-check-rdb dump.rdb --stats
target/debug/versal-check-rdb dump.rdb \
  --sql "SELECT key, type, value() AS value FROM data LIMIT 20"
```

For an optimized binary:

```bash
cargo build --release --bin versal-check-rdb
target/release/versal-check-rdb dump.rdb
```

To try a query with the included sample:

```bash
target/debug/versal-check-rdb \
  thirdparty/valkey/tests/assets/encodings.rdb \
  --sql "SELECT type, COUNT(*) AS records, SUM(rdb_bytes) AS bytes FROM data GROUP BY type ORDER BY bytes DESC" \
  --format csv
```

This sample contains 13 key records totaling 655 encoded record bytes. Its
complete file size is 667 bytes; shared file metadata accounts for the remainder.

## Command-line options

```text
versal-check-rdb <rdb-file> [options]
versal-check-rdb --help
versal-check-rdb --version
```

| Option | Behavior |
|---|---|
| `<rdb-file>` | One input RDB file, required for checking or querying. |
| `-h`, `--help` | Show usage, supported SQL fields, and record operators. |
| `-v`, `--version` | Show the version; this option must be the first argument. |
| `--stats` | Report per-database key counts by data type. |
| `--sql <query>` | Run one read-only `SELECT` statement. |
| `--sql-file <file>` | Read the statement from a UTF-8 file, up to 64 KiB. |
| `--format <format>` | Select an output format; defaults to `table`. Names are case-sensitive. |
| `--output <file>` | Write statistics or query results to a file. |

`--sql` and `--sql-file` are mutually exclusive. SQL cannot be combined with
`--stats`, and each SQL input must contain exactly one `SELECT` statement.
In check mode, `--format` and `--output` apply only when `--stats` is enabled.

| Format | Check statistics | SQL results |
|---|---|---|
| `table` | Tab-separated metrics | Aligned table with a header |
| `info` | Metrics with an `[info]` prefix | Unsupported |
| `csv` | Comma-separated metrics without a header | Quoted CSV with one header and CRLF line endings |
| `tsv` | Unsupported | Escaped tab-separated fields with a header |

Without SQL, the tool prints validation diagnostics and a summary. `--stats`
adds key counts; it does not report runtime memory usage.

```bash
target/debug/versal-check-rdb dump.rdb --stats --format info
target/debug/versal-check-rdb dump.rdb \
  --stats --format csv --output stats.csv
```

Check-statistics output overwrites an existing output file, including the
input RDB if the same path is selected. Use a separate statistics output path.
SQL output requires a new path and never replaces an existing file.

## SQL queries

The input RDB exposes two tables: `data` for key records and `meta` for file
metadata. Select a table with `FROM`:

```sql
SELECT key, type, rdb_bytes FROM data LIMIT 20;
```

```sql
SELECT type, key, value FROM meta;
```

Each complete key record is one row, including expired keys and duplicate key
records. The `meta` table has one row per metadata property or AUX entry,
including file-summary properties when the RDB contains no keys.
`FROM` is required for every query, including constants and aggregates.
Use `FROM data` or `FROM meta`; `FROM rdb` remains an alias for `FROM data`.
`SELECT 1 FROM data` produces one row per key record, and no rows for an empty
dataset. One table may be selected per query; joins are not supported.

### File metadata

```bash
target/debug/versal-check-rdb dump.rdb \
  --sql "SELECT value FROM meta WHERE type = 'rdb' AND key = 'version'"

target/debug/versal-check-rdb dump.rdb \
  --sql "SELECT key, value FROM meta WHERE type = 'aux'" --format tsv

target/debug/versal-check-rdb dump.rdb \
  --sql "SELECT CAST(value AS INTEGER) AS bytes FROM meta WHERE type = 'aux' AND key = 'used-mem'"
```

| Field | SQL type | Meaning |
|---|---|---|
| `type` | TEXT | `rdb` for file-summary properties; `aux` for persisted AUX entries. |
| `key` | TEXT | Property name or original AUX name, with its original spelling. |
| `value` | TEXT | Property value or decoded AUX bytes; numeric properties use decimal text. |

For example:

```text
type  key       value
aux   used-mem  1024
aux   ctime     1700000000
aux   used-mem  2048
rdb   version   5
```

Duplicate AUX names remain separate rows in file order. A missing AUX field
produces no row, and an empty AUX value stays empty. Values are preserved
without implicit numeric conversion, even when they are malformed or exceed
the SQL integer range. Use `CAST(value AS INTEGER)` when a numeric operation
is required; invalid or overflowing casts fail.

`used-mem` is recorded by the snapshot producer. It is not the current process
RSS, the decoded dataset's memory usage, or RDB encoding size. Software
versions such as `valkey-ver` or `redis-ver`, timestamps such as `ctime`, and
replication fields can all be selected by their original AUX names.
Module AUX payloads are a different opcode and are not included.

UTF-8 keys and values display as ordinary text. Non-UTF-8 bytes display as
`{"$hex":"..."}`. Comparisons and grouping preserve original bytes, so the
binary fallback does not collide with a literal string containing that JSON.
`hex(key)` and `hex(value)` return original bytes for exact retrieval and
binary lookup, for example `WHERE hex(key) = 'ff'`. Character functions and
casts to text require valid UTF-8. Integer and compressed string encodings
are decoded before the AUX row is evaluated.

Ten properties use `type = 'rdb'`:

| Property key | Meaning |
|---|---|
| `version` | RDB format version from the file header, not the producer's software version. |
| `signature` | `REDIS` or `VALKEY` header signature. |
| `physical_bytes` | Exact input-file size, including accepted trailing bytes. |
| `logical_bytes` | Parsed logical RDB bytes through EOF and checksum, excluding trailing bytes. |
| `keys` | Complete key records, including expired and duplicate keys. |
| `expires` | Records with key-level expiration metadata. |
| `already_expired` | Records expired at the fixed analysis timestamp. |
| `databases` | Distinct database IDs containing at least one key record. |
| `functions` | Persisted function libraries. |
| `lua_scripts` | AUX entries named `lua`, case-insensitively. |

File-summary properties follow the AUX rows. Use `ORDER BY` for another
presentation order. There is no separate `version`, `mem`, or `aux` column.

`SELECT * FROM meta` returns only metadata fields; `SELECT * FROM data`
returns only the fourteen key-record fields below, without JSON values. Record
operators are available only on `data`. Table names and aliases work as qualifiers, for
example `SELECT m.key, m.value FROM meta AS m`.

Metadata queries still validate the entire input before producing output,
including when a filter rejects all rows or `LIMIT 0` is used.
Filtering happens before projection. A row rejected by its `type` or `key`
does not copy its large `value` into the query result.
SQL scans also omit full AUX diagnostic messages; regular integrity checks
keep their existing notices.

### Examples

Find the largest encoded records:

```bash
target/debug/versal-check-rdb dump.rdb \
  --sql "SELECT db, key, type, rdb_bytes FROM data ORDER BY rdb_bytes DESC LIMIT 20"
```

Inspect hash values:

```bash
target/debug/versal-check-rdb dump.rdb \
  --sql "SELECT key, value() AS value FROM data WHERE type = 'hash' LIMIT 20" \
  --format csv
```

Group keys by prefix and type:

```sql
SELECT
    db,
    split_part(key, ':', 1) AS prefix,
    type,
    COUNT(*) AS records,
    SUM(rdb_bytes) AS encoded_bytes,
    SUM(expired) AS expired_records
FROM data
GROUP BY db, prefix, type
ORDER BY encoded_bytes DESC;
```

Compare decoded content size with RDB encoding size:

```sql
SELECT
    key,
    type,
    elements,
    value_length() AS content_bytes,
    value_bytes() AS encoded_bytes
FROM data
WHERE value_length() >= 1024
ORDER BY encoded_bytes DESC;
```

Find keys expiring within the next hour:

```sql
SELECT db, key, expire_at_ms, ttl_ms
FROM data
WHERE ttl_ms BETWEEN 0 AND 3600000
ORDER BY ttl_ms;
```

Export a query from a file:

```bash
target/debug/versal-check-rdb dump.rdb \
  --sql-file query.sql --format csv --output result.csv
```

### Data fields

| Field | SQL type | Meaning |
|---|---|---|
| `record_id` | INTEGER | Zero-based record number in file order. |
| `db` | INTEGER | Zero-based database number. |
| `key` | TEXT | UTF-8 key name; `NULL` for invalid UTF-8. |
| `key_raw` | BYTES | Original key bytes, displayed as lowercase hexadecimal. |
| `type` | TEXT | `string`, `list`, `set`, `hash`, `zset`, `stream`, or `pathhash`. |
| `encoding` | TEXT | Original RDB object encoding, before load-time conversion. |
| `elements` | INTEGER | Collection member count, stream entry count, or path count; strings always count as one, including empty strings. |
| `expire_at_ms` | INTEGER | Absolute Unix expiration time in milliseconds; `NULL` for persistent keys. |
| `ttl_ms` | INTEGER | Expiration time minus the fixed analysis time; `NULL` for persistent keys. |
| `expired` | INTEGER | `1` when expiration is strictly before the analysis time, otherwise `0`. |
| `rdb_bytes` | INTEGER | Encoded key-record bytes, including type and record metadata. |
| `source_rdb_bytes` | INTEGER | Original record bytes; identical to `rdb_bytes` in read-only queries. |
| `key_bytes` | INTEGER | Encoded key-name bytes, including length and encoding markers. |
| `offset` | INTEGER | Record start offset in the logical RDB stream. |

Use `data.key` or an alias-qualified field name when needed. `SELECT *` returns
these base fields and does not include record operators. To include JSON values,
write `SELECT *, value() AS value FROM data`.

TTL uses one fixed analysis timestamp for the entire scan.
`analysis_time_ms()` returns that timestamp. Negative `ttl_ms` indicates a past
expiration; `ttl_ms = 0` is not marked expired by the strict comparison.

### Record operators

All operators use the current `data` record and take no arguments. They work in
projections, filters, grouping, sorting, and aggregate arguments.

| Operator | SQL type | Meaning |
|---|---|---|
| `value()` | TEXT | The complete value encoded as JSON, for every supported data type. |
| `value_length()` | INTEGER | Total decoded content bytes across all elements. |
| `value_bytes()` | INTEGER | Original RDB value-encoding bytes, including length and encoding markers. |

Bare `value`, `value_length`, and `value_bytes`, including qualified names,
remain compatibility aliases on `data`. The `meta.value` field remains ordinary
metadata text. JSON encoding happens only when `value()` or its compatibility
alias is evaluated; `SELECT * FROM data` does not encode JSON values.

| Type | Content included in `value_length()` |
|---|---|
| String | Decoded string bytes. |
| List / Set | All decoded member bytes. |
| Hash | All field-name and field-value bytes. |
| ZSet | Member bytes and canonical score-text bytes. |
| Stream | Field-name and field-value bytes of existing messages. |
| PathHash | Each path name once, plus its field names and values. |

Empty content has length zero. Integer-encoded content is measured as decoded
decimal text. For example, score `42.0` contributes two bytes (`42`), and
negative infinity contributes four (`-inf`).

Content size excludes encoding headers, expiration metadata, container
overhead, stream IDs, and consumer-group metadata. RDB byte measurements are
encoding sizes, not runtime memory usage. For compressed RDB streams, they
refer to logical RDB bytes rather than a per-key share of physical compression.
Shared file headers, AUX metadata, and checksums are outside key records, so
`SUM(rdb_bytes)` need not equal the complete file size.

### Supported SQL

Supported clauses are `SELECT`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, and
`LIMIT`. Aggregates are `COUNT`, `SUM`, `MIN`, `MAX`, and `AVG`.

Expressions support comparisons, arithmetic, `AND` / `OR` / `NOT`, `IS NULL`,
`LIKE`, `IN`, `BETWEEN`, string concatenation (`||`), and `CASE`.
`LIKE` is case-sensitive and matches Unicode characters. Patterns containing
`_` have a backtracking work limit of 16 times the sum of input bytes, pattern
bytes, and one. Exceeding it returns `LIKE work budget exceeded` instead of
continuing an expensive repeated-prefix search.
Functions include `split_part`, `substr`, `length`, `hex`, `coalesce`, `round`,
and `analysis_time_ms`. Cast targets are `TEXT`, `INTEGER`, and `DOUBLE`.

SQL strings use single quotes. `LIKE` is case-sensitive; `%` matches any
sequence and `_` matches one character. `GROUP BY` and `ORDER BY` accept
aliases and one-based projection positions. Non-aggregate expressions must
be covered by grouping.

Ascending sorts put `NULL` last by default; descending sorts put it first.
Use `NULLS FIRST` or `NULLS LAST` to override this. Equal sort values retain
input order. For a name shared by a source field and an alias, grouping
prefers the source field and sorting prefers the alias.

Write statements, joins, subqueries, CTEs, window functions, `DISTINCT`,
`UNION`, and multiple statements are unsupported. Unknown fields, functions,
or unsupported syntax fail explicitly.

## JSON values and binary data

`value()` returns SQL text containing a complete JSON value:

| Type | JSON representation |
|---|---|
| String | A JSON string, including integer-encoded strings: `"123"`. |
| List | A member array in list order: `["a","b"]`. |
| Set | A member array sorted by decoded bytes. |
| Hash | An object sorted by field-name bytes: `{"a":"bc"}`. |
| ZSet | An array ordered by score, then member bytes: `[{"member":"a","score":1.5}]`. |
| PathHash | An object mapping paths to hash objects: `{"p":{"a":"bc"}}`. |
| Stream | An object containing entries, IDs, counters, and consumer groups. |

Members, field names, and field values are strings. Non-UTF-8 leaves use a
lossless hexadecimal marker:

```json
{"$hex":"ff00"}
```

If a hash field name or path is not valid UTF-8, its mapping uses an entry array
instead of JSON object keys:

```json
{"$entries":[["a","1"],[{"$hex":"ff"},"2"]]}
```

Finite ZSet scores are JSON numbers; infinities are `"inf"` and `"-inf"`.
Stream entries contain `id` and `fields`. Fields use `[[field,value],...]` to
preserve order and duplicate field names. Stream metadata includes `last_id`,
`entries_added`, `max_deleted_entry_id`, `recorded_first_entry_id`, and
`groups`; groups include consumers, pending IDs, delivery counts, and times.
Missing optional metadata is JSON `null`.

`CAST(value() AS TEXT)` preserves the JSON representation. For original string
`abc`, `value()` is `"abc"`, `length(value())` is `5`, and `value_length()` is `3`.
`length` counts characters for text and bytes for a BYTES argument.
`hex(value())` encodes JSON text bytes, not the original string payload.

To identify binary keys:

```sql
SELECT db, hex(key_raw) AS key_hex, type, value() AS value
FROM data
WHERE key IS NULL;
```

In CSV, JSON occupies one quoted cell. Parse the CSV first, then parse that
cell as JSON. TSV and terminal tables additionally escape backslashes and
control characters; undo those escapes before parsing JSON.

## Output, errors, and resource limits

SQL standard output contains only the result table; errors go to standard
error. SQL file output is written to a temporary file and published only
after successful validation. Existing result files and input files are not
overwritten.

The complete RDB is scanned and validated before results are published.
`LIMIT`, including `LIMIT 0`, does not bypass validation or evaluation of
later records. Invalid casts, integer overflow, division by zero, corrupt
input, and budget failures produce an error instead of partial results.

For ungrouped queries without `ORDER BY`, `LIMIT` bounds the number of retained
matching result rows. Later records are still validated and evaluated, and
their temporary values remain subject to the query budget. Sorting and grouping
may require retaining all matching rows or groups.

SQL `NULL` is an empty cell. Add `IS NULL` when you need to distinguish it
from empty text. Ungrouped aggregate queries over empty input return zero
for `COUNT` and `NULL` for other aggregates. Queries with `GROUP BY` return
no rows for empty input.

SQL is limited to 64 KiB, expression depth to 64, and query plans to 4096
expression nodes. Plans, result rows, grouping state, and expression
temporaries share a configurable budget, defaulting to 64 MiB. JSON is encoded
only when referenced, shared references are counted once, and released temporary
allocations return their budget. Values exceeding the budget fail rather than truncate.

Set `VERSAL_RDB_QUERY_MEMORY_MB` to change the SQL budget in MiB. For example,
run a query with a 512 MiB budget:

```bash
VERSAL_RDB_QUERY_MEMORY_MB=512 target/debug/versal-check-rdb dump.rdb \
  --sql "SELECT key, type, rdb_bytes FROM data ORDER BY rdb_bytes DESC LIMIT 20"
```

The variable accepts only a positive decimal integer, without a unit suffix.
Empty values, zero, negative numbers, fractions, whitespace, and values that
overflow the platform's byte-count range are rejected before reading the input
RDB. When the variable is unset, the default remains 64 MiB. It applies only to
SQL queries; ordinary integrity checks and statistics ignore it.

The query budget is not a process-memory cap: input files, decompressed data,
the scanner's current decoded object, parser stack, and allocator overhead
are separate. Queries do not spill grouping or sorting to disk.

| Exit status | Meaning |
|---|---|
| `0` | Help, version, or a successful check or query. |
| `1` | Invalid arguments, query failure, validation failure, or file I/O failure. |
