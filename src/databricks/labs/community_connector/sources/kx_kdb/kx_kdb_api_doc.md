# KX KDB+ HDB source contract

## Source

The connector reads immutable, splayed KDB+ HDB tables from a filesystem path
that is visible to the Lakeflow driver and executors. On Databricks, the
supported production layout is a Unity Catalog Volume mounted under
`/Volumes/<catalog>/<schema>/<volume>/...`.

The connector does not connect to a running q process. It opens the HDB files
locally through PyKX.

## HDB layout

```text
<hdb_root_path>/
├── sym
├── YYYY.MM.DD/
│   ├── TRADES/
│   │   ├── .d
│   │   ├── sym
│   │   ├── time
│   │   ├── price
│   │   └── size
│   └── QUOTES/
│       ├── .d
│       ├── sym
│       ├── time
│       ├── bid
│       ├── ask
│       ├── bsize
│       └── asize
```

`sym` is the root KDB symbol enumeration. Date directories must use the
`YYYY.MM.DD` form. Each child directory under a date is exposed as a
lower-case Lakeflow table name, so `TRADES` is returned as `trades`.

The connector is table-agnostic: any splayed HDB table that follows this
layout can be discovered and ingested.

## Discovery and schemas

`list_tables()` scans date directories and returns the union of their table
children, in lower case; with the layout above it returns `quotes` and
`trades`. `discovery_sample_dates` limits discovery to the oldest N dates
(dates are sorted); a value that is not a whole number of at least 0 fails
with an error naming the option. A table's first date is found once; later refreshes list
only the dates after its newest known date.

`get_table_schema()` reads `meta` of the first selected splayed partition
with PyKX. The HDB root is never loaded as a q database. KDB types are mapped
to Spark types. Every table gets a string `date` column that holds the
partition name, such as `2024.01.31`. If the table also stores a physical
`date` column, the partition name wins and that file is not read, as in a q
query on the partitioned table. q column names are case-sensitive and Spark's
are not, so two columns that differ only by case (`Price`, `price`) fail
schema inference with an error naming both. Column names must be single path
components. Columns that appear only in later dates are not read; the driver
logs a warning that names them once per table. Each task also compares the q
type of every column it reads with the schema and fails, naming the column
and both types, when a date stores a column with another type; values are
never coerced into a type they do not fit.

Common mappings include:

| KDB type | Spark type |
| --- | --- |
| boolean | `BooleanType` |
| byte, short, int | `IntegerType` |
| long | `LongType` |
| real | `FloatType` |
| float | `DoubleType` |
| char, string, symbol | `StringType` |
| timestamp/datetime | `TimestampType` in UTC (microsecond precision, exact over q's whole range) |
| timespan | `LongType` (nanoseconds) |
| date/month/minute/second/time | `StringType` in q format, such as `2024.01.31` or `09:30:00.123` |
| typed nested list (meta `J`, `F`, `P`, ...) | `ArrayType` of the element's type above |
| list of strings (meta `C`) | `StringType`, one string per row |
| mixed general list (blank meta type) | `StringType` holding JSON, such as `[1, "a", null]` |

Null integer, float, timestamp, and temporal values become Spark nulls. q
integer infinities (`0W`) keep their integer value. q timestamps carry no time
zone; the connector reads them as UTC and sends time-zone-aware values, so the
stored instant does not depend on the Spark session time zone. Timestamps and
datetimes are computed from their raw offsets from 2000.01.01, because PyKX's own
conversion wraps values after 2262; `0Wp` and `-0Wp` arrive as q's extreme
dates (2292 and 1707), and datetime infinities become nulls. The null symbol is
ingested as an empty string; null chars and null GUIDs keep their q values
(a space and the all-zero GUID). Array elements follow the same rules. In JSON
text, q nulls and float infinities are `null`, because JSON has no NaN or
infinity. Each task checks the element type of every non-empty row of a
typed nested column, so a `J` column whose rows hold floats fails the task
instead of being converted.

## Ingestion contract

All discovered tables use:

- `ingestion_type`: `append`
- `primary_keys`: `null`
- `cursor_field`: `null`
- partitioned streaming through `SupportsPartitionedStream`

The streaming offset is:

```json
{"date_partition": "2024.01.02"}
```

Offsets are exclusive at the start and inclusive at the end. Given start
`2024.01.01` and end `2024.01.03`, the connector returns work for
`2024.01.02` and `2024.01.03`. Equal start and end offsets return no
partitions.

## Date admission

`latest_offset()` walks the dates after the committed offset in order and
admits a date only when its table partition is complete:

- `.d` exists and every column it lists has a file;
- for the table's newest date, every column has the same length;
- when `min_partition_age_minutes` is set, no file of a date not yet admitted
  changed within that time.

If the newest date, or a date that changed within the minimum age, is not
complete, the batch stops before it and the offset does not move past it. Any
other incomplete date ends the batch just before it, so the dates before it
are committed, and then fails the next batch with the partition path and
reason; it is never skipped. A date without the table's directory is
incomplete in the same way: it ends the batch, then fails with an error that
names `missing_tables`. With `missing_tables` set to `skip` (a sparse table),
such a date is admitted as empty and the offset moves past it, so a table
directory that appears later for that date is not read, and each table's
dates must land in date order. A `.d` file that lists no columns (for
example, copied only up to its 8-byte header) is incomplete. A date
directory that disappears after it was listed fails the read instead of
reading as empty.

With `missing_columns` set to `null`, an older date whose `.d` lists columns
without a file is admitted if at least one column has a file; the missing
columns are read as nulls and a warning names them. This matches what
dbmaint's `addcol` would write. The newest date always needs every column.

These checks rely on the writer creating `.d` after the column files, as
`.Q.dpft` does. For a writer that creates `.d` first or rewrites columns in
place, set `min_partition_age_minutes`; executors also fail a task when any
column's length differs from the planned row count.

Admission stops at `max_dates_per_batch` dates or when the next date would
exceed `max_tasks_per_batch` tasks. The first date is always admitted, so a
single date with more tasks than the cap is read in a batch of its own and a
warning is logged. These per-date and per-task caps, with `max_rows_per_task`,
bound each micro-batch instead of `max_records_per_batch`, and there is no
init-time cap: dates are immutable, and the newest date is held while it is
incomplete. If the newest date stays incomplete and its files have not
changed for a day, each batch logs a warning instead of an info message.

A batch read (no offsets, for example a full read outside a stream) applies
the same completeness rules but no caps: it reads every complete date at
once. The caps only bound micro-batches, and a batch read must return the
whole table in one plan; limit a large batch read with `start_date` and
`end_date`.

## Partition model

The driver checks each date once. Older dates are read from their file
headers on several threads: `.d` is a plain q symbol list, and the row count
comes from the size of the first uncompressed, unattributed fixed-width
column. When that column's header also stores a count (bytes 8-15), the two
must agree. Dates in another layout (for example compressed columns) and the
table's newest date, whose columns are all counted, are checked with q.
`get_partitions()` then splits each admitted date into contiguous row ranges
of at most `max_rows_per_task` rows:

```json
{
  "date_partition": "2024.01.02",
  "row_offset": 1000000,
  "row_count": 1000000,
  "total_rows": 5123456
}
```

Dates with no rows produce no descriptors. Row counts of older complete dates
are cached on the driver; the newest date is checked again each batch.

`read_partition()` loads the root `sym` domain, then fails if any schema
column does not have `total_rows` rows, or is missing (unless
`missing_columns` is `null`, which reads it as nulls). It reads rows
`row_offset + til row_count` of every column in chunks of at most 10,000 rows,
so a task touches only its own rows and does not need the whole date in
Python memory. Each task maps its column files once. Rows keep their on-disk
order, and every row of the date is read exactly once. Null symbols are
ingested as an empty string. Before reading, each task compares the largest
index of every symbol column in its range, chunk by chunk, with `count sym`
and fails if an index is past the end of the loaded root `sym`, so the batch
fails instead of committing empty symbols. If `sym` is still being copied, a
later attempt succeeds; if it is short for good, the stream stops at that date
until `sym` is repaired or `start_date` is moved past it. Copy or sync the
root `sym` file before the date directories that use it. Each column is converted
once to its schema type, without pandas.
`read_partition()` yields one Python `dict` per row, keyed by the schema
column names.

Symbolic links inside the HDB root are rejected for date partitions, table
directories, every file in a table partition (including `.d` and
nested-column companion files), and `sym`.

## Connection parameters

| Parameter | Required | Purpose |
| --- | --- | --- |
| `hdb_root_path` | Yes | Absolute FUSE path containing `sym` and date directories |
| `license_volume_path` | Yes | Directory (or license file) holding `kc.lic` or `k4.lic`; bounds every bootstrap file to its Unity Catalog Volume, which must be `/Volumes/<catalog>/<schema>/<volume>` |
| `kdbx_offline_bundle_path` | No | KDB-X offline bundle in the license Volume: `l64arm-bundle.zip` for current serverless ARM64, `l64-bundle.zip` for x86_64; defaults to a bundle in `license_volume_path` or its sibling `kdbx` directory |
| `kdbx_offline_bundle_sha256` | With a bundle | SHA-256 of the offline bundle; required whenever a bundle is used |
| `kdbx_license_file_path` | No | KX license file or directory in the license Volume; defaults to `license_volume_path`; `k4.lic` selects a commercial k4 license |
| `kdbx_license_kind` | No | `k4` or `kc`; selects `--k4b64lic`/`k4.lic` or `--b64lic`/`kc.lic`; defaults to the license file name, otherwise `kc` |
| `discovery_sample_dates` | No | Number of the oldest dates scanned when listing tables; `0` scans all |

The parameters above belong on the connection. On a test managed pipeline, a
table option could not replace a value set on the connection, but it could
fill a parameter that the connection left unset, even though the connection's
`externalOptionsAllowList` did not list it. `read_table_metadata` rejects
these names, and the unsupported options below, when it receives table
options alone, as in `ingest.py` pipelines; the managed pipeline did not pass
table options to that call. Every other call receives connection and table
options merged and cannot tell where a key came from, so the bootstrap
options can only select files inside the Volume of `license_volume_path`.
When `license_volume_path` is not inside a Unity Catalog Volume,
`kdbx_offline_bundle_path` and `kdbx_license_file_path` are rejected and no
bundle is looked for. These options are rejected: `kdbx_install_mode`,
`kdbx_install_bearer_token`, `kdbx_license_b64`, `kdbx_secret_scope`,
`kdbx_install_bearer_secret_key`, `kdbx_license_b64_secret_key`, and
`pykx_install_spec`. The `tableConfigs` payload passed to the metadata reader
is not parsed into connection options.

## Runtime setup

The connector never downloads KDB-X or PyKX. The connector wheel declares
`pykx==4.0.0b5`, so the pipeline environment provides PyKX. Managed ingestion
infers the schema in an analysis worker that runs the connector code without
the pipeline environment: its Python path is the Databricks Runtime image
only, which has numpy, pandas, pytz, and requests but not PyKX, `toml`, or
`dill`. A process that cannot import PyKX therefore installs
`pykx==4.0.0b5`, `toml==0.10.2`, and `dill==0.4.1` from a `pykx` directory
inside or next to the license directory in the license Volume, once per node,
under the same lock as KDB-X. It copies the staged wheels whose SHA-256 is one
of the digests that PyPI publishes for the Linux wheels of those releases to
an owner-only local directory, and installs only those copies with
`python -I -m pip install --no-index --no-deps --only-binary=:all:
--require-hashes --no-cache-dir` and a requirements file that pins the same
digests. pip gets the same environment allow-list as `install_kdb.sh` (path,
locale, temporary directory, proxy and certificate variables, with `HOME` set
to the install directory) and `PIP_CONFIG_FILE=/dev/null`, so no other
variable, pip setting or license value reaches it. The install directory is appended once to `sys.path`, so the image's
packages keep precedence, and to `PYTHONPATH`, because PyKX imports itself in
a child process while it initializes embedded q. Without the `pykx`
directory, the process fails with an error naming the wheels to stage. KDB-X
either:

- is already in the pipeline environment; or
- comes from a KDB-X offline bundle staged in the license Volume. On each
  node, the first Python process takes a file lock in an owner-only directory
  under the temporary directory, copies the bundle to local disk, checks the
  copy against `kdbx_offline_bundle_sha256`, and runs
  `install_kdb.sh --offline -y`. Later processes on the node reuse the
  install. A directory that is not owner-only, or is a symbolic link, is not
  reused; a private directory is used instead.

Which directory `QLIC` points at in each case is defined once, in the
`license_volume_path` description of `connector_spec.yaml`.

PyKX is imported after setup. Setup sets only `QLIC`, `QHOME` (the install's
`.kx` directory), `PYKX_LICENSED`, and adds the install's `bin` directory to
`PATH` once. With an offline bundle, `HOME` points at the install only while PyKX is imported,
because embedded q reads `$HOME/.kx/config` at startup and the process `HOME`
may not be readable (`/root` on serverless workers); it is restored
afterwards. The working directory is not changed. Processes wait at most 25 minutes for another process's
install on the same node.

Secret handling:

- `install_kdb.sh` accepts the license only as an argument, so while the
  installer runs, other users and processes on the node can read the base64
  license in the process list. A preinstalled runtime avoids this exposure. The installer receives
  only locale, proxy, and certificate environment variables, and its standard
  input is closed.
- A materialized license file is `0600` inside a `0700` directory. The license
  is not exported as `KDB_LICENSE_B64`.
- Installer error output is redacted.
- Offline bundle members with absolute paths, `..` components, or symbolic
  links are rejected.

## Table options

| Option | Default | Purpose |
| --- | --- | --- |
| `start_date` | First available date | Inclusive lower discovery filter |
| `end_date` | Last available date | Inclusive upper discovery filter |
| `max_dates_per_batch` | `1000` | Most dates admitted to one micro-batch |
| `max_tasks_per_batch` | `5000` | Most tasks in one micro-batch, except a single larger date |
| `max_rows_per_task` | `1000000` | Most rows in one task |
| `min_partition_age_minutes` | `0` | Minimum time since a date's last file change before it is admitted |
| `missing_columns` | `fail` | `fail` or `null`; how an older date's `.d` column without a file is handled |
| `missing_tables` | `fail` | `fail` or `skip`; how a date without the table's directory (a sparse table) is handled |


## Runtime requirements

- A Lakeflow runtime with Unity Catalog Volume FUSE access.
- `pykx==4.0.0b5` in the pipeline environment, plus the `pykx`, `toml`, and
  `dill` wheels in the license Volume for managed-ingestion analysis workers.
- A customer-provided commercial KX license that permits third-party-cloud use.
- `READ VOLUME` on the HDB, license, and optional offline-bundle locations.

PyKX uses a dual-license model, including commercial terms for its `q.so`
components. PyKX, `q.so`, KDB-X, the KX installer, offline bundles, and license
files are not bundled or redistributed with this connector package. For this
connector on Databricks, Personal and Community licenses are not supported.
Customers must obtain a commercial KX license whose terms expressly permit
deployment on a third-party cloud platform.

See [NOTICE.md](NOTICE.md) for dependency attributions and the copyleft review.

[kx-license]: https://code.kx.com/pykx/4.0/license.html
