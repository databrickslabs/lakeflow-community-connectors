# Lakeflow KX KDB+ HDB connector

Ingest immutable, splayed KDB+ HDB tables from a Unity Catalog Volume into
Delta streaming tables. The connector reads HDB files locally through PyKX;
it does not require a running q process.

![KX KDB HDB connector](kx_kdb.png)

## Capabilities

| Capability | Support |
| --- | --- |
| Source | Splayed HDB under `/Volumes/...` |
| Table discovery | Any table directory found below a date partition |
| Ingestion | Append-only |
| Streaming offset | Latest complete HDB date partition |
| Micro-batch size | Up to `max_dates_per_batch` dates and `max_tasks_per_batch` tasks |
| Parallelism | One Spark task per row range of a date, up to `max_rows_per_task` rows |
| Schema | Inferred from the first date partition's splayed metadata through PyKX |
| Serverless Lakeflow | Validated |

Snapshot ingestion and paths that are not visible to every executor are not
supported.

## Prerequisites

- A Unity Catalog Volume containing the HDB.
- `READ VOLUME` for the Lakeflow pipeline identity. Grant write access on the
  license Volume only to the connection owner (see
  [Security boundaries](#security-boundaries)).
- PyKX (`pykx==4.0.0b5`). The connector package declares it, so installing
  the connector installs it in the pipeline environment. Managed ingestion
  infers the schema in an analysis worker that runs the connector without the
  pipeline environment, so also stage the PyKX wheels in the license Volume
  (see [PyKX wheels](#pykx-wheels)).
- A customer-provided commercial KX license that permits third-party-cloud use.
- KDB-X either already in the pipeline environment, or staged as a KDB-X
  offline bundle in the same Unity Catalog Volume as the license. The
  connector never downloads KDB-X.

PyKX uses a dual-license model, including commercial terms for its `q.so`
components. Review the [KDB-X Python license terms][kx-license] and
[installation requirements][kx-install] before using this connector. PyKX,
`q.so`, KDB-X, the KX installer, offline bundles, and KX license files are not
bundled or redistributed with the connector. Each user must obtain and accept
the applicable KX terms and provide their own licensed runtime.

For this connector on Databricks, Personal and Community licenses are not
supported. Customers are responsible for obtaining a commercial KX license
whose terms expressly permit deployment on a third-party cloud platform.

See [NOTICE.md](NOTICE.md) for the connector dependency and attribution list.
No GPL, LGPL, or AGPL dependency is declared by the connector or identified
among its mandatory runtime dependencies.

[kx-license]: https://code.kx.com/pykx/4.0/license.html
[kx-install]: https://code.kx.com/pykx/4.0/getting-started/installing.html

## HDB layout

```text
/Volumes/<catalog>/<schema>/<volume>/hdb/
├── sym
├── 2024.01.01/
│   ├── TRADES/
│   └── QUOTES/
└── 2024.01.02/
    ├── TRADES/
    └── QUOTES/
```

The root `sym` file provides symbol enumeration indices. Date names must use
`YYYY.MM.DD`. Table discovery is case-insensitive and exposes logical
lower-case names such as `trades` and `quotes`.

## Create the connection

Create a Generic Lakeflow Connect connection with `sourceName: kx_kdb` and
the parameters from `connector_spec.yaml`. Stage the license and, unless
KDB-X is preinstalled, the KDB-X offline bundle in one Volume:

```text
/Volumes/<catalog>/<schema>/<volume>/
├── keys/
│   └── kc.lic               (or k4.lic)
└── kdbx/
    └── l64arm-bundle.zip    (l64-bundle.zip on x86_64)
```

```sql
CREATE CONNECTION kx_hdb TYPE GENERIC_LAKEFLOW_CONNECT
OPTIONS (
  sourceName 'kx_kdb',
  hdb_root_path '/Volumes/<catalog>/<schema>/<volume>/hdb',
  license_volume_path '/Volumes/<catalog>/<schema>/<volume>/keys',
  kdbx_offline_bundle_sha256 '<sha256 of l64arm-bundle.zip>'
);
```

The bundle is found in `license_volume_path` or its sibling `kdbx` directory;
set `kdbx_offline_bundle_path` to use another file in the Volume. Compute the
digest with `sha256sum l64arm-bundle.zip`; it is required with a bundle,
because the bundle's installer runs on every node. Which directory `QLIC`
points at in each setup is defined once, in the `license_volume_path`
description of `connector_spec.yaml`.

## KDB-X installation

When a bundle is configured, the first Python worker on each node:

1. copies the bundle from the Volume to an owner-only directory on local disk,
2. checks that the copy matches `kdbx_offline_bundle_sha256`,
3. runs `install_kdb.sh --offline -y` from the bundle with the license.

Other Python workers on the node wait for the install and reuse it. A bundle
that is replaced while an update runs fails that update, so all workers use
the same KDB-X build.

### Exit condition for the installer path

`runtime.py` installs packages and runs subprocesses at read time because the
framework has no way yet to give a connector a native runtime. It is a
stopgap for this connector only; other connectors should not copy it. It is
removed in steps, all tracked in
[#378](https://github.com/databrickslabs/lakeflow-community-connectors/issues/378):

- When [#361](https://github.com/databrickslabs/lakeflow-community-connectors/issues/361)
  is fixed (the managed-ingestion schema worker gets the pipeline
  environment): remove the PyKX wheel install from the license Volume and
  its `pip` subprocess.
- When KX publishes a stable PyKX 4: move the `pykx==4.0.0b5` pin to it.
- When the pipeline environment can provide KDB-X itself (a stable PyKX 4
  that ships it, or a framework way to install a native runtime): remove the
  offline bundle install (`install_kdb.sh`, the per-node lock and the bundle
  options).

After these steps, `runtime.py` keeps only the license setup (`QLIC`).

## PyKX wheels

A Python process that cannot import PyKX installs it from a `pykx` directory
inside the license directory, or next to it, in the same Volume:

```text
/Volumes/<catalog>/<schema>/<volume>/
├── keys/
└── pykx/
    ├── pykx-4.0.0b5-cp312-cp312-manylinux2014_aarch64.whl
    ├── toml-0.10.2-py2.py3-none-any.whl
    └── dill-0.4.1-py3-none-any.whl
```

Download the wheels for the pipeline's Python version and platform (current
serverless runtimes use Python 3.12 on ARM64):

```bash
pip download pykx==4.0.0b5 toml==0.10.2 dill==0.4.1 --pre --no-deps \
  --only-binary=:all: --python-version 3.12 --platform manylinux2014_aarch64 \
  -d pykx/
```

The first such process on a node copies the wheels whose SHA-256 matches the
digests that PyPI publishes for these releases, which are fixed in the
connector, to an owner-only directory on local disk, and installs those copies
with `pip install --no-index --no-deps --require-hashes`, under the same lock
as KDB-X. Later processes reuse that install. `toml` and `dill` are the PyKX dependencies that
the Databricks Runtime image lacks; the image provides the others. Without the
directory, such a process fails with an error that names the wheels to stage.

## Security boundaries

- Connection options (`hdb_root_path`, `discovery_sample_dates` and the
  bootstrap options `license_volume_path`, `kdbx_license_file_path`,
  `kdbx_license_kind`, `kdbx_offline_bundle_path` and
  `kdbx_offline_bundle_sha256`) belong on the connection. On a test managed
  pipeline, a table option could not replace a value set on the connection,
  but it could fill an option that the connection left unset, even though the
  connection's `externalOptionsAllowList` did not list it. To keep a table
  from filling a bootstrap option, set it on the connection. In pipelines
  that pass table options to the metadata call (`ingest.py`), a table option
  with one of these names fails the update. Reads receive connection and
  table options together, so bootstrap files are also limited to the Volume
  of `license_volume_path`. When the connection leaves them unset, table
  options can still select another bundle (with its digest) or license in
  that Volume, so grant write access on it only to the connection owner.
  Bootstrap files need
  `license_volume_path` inside a Unity Catalog Volume
  (`/Volumes/<catalog>/<schema>/<volume>/...`); for any other path,
  `kdbx_offline_bundle_path` and `kdbx_license_file_path` are rejected and no
  bundle is looked for.
- No option downloads software, chooses a package to install, or reads a
  Databricks secret. The connector runs `pip` only to install the PyKX wheels
  above, without a package index or pip configuration, and only files that
  match the digests fixed in the connector. Options that the connector
  rejects: `kdbx_install_mode`, `kdbx_install_bearer_token`,
  `kdbx_license_b64`, `kdbx_secret_scope`, `kdbx_install_bearer_secret_key`,
  `kdbx_license_b64_secret_key`, and `pykx_install_spec`.
- Table, column, and date names from the HDB are passed to q as arguments,
  never as q source. The connector opens individual splayed partitions and
  never loads the HDB root as a q database, so q scripts stored in the HDB are
  not executed.
- Symbolic links inside the HDB root are rejected: date partitions, table
  directories, every file in a table partition (including `.d` and
  nested-column companion files), and `sym`. Column names must be single path
  components.
- A license that must be materialized locally is written to an owner-only
  (`0600`) file in an owner-only (`0700`) directory; the license is never
  exported as an environment variable. The installer receives only locale,
  proxy, and certificate environment variables, and its errors are redacted.
- `install_kdb.sh` accepts the license only as a command-line argument
  (`--b64lic`/`--k4b64lic`), so while the installer runs, other users and
  processes on the same node can read the base64 license in the process list.
  In its non-interactive mode (`-y`) there is no file or standard-input
  option; it reads standard input only in interactive mode, which also asks
  menu questions. The installer also prints the license to its own output;
  the connector removes it from logs and errors. Use a preinstalled runtime to
  avoid this exposure.
- Offline bundle members with absolute paths, `..` components, or symbolic
  links are rejected before extraction.
- Setup changes only `QLIC`, `QHOME`, `PYKX_LICENSED`, and, once, `PATH` in
  the Python process. When the PyKX wheels are installed, their directory is
  also appended once to `sys.path` and `PYTHONPATH` (PyKX imports itself in a
  child process while it starts). With an offline bundle, `HOME` points at the
  install only while PyKX is imported, because embedded q reads
  `$HOME/.kx/config` at startup, and is then restored. The working directory
  is not changed.

## Connection parameters

| Parameter | Required | Description |
| --- | --- | --- |
| `hdb_root_path` | Yes | HDB root containing `sym` and date directories |
| `license_volume_path` | Yes | Directory (or license file) holding `kc.lic`, `k4.lic` or `kx.lic` (read as a `kc` license). Must be inside a Unity Catalog Volume to use an offline bundle or `kdbx_license_file_path`; every bootstrap file must be in that Volume |
| `kdbx_offline_bundle_path` | No | KDB-X offline bundle in the license Volume; use `l64arm-bundle.zip` on current serverless ARM64 and `l64-bundle.zip` on x86_64. Defaults to a bundle in `license_volume_path` or its sibling `kdbx` directory |
| `kdbx_offline_bundle_sha256` | With a bundle | SHA-256 of the offline bundle, checked on every node before installing; required whenever a bundle is used |
| `kdbx_license_file_path` | No | License file or directory in the license Volume; defaults to `license_volume_path`. `k4.lic` selects a commercial k4 license |
| `kdbx_license_kind` | No | `k4` (commercial `k4.lic`) or `kc` (`kc.lic`); defaults to the license file name, otherwise `kc` |
| `discovery_sample_dates` | No | Number of the oldest dates scanned when listing tables; `0` (the default) scans all |

## Table options

| Option | Default | Description |
| --- | --- | --- |
| `start_date` | First date | Inclusive partition filter |
| `end_date` | Last date | Inclusive partition filter |
| `max_dates_per_batch` | `1000` | Most dates admitted to one micro-batch |
| `max_tasks_per_batch` | `5000` | Most Spark tasks in one micro-batch; a single larger date is still admitted alone |
| `max_rows_per_task` | `1000000` | Most rows read by one Spark task |
| `min_partition_age_minutes` | `0` | Minimum time since a date's last file change before it is admitted |
| `missing_columns` | `fail` | `fail` stops at an older date whose `.d` lists a column without a file; `null` reads such columns as nulls and logs a warning. The newest date always needs every column |
| `missing_tables` | `fail` | `fail` stops at a date that has no directory for the table; `skip` admits such a date as empty (a sparse table), and a directory that appears for it later is not read |

The connection's `externalOptionsAllowList` lists these options (see
`connector_spec.yaml`); a test managed pipeline did not enforce that list
(see Security boundaries). In a managed ingestion pipeline, put table options
under `connector_options.community_connector_options.options`;
`table_configuration` only takes ingestion controls there, and other keys in it
are not passed to the connector:

```json
{
  "connection_name": "kx_hdb",
  "objects": [
    {
      "table": {
        "source_table": "trades",
        "destination_table": "trades_raw",
        "connector_options": {
          "community_connector_options": {
            "options": {
              "start_date": "2024.01.01",
              "end_date": "2024.12.31",
              "max_dates_per_batch": "60"
            }
          }
        }
      }
    },
    {
      "table": {
        "source_table": "quotes",
        "destination_table": "quotes_raw",
        "connector_options": {
          "community_connector_options": {
            "options": {
              "max_rows_per_task": "5000000",
              "min_partition_age_minutes": "30"
            }
          }
        }
      }
    }
  ]
}
```

In an `ingest.py` pipeline built from the generated source, put the same keys
in each table's `table_configuration`.

## Read model

1. The driver lists date directories by name.
2. `latest_offset()` admits dates after the committed offset, in order. A date
   is admitted only when its `.d` file and every column it lists exist. The
   table's newest date must also have columns of equal length. When
   `min_partition_age_minutes` is set, no file of the date may have changed
   within that time. Only the files the check reads are looked at: `.d` and
   the column used for the row count on older dates, `.d` and every column
   on the newest date. A `.d` file that lists no columns, such as one copied only up to
   its header, is incomplete. The batch stops before the newest date, or a
   recently changed date, until it passes. Any other incomplete date ends the
   batch just before it, so earlier dates are committed, and then fails the
   next batch instead of being skipped. A date without the table's directory
   is incomplete too, unless `missing_tables` is `skip`, and the dates skipped
   that way are logged once per batch. A date directory that disappears after
   it was listed fails the read, except for dates older than the table's first
   date: retention that removes the oldest dates, or dates older than the
   committed offset, is supported. Admission stops at `max_dates_per_batch`
   dates or `max_tasks_per_batch` tasks.
3. `get_partitions()` reads each admitted date's row count from the first
   column in `.d` and emits JSON-serializable
   `{date_partition, row_offset, row_count, total_rows}` descriptors of at
   most `max_rows_per_task` rows.
4. Each executor loads the root `sym` domain, checks that every schema column
   exists, has `total_rows` rows and has the q type of the schema, and reads
   only its rows, in slices of at most 10,000 rows. A column stored with
   another type fails the task with an error that names the column and both
   types; values are never coerced to null. A typed nested column (q meta
   type such as `J`, `F` or `P`) is an array of the element type, and each row
   must hold that element type; a mixed list column (blank meta type) is JSON
   text, with q nulls and float infinities as `null`. Records are emitted as Python
   dictionaries, q timestamps (`p` and `z`) are timezone-aware UTC values, and
   null symbols are ingested as empty strings. A task whose symbol columns hold an
   index past the end of the loaded root `sym` file fails instead, before it
   yields a row, so nothing from that date is committed.
5. The committed date offset prevents completed HDB dates from being read
   again.

## Limitations

- The schema comes from the first selected date partition. Columns that exist
  only in later partitions are not ingested; the driver logs a warning that
  names them once per table. A later partition without a schema column, or
  with a schema column of another q type, fails the read.
- q column names are case-sensitive and Spark column names are not, so a
  table with columns such as `Price` and `price` fails schema inference with an
  error naming both. Rename one of them in the HDB. Table directories are
  matched the same way: `Trades` and `trades` on one date, or a table whose
  directory name changes case from one date to the next, fail with an error
  that names both directories.
- Dates written earlier than the committed offset (backfills) are not read.
  With `missing_tables` set to `skip`, this includes a table directory that
  appears for a date the offset has already passed, so each table's dates
  must land in date order.
- Completeness relies on the writer creating `.d` after the column files, as
  `.Q.dpft` does. A writer that creates `.d` first or rewrites columns in
  place is detected only with `min_partition_age_minutes`, or when a column
  length differs from the planned row count.
- Copy or sync the root `sym` file before the date directories that use it.
  A batch that reads symbol indexes past the end of `sym` fails instead of
  committing empty symbols. If `sym` is still being copied, a later attempt
  succeeds; if the HDB's `sym` is short for good, the stream stops at that date
  until `sym` is repaired (for example, copied again from the source HDB) or
  `start_date` is moved past the affected dates. There is no option to skip
  such dates in the middle of the history: read around them with
  `start_date` and `end_date`, or repair `sym`.
- Managed ingestion infers the schema in a worker without the pipeline
  environment, which is why the PyKX wheels must be staged in the license
  Volume; see
  [issue #361](https://github.com/databrickslabs/lakeflow-community-connectors/issues/361).
  The move to a stable PyKX 4 release, and the removal of this install, are
  tracked in
  [issue #378](https://github.com/databrickslabs/lakeflow-community-connectors/issues/378).
- Use one license and one KDB-X bundle per pipeline. A Python worker loads one
  KDB-X runtime, so a worker that serves two connections with different
  license or bundle paths fails the second one, even when the license is the
  same file copied to two Volumes.
- An older date whose `.d` lists a column without a file (q cannot select
  that partition either) stops ingestion until the partition is repaired, for
  example with dbmaint's `addcol`, or `missing_columns` is set to `null`.
- Directory listings are reused for up to five minutes per Python worker.
- Segmented HDBs (`par.txt`) are not supported.

See `kx_kdb_api_doc.md` for the complete source, schema, offset, and runtime
contract.
