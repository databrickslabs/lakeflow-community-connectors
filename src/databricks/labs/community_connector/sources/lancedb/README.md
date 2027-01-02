# Lakeflow LanceDB Community Connector

Ingest tables from **LanceDB Cloud** — including their vector/embedding columns — into Databricks Delta tables via Lakeflow Connect. No coding required.

LanceDB is a vector database. Its tables are user-defined and fully dynamic, so this connector **discovers your tables automatically** at runtime. By default each table is read as a full-table snapshot (re-read in full on every run), and you can opt into incremental (`cdc`) or `append` ingestion per table. Vector/embedding columns come through as numeric arrays alongside your regular columns.

## Ingestion modes at a glance

Set the `ingestion_type` per-table option to choose how a table syncs (default `snapshot`):

| Mode | When to use | Requires | Behavior |
|------|-------------|----------|----------|
| `snapshot` *(default)* | Small/medium tables; you want a mirror of the current table each run | — | Full-table scan every run; rows upserted on `_rowid` (or your `primary_keys`). |
| `cdc` | Tables with an orderable "last updated" column and a column that identifies a row | `cursor_field` and `primary_keys` | Each run reads only rows where `cursor_field > last-synced-value`, in batches, and upserts them on `primary_keys`. |
| `append` | Immutable / log tables where rows are only ever inserted | `cursor_field` | Insert-only: each run appends only rows whose `cursor_field` is above the last-synced value (no upsert key). |

> **`cdc_with_deletes` is not supported.** LanceDB's REST API exposes no delete or change feed, so deletes cannot be captured incrementally. In `cdc` mode a row deleted in LanceDB simply stops receiving updates; it is not removed downstream. If you need deletes reflected, use `snapshot` mode (a deleted row stops appearing on the next full read).

---

## Prerequisites

- **LanceDB Cloud account and project**: Access to the LanceDB Cloud project (also called a "database") whose tables you want to ingest.
- **API Key**: The connector authenticates with an API key sent in the `x-api-key` header on every request. Generate one in the LanceDB Cloud console under **Settings → API Keys**.
- **Project name and region**: The connector builds its host from these two values: `https://{project_name}.{region}.api.lancedb.com`. Both are shown in your LanceDB Cloud dashboard next to the project.
- **Network access**: The Databricks environment running the connector must be able to reach `https://{project_name}.{region}.api.lancedb.com`.

---

## Step 1: Get Your LanceDB Credentials

1. Sign in to the **LanceDB Cloud** console.
2. Under **Settings → API Keys**, generate (or copy) an API key. Store it securely — you will need it when creating the connection.
3. From the Cloud dashboard, note your **project name** (the database identifier, e.g. `my-lancedb-project`) and its **region** (e.g. `us-east-1`). These become the first two labels of the API host.

> **Note:** `project_name` and `region` must contain only letters, numbers, hyphens, and underscores — they are interpolated directly into the API hostname.

---

## Step 2: Create a Connection in Databricks

1. In your Databricks workspace, go to **Add Data → Lakeflow Community Connectors**.
2. Search for **LanceDB** and click **Configure**.
3. Fill in the connection form:

| Field | Required | What to enter |
|-------|----------|---------------|
| **API Key** | Yes | Your LanceDB Cloud API key (`api_key`). Stored as a secret. |
| **Project Name** | Yes | Your LanceDB project/database identifier (`project_name`), e.g. `my-lancedb-project` |
| **Region** | Yes | The cloud region hosting the project (`region`), e.g. `us-east-1` |
| **External Options Allow List** | Yes | Copy and paste this value exactly: `columns,batch_size,filter_expression,ingestion_type,cursor_field,primary_keys,max_records_per_batch` |

> **Why do I need External Options Allow List?**
> This connector supports optional per-table settings (such as which columns to read, batch size, a filter, and the ingestion mode). The `externalOptionsAllowList` field tells Databricks which option names are allowed to pass through from your pipeline to the connector. Simply paste `columns,batch_size,filter_expression,ingestion_type,cursor_field,primary_keys,max_records_per_batch` into the field — you don't need to understand each option unless you want to customize behavior later (see [Optional Per-Table Settings](#optional-per-table-settings)).

4. Click **Test connection** to verify, then **Save**.

---

## Step 3: Configure Your Pipeline

Once the connection is saved, Databricks will guide you through creating an ingestion pipeline where you choose which tables to ingest.

**Tables are discovered dynamically.** LanceDB has no fixed list of tables — the connector lists whatever tables currently exist in your project via `GET /v1/table/`. Use the exact table names as they appear in LanceDB Cloud as the `source_table` value.

The pipeline configuration (stored in `ingest.py` in your workspace) looks like this — **you only need to edit the table list and any optional settings**:

```json
{
  "connection_name": "my_lancedb_connection",
  "objects": [
    { "table": { "source_table": "documents" } },
    { "table": { "source_table": "embeddings" } }
  ]
}
```

> **Tip — Start small:** Add one or two tables on the first run to verify credentials and confirm the data shape (including how vector columns land). Add the rest once you've confirmed the connection is working.

---

## Step 4: Run and Schedule the Pipeline

Run the pipeline from the Databricks UI or schedule it as a recurring job.

- **First run**: `snapshot` tables are read in full. `cdc` and `append` tables are read from the beginning in batches of up to `max_records_per_batch` rows, in cursor order, until the run reaches the table version it started on. This sets the starting cursor.
- **Subsequent runs**:
  - `snapshot` (default) — the table is re-read in full and upserted.
  - `cdc` — only rows newer than the last-synced cursor value are read (in batches) and upserted (no full re-scan).
  - `append` — only rows whose `cursor_field` is above the last-synced value are appended (in batches).
- Rows written to LanceDB while a run is in progress are picked up by the next run.

> **Use triggered runs, not continuous mode.** Each run pins the table version it starts on and keeps that pin until the run ends (see [How reads work](#how-reads-work)). This is what lets a run finish on a table that receives writes all the time. A long-lived stream therefore never moves past its first version: a pipeline in continuous mode, or a Spark stream with a `ProcessingTime` or continuous trigger, reads the table as it was when the stream started and sees no newer rows until it restarts. Run the pipeline as triggered updates, manually or on a schedule (each update is an `AvailableNow` run with a fresh pin). Continuous mode is not supported.

---

## Supported Tables

There is **no fixed table list** — every table in your LanceDB project is discoverable and ingestible. Use the exact table name from LanceDB Cloud as `source_table`. Each table's schema is read from `POST /v1/table/{name}/describe/`, so your actual columns and types are used automatically. If listing or describing fails (for example a wrong API key), the pipeline stops with the HTTP status and the service's message.

### How reads work

Every mode reads with a plain table scan: the connector sends LanceDB's query endpoint an empty vector, which skips the similarity search and returns rows in storage order. It pages through the table `batch_size` rows at a time, asking each time for rows after the last `_rowid` it received, so the order cannot shift between pages. This is **not** a similarity search — every matching row comes back.

The first time a run touches a table, the connector reads the table's current **version** and pins every query of that run to it. A run therefore reads one consistent snapshot, and rows written while it runs are picked up by the next run, so a run on a table that receives writes all the time still finishes. The pin is not refreshed during a run, which is why continuous mode is not supported (see [Step 4](#step-4-run-and-schedule-the-pipeline)).

The query API has no ORDER BY, so paging relies on the plain scan returning rows in `_rowid` order. That order was checked on LanceDB Cloud with 49,484 rows across 21 fragments, including deleted and updated rows, at page sizes from 1 to 10,000. The connector also checks it on every read. Each page must be strictly increasing in `_rowid` and start after the previous page, and when a scan finishes, its row count must match the service's `count_rows` for the same filter and table version. If either check fails, the read stops with an error rather than skipping rows.

Streaming batches use Spark's partitioned stream reader: each batch is stored as a cursor window (`since < cursor <= until`) together with the pinned table version, and the rows are read in that window. If Spark replays a batch, or a range that spans several batches, it re-reads exactly that window, so no rows are skipped or added.

- **`snapshot` (default):** the scan returns the whole table each run; rows are upserted on `_rowid` (or your `primary_keys`).
- **`cdc`:** requires a `cursor_field` — an **orderable column** such as an `updated_at` timestamp or an increasing id — and `primary_keys`. LanceDB's query API cannot sort, so each batch is cut in two steps: the connector first reads only the cursor column of rows newer than the last-synced value and keeps the `max_records_per_batch` smallest values, then reads the full rows up to and including the largest of those. Rows that share that value always land in the same batch, so none are skipped. The filter runs server-side (AND-combined with any `filter_expression`). Rows whose cursor is null are not read.
- **`append`:** insert-only. Requires a `cursor_field` that only grows for new rows (e.g. `created_at` or an increasing id); batches are cut the same way as `cdc`, and rows are appended with no primary key.

> **Late rows are not read.** `cdc` and `append` remember the highest cursor value they have read and next ask only for rows above it. A row that is written later with a cursor value at or below that point (for example an `updated_at` set by a client whose clock lags, or a back-dated value) is never read. Use a `cursor_field` that only grows for new and changed rows, such as an `updated_at` set by your write path at write time, or an id from a sequence. A `snapshot` table has no cursor and always reflects the current table.

> **`cdc` does not capture deletes.** LanceDB has no delete/change feed, so `cdc_with_deletes` is not supported. A row deleted in LanceDB stops receiving `cdc` updates but is not removed downstream. Use `snapshot` mode if you need deletes reflected (a deleted row stops appearing on the next full read).

> **Why `_rowid` is not used for `cdc` or `append`.** `_rowid` is LanceDB's row *address* — `(fragment_id << 32) | offset` — unless the table was created with [stable row IDs](https://lance.org/guide/row_ids/). Updating a row, or compaction rewriting its fragment, gives the row a new `_rowid`. As a `cdc` key, an update would leave the old row behind as a duplicate; as an `append` watermark, compaction would re-append old rows. In `snapshot` mode a changed `_rowid` only means the row is replaced in that run's result, so it is the default merge key there. If your table has a natural key, set `primary_keys` anyway.

---

## Optional Per-Table Settings

These settings are **optional** — all tables work without them. On a managed ingestion pipeline (created from the **Add data** UI or `community-connector create_pipeline`), put them under `connector_options.community_connector_options.options` on the table, not in `table_configuration`. `table_configuration` only takes the pipeline's own ingestion controls (`scd_type`, `primary_keys`, `sequence_by`), and the service drops any other key you put there without an error.

```json
{ "table": {
    "source_table": "documents",
    "connector_options": {
      "community_connector_options": { "options": { "batch_size": "2000" } }
    }
  }
}
```

> **One table per pipeline when settings differ.** The managed ingestion service merges every table's `community_connector_options` into one set of options for the whole pipeline, so if two tables set the same option, both get one value. Put tables whose settings differ (for example a `cdc` table and a `snapshot` table) in separate pipelines. Tables with identical settings, or several `snapshot` tables with no options, can share one.

| Option | Default | Description |
|--------|---------|-------------|
| `ingestion_type` | `snapshot` | Ingestion mode: `snapshot`, `cdc`, or `append` (see [Ingestion modes](#ingestion-modes-at-a-glance)). |
| `cursor_field` | *(none)* | **Required for `cdc` and `append`.** Name of an orderable column (e.g. an `updated_at` timestamp or an increasing id). For `append`, the column must only grow for new rows. |
| `primary_keys` | `["_rowid"]` (`snapshot`) | JSON array of column names used as the merge/upsert key, e.g. `["id"]`. **Required for `cdc`** (`_rowid` changes when a row is updated, see above). Ignored for `append`. |
| `max_records_per_batch` | `1000` | (`cdc` / `append`) Target number of rows per microbatch; must be at least `1`. A batch can be larger when many rows share the cut-off cursor value, because those rows are always kept together. |
| `columns` | *(all columns)* | JSON array of column names to read, e.g. `["id", "file_name"]`. Prunes the columns fetched — useful to exclude large vector or binary columns. Applied both in the request and re-checked client-side. `_rowid`, the `primary_keys` (`snapshot` / `cdc`) and the `cursor_field` (`cdc` / `append`) are always kept, even when not listed. |
| `batch_size` | `1000` | Number of rows fetched per request (the query API's top-`k`), also the pagination page size. Must be between `1` and `10000`; any other value stops the pipeline with an error. In `cdc` and `append` mode, the pass that picks each batch's cursor bound reads only the cursor column and always pages at `10000`. |
| `filter_expression` | *(none)* | A Lance SQL filter applied server-side, e.g. `category = 'news'`. For `cdc` and `append` it is AND-combined with the cursor filter. |

**Full example: a `cdc` pipeline for one table:**

```json
{
  "connection_name": "my_lancedb_connection",
  "objects": [
    {
      "table": {
        "source_table": "documents",
        "connector_options": {
          "community_connector_options": {
            "options": {
              "ingestion_type": "cdc",
              "cursor_field": "updated_at",
              "primary_keys": "[\"id\"]",
              "max_records_per_batch": "1000",
              "columns": "[\"id\", \"text\", \"category\", \"updated_at\"]",
              "filter_expression": "category = 'news'"
            }
          }
        }
      }
    }
  ]
}
```

An `append` pipeline looks the same with `"ingestion_type": "append"` and `"cursor_field": "created_at"` (no `primary_keys`). A `snapshot` pipeline needs no options at all.

> **Tip — exclude large binary columns to control cost:** Vector (`embedding`/`vector`) and binary columns can be large. For example, a `people` table with an `image_bytes` blob column can be projected to skip that column entirely — `"columns": "[\"id\", \"file_name\", \"gender\", \"age\"]"` — so the large image payloads are never fetched. Since `snapshot` runs re-read the table in full, excluding columns you don't need downstream substantially reduces transfer size and cost.

---

## Schema Notes

### How columns are read

- **Schema source:** Each table's Spark schema is derived from the LanceDB `describe` endpoint (`POST /v1/table/{name}/describe/`), which returns the table's Arrow field list. A failed `describe` stops the pipeline with the error; there is no built-in fallback schema.
- **Query results:** Rows come back as **Apache Arrow IPC** (the file format; the stream format is also accepted) and are converted to rows of `column name → value`.
- **Vector / embedding columns:** A `fixed_size_list` column is your embedding/vector column. It is read as an **array of numbers** using the element type `describe` reports (`ArrayType(FloatType)` for `float`, `ArrayType(DoubleType)` for `double`).
- **Required columns:** with a `columns` projection, the primary key and cursor columns are added automatically, and a `primary_keys` or `cursor_field` that names a column the table does not have stops the pipeline with an error.
- **System columns:** `_rowid` is always requested and is always part of the schema, even when `columns` is set (it is the default `snapshot` merge key). `_distance` is never returned, because reads are not similarity searches.
- **Cursor offsets:** For `cdc` / `append`, timestamp and date cursor values are stored in the checkpoint as ISO 8601 strings; numeric cursors are stored as numbers.

### Data type mapping

The `describe` field types (Arrow-derived) map to Spark/Delta types as follows. Types may arrive as a structured object (`{"type": "int64"}`) or a flattened string (e.g. `"fixed_size_list<float32>[384]"`); both are handled.

| LanceDB / Arrow type | Spark / Delta type | Notes |
|----------------------|--------------------|-------|
| `string`, `utf8`, `large_string` | `StringType` | Text data. |
| `int8`/`int16`/`int32`/`int64` (and unsigned variants) | `LongType` | All integer widths map to `LongType` to prevent overflow. |
| `float32`, `float`, `float16` | `FloatType` | Single precision. |
| `float64`, `double` | `DoubleType` | Double precision. |
| `bool`, `boolean` | `BooleanType` | `true`/`false` flags. |
| `binary`, `large_binary`, `fixed_size_binary` | `BinaryType` | Raw bytes (images, BLOBs). Consider excluding large blob columns via `columns` to control cost. |
| `date`, `date32`, `date64` | `DateType` | — |
| `timestamp` | `TimestampType` | — |
| `fixed_size_list` (embedding/vector column) | `ArrayType(FloatType)` / `ArrayType(DoubleType)` | The vector column. `length` gives the embedding dimension. |
| `list`, `large_list` | `ArrayType(...)` | Variable-length array; the element type is mapped recursively, so `list<struct<...>>` becomes `ArrayType(StructType(...))`. |
| `struct` | `StructType` | Nested records are mapped field-by-field. |
| *(any unrecognized type)* | `StringType` | Safe fallback. |

---

## Troubleshooting

### Authentication failures (`401` / `403`)
- Verify the `api_key` is correct and has not been revoked. Generate a new one in the LanceDB Cloud console under **Settings → API Keys** if needed.
- `401`/`403` are treated as non-retryable — they indicate a bad or under-privileged key, not a transient error. The error message names the `api_key`, `project_name` and `region` parameters to check.

### Connection / host errors
- Confirm `project_name` and `region` exactly match what LanceDB Cloud shows for your project. The connector builds its host as `https://{project_name}.{region}.api.lancedb.com`; a wrong project or region resolves to the wrong (or nonexistent) host.
- Both values may contain only letters, numbers, hyphens, and underscores; anything else is rejected before a request is sent.

### A table isn't showing up
- Table discovery reads the current tables in your project on each run. Make sure the table exists in this project (and region) and that the API key has access to it. Use the exact table name from LanceDB Cloud as `source_table`.

### A `cdc` or `append` table is ingested as a full snapshot
- Check where the options are in the pipeline spec. They must be under `connector_options.community_connector_options.options`. Keys such as `ingestion_type` or `cursor_field` under `table_configuration` are dropped by the service without an error, and the table then runs with the default `snapshot` mode.
- The pipeline's event log shows the mode: a `flow_definition` event with `flow_type` `SNAPSHOT_CHANGE` is a snapshot.
- `databricks pipelines get` does not show `community_connector_options` (the SDK has no field for it). To see what the pipeline has stored, read the raw API: `databricks api get /api/2.0/pipelines/<pipeline_id>`.

### Tables in one pipeline fail with a column from another table's settings
- The service merges every table's options into one set for the whole pipeline, so every table receives the same `cursor_field`, `primary_keys` and so on. A `cdc` table on `updated_at` and an `append` table on `created_at` in one pipeline fail with `LanceDB table '<name>' has no column(s) ['created_at'] named by the 'primary_keys' / 'cursor_field' table options`.
- Put tables whose settings differ in separate pipelines. Tables with identical settings can share one pipeline.

### Rate limiting (`429`) or transient errors (`5xx`)
- LanceDB Cloud does not publish rate limits. The connector retries `429`, `500`, `502`, `503`, and `504` responses with exponential backoff, honoring the `Retry-After` header when present (waits of up to 60 seconds).
- If you see persistent throttling, widen the pipeline schedule interval.

### Query is slow or times out on large tables
- Lower or raise `batch_size` (range `1`–`10000`) to tune request size; the default is `1000`.
- Use the `columns` option to read only the columns you need — excluding large vector/binary columns can substantially reduce transfer size.
- **`cdc` / `append` first runs on large tables:** each batch first reads the cursor column of every row after the last-synced value, to find where the batch ends. That pass costs more per batch the more rows remain, so a backfill with many small batches does more work than one with fewer, larger ones. Raise `max_records_per_batch` (the default is `1000`) for the first run of a large table. Later runs only see new rows, so they stay cheap.
- **Tested volume:** a 49,484-row table with a 64-dimension vector, 21 fragments, deleted rows and updated rows was ingested completely on Databricks serverless as both `snapshot` and `cdc` (batches of 5,000). Each run took about 1.5 minutes, and a second run added no rows.

### A read stops with "out of `_rowid` order" or "count_rows reports"
- Every scan checks that rows arrive in increasing `_rowid` order and that their number matches the service's `count_rows` for the same filter and table version. The read stops rather than skip or invent rows if either check fails.
- Re-run the pipeline. If the error repeats, report it together with the table's `describe` output (row count, fragments, deleted rows): it means the service returned rows in an order the connector cannot page safely.

---

## Reference

| Resource | Link |
|----------|------|
| LanceDB Cloud REST — List Tables | https://docs.lancedb.com/api-reference/rest/table/list-all-tables |
| LanceDB Cloud REST — Describe Table | https://docs.lancedb.com/api-reference/rest/table/describe-information-of-a-table |
| LanceDB Cloud REST — Query a Table | https://docs.lancedb.com/api-reference/rest/table/query-a-table |
| Lance row IDs and row addresses | https://lance.org/guide/row_ids/ |
| LanceDB authentication docs | https://docs.lancedb.com/enterprise/authentication |
| Connector implementation | `src/databricks/labs/community_connector/sources/lancedb/lancedb.py` |
| Connector schemas | `src/databricks/labs/community_connector/sources/lancedb/lancedb_schemas.py` |
| Connector spec | `src/databricks/labs/community_connector/sources/lancedb/connector_spec.yaml` |
