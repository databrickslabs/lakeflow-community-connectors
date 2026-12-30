---
name: implement-connector
description: "Single step only: implement the connector in Python when the API doc already exists. Do NOT use for full connector creation — use the create-connector agent instead."
disable-model-invocation: true
---

# Implement the Connector 

## Goal
Implement the Python connector for **{{source_name}}** that conforms exactly to the `LakeflowConnect` interface defined in  
[lakeflow_connect.py](../src/databricks/labs/community_connector/interface/lakeflow_connect.py). The implementation should be based on the source API documentation in `src/databricks/labs/community_connector/sources/{source_name}/{source_name}_api_doc.md` produced by the `research-source-api` skill.

**CRITICAL REQUIREMENT:** Refer to `src/databricks/labs/community_connector/sources/example/example.py` for concrete examples of different patterns. You should follow the patterns demonstrated in the example connector.

## File Organization

For simple connectors, keeping everything in a single `{source_name}.py` file is perfectly fine. If the main file grows beyond **1000 lines**, split it into multiple files for better maintainability. 

## Implementation Requirements

- **Schema:** In `get_table_schema`, prefer `StructType` over `MapType` to enforce explicit typing. Avoid flattening nested fields. Prefer `LongType` over `IntegerType` to avoid overflow. Do not convert the JSON into dictionaries based on the schema before returning in `read_table`; return the raw parsed JSON and let the framework handle type coercion.
- **Metadata:** If `ingestion_type` returned from `read_table_metadata` is `cdc` or `cdc_with_deletes`, both `primary_keys` and `cursor_field` are required.
- **Top-level cursor and keys:** `cursor_field` and every entry in `primary_keys` must name a **top-level** column of the table schema, never a dotted path like `attributes.updated_at`. Managed ingestion only resolves top-level columns for these: a nested cursor fails pipeline analysis with `SEQUENCE_BY_COLUMN_NOT_FOUND`, and a nested key is quoted as one literal column name that doesn't exist. If the source only exposes the value inside a nested object (common for JSON:API `attributes`), this is the one exception to "avoid flattening": keep the nested struct as is, and also add a top-level copy to `get_table_schema()` and to every record returned by `read_table` (and `read_table_deletes`). For example, add `StructField("updated_at", ...)` and yield `{**row, "updated_at": row["attributes"].get("updated_at")}`. Use the same type as the nested field.
- **Deletes:** If `ingestion_type` is `cdc_with_deletes`, you must implement `read_table_deletes()`. This method should return records with at minimum the primary key fields and cursor field populated.
- **Data Processing:** If a StructType field is absent in the response, assign `None` as the default value instead of an empty dictionary `{}`.
- **Nested values are never stored as Python repr:** a `StringType` column that receives a dict or list is stored as `str(value)` (`{'a': 1}`), which no one can parse later, and `MapType(StringType(), StringType())` does the same to every nested value. If a field can hold an object or array, declare it as `StructType` / `ArrayType`. If its shape really varies, keep `StringType` and yield `json.dumps(value)` yourself.
- **Dates and times:** parse cursor and filter values into timezone-aware `datetime` objects and compare those, never the raw strings. As strings, `"2026-03-01T10:00:00+05:30"` sorts after `"2026-03-01T05:00:00Z"`, but it is 30 minutes earlier. Make user-supplied start or end values timezone-aware before you compare them or do arithmetic with them, and keep the time of day the user gave.
- **Table Options:** Do not include parameters required by individual tables in the global connection options; rely on `table_options` instead.
- **Every table option is declared, validated and stable:**
  - Every key the code reads from `table_options`, in any module or helper, is listed in `external_options_allowlist` in `connector_spec.yaml` and documented in the README. The connection passes only allowlisted keys through to the connector, so a missing key never reaches your code in a deployed pipeline, even though local tests pass.
  - Parse each value once, at the top of the read. Raise `ValueError` that names the option and the value for anything malformed (not a number, below 1, an unknown enum value). Never clamp, ignore or silently default a bad value.
  - Never change what an existing option means. For example, turning a page-size option into a total cap breaks every pipeline that already sets it. Add a new option instead.
- **API Usage:** If a data source provides both a list API and a get API for the same object, always use the list API. Only call the get API for individual entries if explicitly requested. For child objects that require a parent identifier, list the parent objects first, then list child objects for each parent, and combine the results.

## Incremental read_table with offsets 

For incremental ingestion of tables (`cdc` and `append_only`), the framework calls `read_table` repeatedly within a single trigger run. Each call produces one microbatch. A trigger run stops when the returned `end_offset` equals `start_offset`.

**This termination condition is critical for Trigger AvailableNow.** The connector runs under `Trigger.AvailableNow`, which issues microbatches until the source reports "no more data available" — signalled by `read_table` returning `end_offset == start_offset`. If the connector keeps advancing the offset (e.g. by chasing continuously-arriving new data), the trigger never terminates and the pipeline hangs. Every incremental connector must guarantee this condition is reached — see **Guaranteeing Termination** below.

### Admission Control: `max_records_per_batch` 

Every incremental table **must** support a `max_records_per_batch` table option. This caps how many records a single `read_table` call returns to the framework, giving Spark a bounded microbatch to process. Without it, a single call could return millions of rows and overwhelm the Spark driver.

This is **orthogonal** to the query-scoping strategies below. Regardless of whether you use a sliding window, a server-side limit, or neither, you must still respect `max_records_per_batch` by stopping record accumulation once the count is reached.

**Exception — best-effort enforcement:** When the API does not support ascending sort and a sliding time-window is used (see below), `max_records_per_batch` becomes best-effort. The window must be drained completely to avoid skipping or duplicating records, so the actual batch size is governed by `window_seconds` rather than a strict record count.

### Ascending Sort Order Requirement

When a connector stops mid-way (due to `max_records_per_batch` or page limits), it checkpoints the max cursor value and resumes with `since=<that value>`. This only works if the API returns records **sorted ascending by the cursor field**. With descending order the max cursor comes from the first record, so `since` never advances — creating an infinite loop of re-fetching the same data.

**When the API does not support ascending sort**, use one of:
- **Sliding time-window (Strategy A below):** Query with both `since` and `until` so sort order within the window doesn't matter — the cursor advances to the window end regardless. In this mode `max_records_per_batch` is best-effort since the entire window must be drained.
- **Full read per batch:** Read all available data in a single batch and use the current time as the `since` filter for the next call. This avoids the sort-order problem entirely but only works for smaller datasets where fetching everything is practical.
- **Shared resumable helper (`libs/resumable.py`):** when the API pages by a stable key (an id or a durable keyset token) but the cursor is a different field (e.g. sorted by `ID`, filtered on `lastModified`), call `resumable_cdc_read` instead of checkpointing a max cursor. It resumes a pass from the saved page token, advances the watermark only after a full pass, and caps a batch by records (`max_records`) and by pages scanned (`max_pages`). Import it as `from databricks.labs.community_connector.libs.resumable import resumable_cdc_read` (the only form the merge can inline). The connector must then require `lakeflow-community-connectors>=0.3.0` in its `pyproject.toml` (`build_wheelhouse.py` only checks that the current framework is in range, so a lower floor isn't caught). See the Collibra `assets` reader for a full example.

### Query-Scoping Strategies

A common problem with incremental reads is that the query to the source API is too broad. For example, an API that accepts a `since` parameter but no `until` parameter forces the server to scan from `since` all the way to "now" — which can be slow or time out on large accounts. Two strategies exist to scope the query and avoid this:

**Strategy A — Sliding time-window** (for APIs with `since`/`until` or equivalent start/end time parameters):
Add a bounded end-time to the query. Instead of querying from `since` to now, query from `since` to `since + window_seconds`. Paginate all records within that window, then advance the cursor to the window end. If the window is empty, still advance the cursor so the next call slides forward. The `window_seconds` table option controls the window size. Provide a sensible default (e.g. 86400), but note that the optimal value depends on the data volume and it is up to the user to adjust it for their specific use case. For testing, always start with a very small value. Use this when the API supports both start and end time filters.

**Critical: the first call must have a bounded `since`.** Without it, the query is unbounded (everything up to `until`), which defeats the purpose of the window on large datasets. Resolve the starting cursor in this order:
1. **Prior offset** — `start_offset["cursor"]` from a previous read.
2. **User-supplied start** — a `start_timestamp` table option the user provides. This is the fallback when auto-discovery is not possible.
3. **Auto-discovery** — if the API allows it, peek at the oldest record to determine the starting point. For example: request page 1 with `per_page=1` (or equivalent small limit) and no time filters; if the API sorts ascending, the first record is the oldest. If it sorts descending, use the Link header or equivalent to find the last page, then read the last record from that page. This adds 1–2 lightweight API calls but avoids requiring the user to know when data starts.

**Strategy B — Server-side limit** (for APIs with `limit`/`max_results`/`page_size` parameters):
Pass a small `limit` parameter directly to the API so the server returns a bounded page. This keeps each individual API call small. Calls repeat until `max_records_per_batch` is reached.

**Choosing a strategy:** Start with the simplest approach (standard pagination + `max_records_per_batch`). If the source API doc warns about slow unbounded queries, or testing reveals timeouts/hangs, add Strategy A or B. If the API supports both time-range and limit parameters, prefer the sliding window (Strategy A) as it provides more predictable bounds.

### How to Stop Accumulating Records (Handling Batch Boundaries)

When accumulating records to reach `max_records_per_batch`, how you stop depends on the table's ingestion type. The issue is what happens if you stop in the middle of a set of records that all share the exact same cursor timestamp.

**For CDC / `cdc_with_deletes` tables (Client-side truncation is safe):**
- **What to do:** You can accumulate records and strictly truncate them on the client side to exactly `max_records_per_batch`. The client decides exactly when to stop, and you use the last processed record's timestamp as the offset.
- **Why it's safe:** The next trigger will query starting from that timestamp. It might re-fetch some of the records you already processed in the previous batch. However, CDC tables have primary keys, so Databricks will perform an Upsert (Merge) and safely deduplicate them.

**For Append-Only tables (NO client-side truncation):**
- **What to do:** You **must not** truncate records on the client side. You must process every record returned in the API's page. You stop making *additional* API calls once your total accumulated count reaches or exceeds `max_records_per_batch`.
- **Why truncation fails:** Append-only tables do not have primary keys and use Inserts instead of Upserts. If you stop halfway through a set of records with the same timestamp, the next trigger will query that timestamp again. The server will return those records again, resulting in permanent duplicate rows in Databricks (or data loss if the API uses strict greater-than `>` filtering).
- **How to control batch size:** Because you must process full pages, you must keep the server's pages small. You must use **Strategy B** (pass a small limit parameter, e.g., `limit=50`, directly to the API) so the server controls the boundary. You accumulate these small full pages until you reach or slightly exceed `max_records_per_batch`.

**Ties at the batch boundary (both types):** when several records share the cursor value at which you stop, the next read must still return the ones you did not emit, and must still make progress:
- Resume with an inclusive filter (`>=` the stored cursor). With a strict `>` filter, the tied records you did not emit are lost. If the API only supports `>`, stop *before* the tied group, or store a composite offset (cursor plus the last primary key).
- If every record in a batch has the same cursor value, an inclusive resume returns the same batch again forever. Emit the whole tied group, even past `max_records_per_batch`, so the cursor moves on.
- `max_records_per_batch` and a page-size option are different things. The cap bounds one `read_table` call, not the whole table, and never replaces the page size the API is asked for.

### The Offset Describes Exactly What Was Emitted

The returned `end_offset` is the resume point for the next call, so it must point at the first record you did **not** yield:
- When you stop because of the cap, save the resume state (next page token, last emitted cursor, partition position) *before* you break out of the loop. If you break first, the offset still holds the token that fetched the current page. The next call then re-emits that page, or stalls when the cap is at or below the page size.
- Never return `_init_ts`, the end of a window or "now" as the offset unless every record up to that point was yielded. Advance to the window end only when the window was drained, or when it was empty.
- Cover three starting states: the first run (no `start_offset`), a resume from a stored offset, and an empty window or empty page in the middle of a read.

### Guaranteeing Termination

The connector must ensure `read_table` eventually returns `end_offset == start_offset` to signal that all currently available data has been read. This happens in two cases:

1. **End of data:** The API indicates there are no more pages.
2. **Short-circuit at init time:** If a source system has continuous, high-volume updates and we do not short-circuit, the connector will keep fetching new records indefinitely and the trigger/microbatch will never finish. To prevent the connector from indefinitely chasing data that is actively being written, record `datetime.now(UTC)` in `__init__` (`self._init_ts`). At the top of each incremental read, if `start_offset` already has a cursor >= `_init_ts`, return immediately with `(iter([]), start_offset)`. Do **not** cap the cursor itself to `_init_ts` when yielding records; let the cursor be the last record's actual value so it advances naturally until it hits the short-circuit condition.

### Lookback Window

If the source API uses timestamp-based cursors (e.g. `since`/`updated_at`), apply a lookback window **at read time** (subtract N seconds from the cursor when building the API query), not in the stored offset. This avoids drift in the checkpointed cursor while still catching concurrently-updated records. **Important:** The lookback subtraction must only be applied once at the beginning of the trigger (e.g. tracking state on `self` during the first read), rather than re-applying the lookback on every subsequent pagination read within the same trigger. Store the raw `max_updated_at` as the offset.

### Testing Implications

These options are **critical for testing**. Without them, tests may hang or take forever by attempting to read the entire dataset from the source.

- Always configure a **small** `max_records_per_batch` in the test's `dev_table_config.json` (e.g., 100).
- If using a sliding window, start with a **small**: for example `window_seconds` (e.g., 300 or 3600).
- If using a server-side limit, start with a **small** for example `limit` (e.g., 5), or `max_pages` (e.g. 1)
- Gradually increase these values only if the small values do not generate enough data for testing.

## API Call Best Practices

- **Always set explicit timeouts:** Every HTTP request must include a `timeout` parameter (e.g., `timeout=20`). Without it, a slow API hangs the connector and tests indefinitely with no error output.
- **Prefer server-side filtering:** Push filters (`since`/`until` etc.) to the API instead of fetching everything and filtering in Python. Client-side filtering still forces the server to scan the full dataset, which can cause timeouts on large accounts.
- **Design for large accounts:** What works on a small dev account may hang on a production account with millions of records. Avoid unbounded full-history parameters like `date_range=all`. Always scope queries to a bounded range.
- **Stream, don't collect:** yield records as pages arrive. Don't build a list of a whole window or table in the driver. Give `max_records_per_batch` a finite default: with no default, one call reads the whole window into memory. Reuse one `requests.Session` for all calls. Don't re-scan data you already read on every batch.

## Retries and Errors

- **Retry what is transient, a bounded number of times:** retry HTTP 429, 500, 502, 503 and 504, and transport errors (`requests.ConnectionError`, `requests.Timeout`). Use exponential backoff and a fixed maximum number of attempts. Honour `Retry-After`, but cap the wait so one bad header can't stall a pipeline for hours. Start from the loop in `_request_with_retry` in `sources/example/example.py`. It checks only status codes because it talks to the in-process simulator. A real connector must also catch the transport exceptions around the HTTP call: a loop that only checks `status_code` never sees a dropped connection. Make the README describe exactly what is retried.
- **Never turn an error into "no data":** a 4xx, a permission error, an unparsable body or a partial response must raise with the status and the endpoint, not return empty rows or default values. This matters most for snapshot tables: an empty or partial snapshot deletes the missing rows from the target table. Skip a record only for a case the API documents (for example, a 404 for a child that was deleted after its parent was listed), and log each skip.
- **No silent fallbacks:** don't switch to another endpoint, scope or auth mode that returns fewer rows when the first one fails (for example, falling back from an admin API to a user API on any 401/403). If a fallback is intended, make it an explicit option and document it.
- **Log what the connector decides:** use a module logger, and log each retry (status, attempt, wait), each fallback and each skip at `WARNING`. Never log headers, tokens, full URLs carrying credentials, or response bodies that may hold credentials.

## Credentials

- Send credentials only in headers or the request body, never in the URL path or query string. A URL shows up in exception messages, logs and proxy logs.
- Send them only to the source's own API host. Don't attach the auth header to downloads from other hosts (CDN links, pre-signed URLs, redirects).
- Mark every credential parameter `secret: true` in `connector_spec.yaml` (see `generate-connector-spec`).

## Out of scope: ingestion-agent surface

The framework exposes an experimental ingestion-agent operation surface
(`spark.read.format("lakeflow_connect").option("operation", ...)`)
that's derived automatically from the `LakeflowConnect` methods you
implement. **Do not** subclass `SupportsIngestionAgent`, `AgentOperation`,
or any of the built-in op classes (`ListObjectsOp`, `ReadTableOp`,
…); do not override `agent_operations()`. The shape of the
customisation API is still being finalised. Just implement
`LakeflowConnect` — the agent surface comes along for free.

## Expose the DataSource class

In the source package's `__init__.py`, expose a `<Source>DataSource`
subclass of `LakeflowSource` that binds your connector via
`_lakeflow_connect_cls` (name = connector class with `LakeflowConnect`
replaced by `DataSource`, e.g. `GmailLakeflowConnect` → `GmailDataSource`).
This is required — it's what lets the source register through
`spark.dataSource.register(...)` / `find_data_source("{source_name}")`.
Set only `_lakeflow_connect_cls`; leave `_format_name` at its default and
add the class to `__all__`. Copy the shape from `sources/example/__init__.py`.

## Merge files
After completion, run `python tools/scripts/merge_python_source.py {source_name}` to generate the merged connector file `_generated_{source_name}_python_source.py`. 

## Before You Finish

These are the items reviews most often send back. Check each one in the same change, not in a follow-up:

1. **Docs match the code.** Re-read the README, `connector_spec.yaml` and `{source_name}_api_doc.md` against what the code now does: tables, parameters, table options and their defaults, what is retried, and how far back the first run reads. Fix whichever side is wrong.
2. **Version, change log and wheel.** For any change to packaged files, follow `build_connector_package`: bump `version`, add the `version-change-log.md` entry, rebuild `wheelhouse/{source_name}/`, and make `python tools/scripts/build_wheelhouse.py {source_name} --check --base origin/master` pass. A bump without a change-log entry fails that check.
3. **Pylint with the CI flags** (see "Running pylint" in `self-review-connector`). No unused code, no copied loops: if the same read loop appears for several tables, factor it out once.
4. **Stay inside the connector.** Don't edit `libs/`, `interface/`, `pipeline/` or the test harness in a connector change. If the connector needs a framework change, that is a separate PR with its own framework version bump.
