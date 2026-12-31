# `microsoft_purview` connector version history

Newest releases first. Versions match `version` in `sources/microsoft_purview/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 1.1.1 — 2026-12-21 - PATCH

### Changes
- Compare `systemData.lastModifiedAt` cursors as parsed timestamps with 100-ns precision, not as strings. Purview writes `Z` with 7 fractional digits, which compares wrongly as a string against other ISO-8601 spellings, and Python 3.10's `datetime.fromisoformat` rejects 7 digits.
- A read in which no record has a parseable cursor now fails with an error that names the table and an example value, instead of Spark's `SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE`: it means Purview changed its timestamp format.
- A few records without a parseable cursor beside normal ones are emitted, with a warning, even on a quiet table. They're tracked under an optional `uncursored_rows` offset key (`{id: fingerprint of the stored record}`; if a row is listed twice in one read, the first copy wins), so the batch advances, later reads skip them while they're unchanged, and an edited one is emitted again. Only rows still without a cursor are kept in the offset.
- Removed the unused `DEFAULT_MAX_RECORDS_PER_BATCH` constant (no table reads `max_records_per_batch`).
- README: note Microsoft's announcement that Purview Data Governance support ends Nov 12, 2027; correct where table options go for managed and `ingest.py` pipelines.
- A `lastModifiedAt` near the date limits (e.g. `0001-01-01T00:00:00+05:00`) is treated as unparseable instead of raising `OverflowError` and failing the read.

### Compatibility
- Affects `data_products` and `terms`. `business_domains` keeps its behavior.
- Offsets saved by 1.1.0 and earlier (raw Purview `Z` strings) resume unchanged; the optional `uncursored_rows` key is added only when such records appear, and 1.1.0 ignores it on rollback.
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- No action required.

### Rollback
- Prefer a fix forward. Downgrading to 1.1.0 brings back the string compare, and while any record lacks a parseable `lastModifiedAt`, 1.1.0 returns it at an unchanged offset, which Spark rejects (`SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE`).

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/286

## 1.1.0 — 2026-12-17 - MINOR

### Changes
- Three opt-in data quality tables, enabled with the connection option `include_data_quality`: `dq_assets`, `dq_rules` and `dq_rule_results` (latest run per asset, with its `jobId`). `dq_rules` keeps each rule's `typeProperties`, `filters` and `threshold` as JSON, and the whole rule in `rule_json`; a JSON column is null only when the field is absent or `null`. `dq_assets` keeps a data product's asset that the catalog no longer has, with a null `fqn`. They read the Purview Data Quality API (`2026-01-12-preview`) per business domain and its subdomains, through the data products (where portal-made rules are stored) and the domain's assets outside any data product.
- New table option `root_domain_ids` on the `dq_*` tables: one domain ID or a comma-separated list, so one read can cover every domain the principal has Data Quality roles on. Each root is read with its subdomains, in the order given, and each domain once. An unknown root fails the read. `domain_id` on a `dq_*` table fails before any request, with an error naming `root_domain_ids`. `root_domain_ids` is in `external_options_allowlist`.
- The `dq_*` tables read a snapshots or catalog data asset 404 as "not found" only when its body has an `error.code` ending in `NotFoundError`, as the live API sends for an asset with no run yet or a deleted catalog asset. Any other 404, such as a wrong route's empty body, fails the read instead of emptying the snapshot. A rules 404 always fails the read, because live, an asset with no rules answers `200 []`.
- Each `dq_*` read logs one INFO line, after its last row, with the `root_domain_ids` it used and its counts of domains, data products, assets, 404s and rows.
- `business_domains`, `data_products` and `terms` now follow a `nextLink` after an empty page instead of stopping there, fail on a `nextLink` they already followed, and fail on a page without a records list instead of reading it as empty.
- `data_products` and `terms` fail when the server returns the same page again, as a server that ignores `skip` would, instead of ending the read early with no error. The check compares the whole page, so a page whose first record repeats the previous page's, but whose other records differ, no longer ends the read.
- Every API error names the URL that failed, without its query string. A 401 or 403 also says that the token may have expired or may lack the needed role. On the data quality calls of the `dq_*` tables, it names a Data Quality role on the governance domain.
- A 200 whose JSON body is `null` fails the read with an error naming the call and the URL without its query string, so it can't read as "not found" and empty a `dq_*` snapshot or clear an `fqn`.
- `dq_rule_results` fails the read with the `dq_snapshots` "unrecognized response" error when a snapshots response is a list, instead of an `AttributeError`. `dq_rules` and `dq_rule_results` fail the read on a rule or result whose `id` is missing or empty, with an error naming the table and the URL, instead of writing a null primary key. Microsoft's reference for the Data Quality API doesn't mark `id` as required.
- The docs now record that Purview's `orderBy` can't sort `data_products` or `terms` by `lastModifiedAt` (live on 2026-12-17), and which values `order_by` accepts.

### Compatibility
- Existing tables keep their schemas and ingestion types. Without `include_data_quality`, `list_tables()` returns the same three tables as 1.0.2. A read that got an empty page with a `nextLink` now continues to the next page.
- `business_domains`, `data_products` and `terms` now fail on a page without a records list, where 1.0.2 read it as empty, and on a `nextLink` they already followed, where 1.0.2 could follow it again.
- `data_products` and `terms`: a read that got the same page twice used to stop quietly with the records read so far, and now fails. The live API pages by `skip`, so a correct read is not affected. 1.0.2 also stopped quietly when only a page's first record repeated the previous page's first record, so it could drop the rest of such a read; 1.1.0 reads it.
- `data_products` and `terms` now reject a comma in `domain_id`, because the API's `domainId` filter takes one value. Before, such a value went to the API, and Purview answered 400 (`The value '...' is not valid.`, checked live on 2026-12-17). The connector now raises before the request, with an error naming the option and pointing to `root_domain_ids` on the `dq_*` tables. A single ID is sent as before.
- The `dq_*` tables need a data quality role on each governance domain they read. The read-only roles Microsoft documents are Data Quality Metadata Reader and Data Quality Reader, each with Governance Domain Reader and Global or Local Catalog Reader. Live, a user with only Data Catalog Reader got `DataQualityEntityAccessForbidden` on domains without a data quality role, and read everything with Data Quality Steward and Data Product Owner on the domain. The reader roles were not tried live.
- Validated live on 2026-12-11 against a test tenant with a user token: domains, subdomains, data products, data assets, and 8 rules of 8 types, all on the data product path. The domain asset list answered in its `{continuationToken, response}` shape, with no assets outside a data product; on 2026-12-17 it answered `{"continuationToken": null, "response": []}`. Paging by token, and the domain-path rules and snapshots, are tested in the simulator only. A second check on 2026-12-17 read the 404 bodies for a snapshot with no run, an unknown data asset and a wrong route, and `200 []` for the rules of an asset with no rules. `dq_rule_results` was not validated live, because data quality scans could not run in that tenant; it is checked against the documented response shape only.
- Requires framework `lakeflow-community-connectors>=0.1.0,<1.0` (adds the upper cap).

### Upgrade instructions
- No action required. Set `include_data_quality` to `true` on the connection to use the new tables.

### Rollback
- Safe: downgrading to 1.0.2 removes the three tables, restores the old paging, and brings back the quiet stop on a repeated page.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/362

## 1.0.2 — 2026-12-16 - PATCH

### Changes
- Picks up the framework's data-loss fixes (framework 0.2.0): micro-batch replay no longer leaves a gap, the delete stream always reads deletes, and binary and large integer values are no longer corrupted.

### Compatibility
- No configuration change.

### Upgrade instructions
- No action required. To repair rows ingested with corrupted values, run a full refresh of the affected tables.

### Rollback
- Safe. Downgrading brings back the framework issues listed above.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/387

## 1.0.1 — 2026-11-13 - PATCH

### Changes
- Empty objects (`{}`) in struct fields, such as `additionalProperties` on `data_products`, become null. The framework rejected them, which aborted the pipeline.
- Log the connector version once per process at INFO, so a pipeline's version can be read from its logs.

### Compatibility
- Affects `data_products` (empty structs). No offset or schema change.
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- No action required.

### Rollback
- Downgrading to 1.0.0 brings back the empty-struct failure.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/317

## 1.0.0 — 2026-11-04 - MAJOR

### Changes
- Page `data_products` and `terms` with `skip`/`top` instead of `nextLink`. These Purview endpoints don't return a `nextLink`, so 0.1.0 stopped after the first page and ingested at most one page (100 records by default) of each table.
- `business_domains` still follows `nextLink`.

### Compatibility
- Breaking change affecting the `data_products` and `terms` tables: tables ingested with 0.1.0 may be missing records.
- Other tables retain their existing behavior. No connection or configuration changes.
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- Run a full refresh of `data_products` and `terms` after upgrading. Both are `cdc` on `lastModifiedAt`, so records 0.1.0 skipped that have older timestamps are never picked up incrementally.

### Rollback
- Downgrading to 0.1.0 brings back the truncation; prefer a forward fix.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/305

## 0.1.0 — 2026-11-03 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Microsoft Purview.
- **Connection:** API token, or a service principal (OAuth M2M).
- **Tables (3):** `business_domains`, `data_products` and `terms`.
- **Ingestion types:** `cdc` (2), `snapshot` (1).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295
