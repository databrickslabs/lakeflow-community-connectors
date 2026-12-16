# `microsoft_purview` connector version history

Newest releases first. Versions match `version` in `sources/microsoft_purview/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 1.0.2 — 2026-12-10 - PATCH

### Changes
- Compare `systemData.lastModifiedAt` cursors as parsed timestamps with 100-ns precision, not as strings. Purview writes `Z` with 7 fractional digits, which compares wrongly as a string against other ISO-8601 spellings, and Python 3.10's `datetime.fromisoformat` rejects 7 digits.
- A batch in which no record has a parseable cursor now fails the read with an error that names the table and an example value, instead of Spark's `SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE`. It means Purview changed its timestamp format, so the run stops rather than drop the rows.
- README: note Microsoft's announcement that Purview Data Governance support ends Nov 12, 2027; correct where table options go for managed and `ingest.py` pipelines.

### Compatibility
- Affects `data_products` and `terms`. `business_domains` keeps its behavior.
- Offsets saved by 1.0.1 (raw Purview `Z` strings) resume unchanged.
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- No action required.

### Rollback
- Downgrading to 1.0.1 is safe and brings back the string compare.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/286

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
