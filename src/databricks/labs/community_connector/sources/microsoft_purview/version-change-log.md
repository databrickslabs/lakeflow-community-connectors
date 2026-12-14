# `microsoft_purview` connector version history

Newest releases first. Versions match `version` in `sources/microsoft_purview/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 1.1.0 — 2026-12-11 - MINOR

### Changes
- Three opt-in data quality tables, enabled with the connection option `include_data_quality`: `dq_assets`, `dq_rules` and `dq_rule_results` (latest run per asset, with its `jobId`). `dq_rules` keeps each rule's `typeProperties`, `filters` and `threshold` as JSON, and the whole rule in `rule_json`. `dq_assets` keeps a data product's asset that the catalog no longer has, with a null `fqn`. They read the Purview Data Quality API (`2026-01-12-preview`) per business domain and its subdomains, through the data products (where portal-made rules are stored) and the domain's assets outside any data product.
- `business_domains`, `data_products` and `terms` now follow a `nextLink` after an empty page instead of stopping there, fail on a `nextLink` they already followed, and fail on a page without a records list instead of reading it as empty.

### Compatibility
- Existing tables keep their schemas and ingestion types. Without `include_data_quality`, `list_tables()` returns the same three tables as 1.0.1. A read that got an empty page with a `nextLink` now continues to the next page.
- The `dq_*` tables need a data quality role on each governance domain they read. The read-only roles Microsoft documents are Data Quality Metadata Reader and Data Quality Reader, each with Governance Domain Reader and Global or Local Catalog Reader. Live, a user with only Data Catalog Reader got `DataQualityEntityAccessForbidden` on domains without a data quality role, and read everything with Data Quality Steward and Data Product Owner on the domain. The reader roles were not tried live.
- Validated live on 2026-12-11 against a test tenant with a user token: domains, subdomains, data products, data assets, and 8 rules of 8 types through both paths, with `continuationToken` paging on the domain asset list. `dq_rule_results` was not validated live, because data quality scans could not run in that tenant; it is checked against the documented response shape only.
- Requires framework `lakeflow-community-connectors>=0.1.0,<1.0` (adds the upper cap).

### Upgrade instructions
- No action required. Set `include_data_quality` to `true` on the connection to use the new tables.

### Rollback
- Safe: downgrading to 1.0.2 removes the three tables and restores the old paging.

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
