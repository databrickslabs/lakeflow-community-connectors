# `elasticsearch` connector version history

Newest releases first. Versions match `version` in `sources/elasticsearch/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-21 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Elasticsearch 8.x / 9.x, self-managed or Elastic Cloud.
- **Connection:** endpoint plus an API key, a bearer token, or user name and password.
- **Tables:** dynamic — every open index, alias and data stream the credentials can see.
- **Columns:** the mapped fields plus `_index` and `_id`; primary key `_id`. A cursor field inside an object, or with a dotted name, is also copied to a top-level `_cursor` column.
- **Ingestion types:** `cdc` when a date cursor field (`@timestamp`, `timestamp` or `updated_at`) exists, `snapshot` otherwise; `append` and custom cursor fields via table options.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/68
