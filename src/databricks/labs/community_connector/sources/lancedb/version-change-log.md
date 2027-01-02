# `lancedb` connector version history

Newest releases first. Versions match `version` in `sources/lancedb/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-09 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** LanceDB Cloud.
- **Connection:** API key, project name and region.
- **Tables:** discovered at runtime from `GET /v1/table/`; no fixed list.
- **Ingestion types:** `snapshot` (default), plus opt-in `cdc` (requires `cursor_field` and `primary_keys`) and `append` (requires `cursor_field`) per table.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/241
