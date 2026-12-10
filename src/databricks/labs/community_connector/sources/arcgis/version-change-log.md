# `arcgis` connector version history

Newest releases first. Versions match `version` in `sources/arcgis/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-09 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** ArcGIS Feature Service (ArcGIS Online and ArcGIS Enterprise), REST API.
- **Connection:** `service_url` and an optional `token` (API key or access token, sent in the `X-Esri-Authorization` header).
- **Tables:** discovered from the service: `layer_<id>_<name>` for feature layers, `table_<id>_<name>` for non-spatial tables.
- **Ingestion types used:** `cdc` (keyset on edit date + `OBJECTID`) for layers with editor tracking, `append` (keyset on `OBJECTID`) otherwise.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0,<1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/76
