# `odata` connector version history

Newest releases first. Versions match `version` in `sources/odata/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.2.0 — 2026-12-16 - MINOR

### Changes
- Sets `batch_read_single_call`, so snapshot batch reads keep one `read_table` call under the framework's new offset-following batch read (framework 0.2.0). Without it, the first call's `{'delta_ok': False}` offset would re-read the table and return every row twice.
- Picks up the framework's data-loss fixes (see the framework change log).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.2.0`.

### Upgrade instructions
- No action required. To repair rows ingested with corrupted values, run a full refresh of the affected tables.

### Rollback
- Safe. Downgrading brings back the framework issues listed above.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/387

## 0.1.0 — 2026-11-03 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** OData.
- **Connection:** bearer token, HTTP basic auth, API key, or OAuth 2.0 (handled by the connector or by a Unity Catalog connection).
- **Tables:** the service's entity sets and contained collections, discovered from its `$metadata`.
- **Ingestion types used:** `cdc`, `snapshot`.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0,<1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295
