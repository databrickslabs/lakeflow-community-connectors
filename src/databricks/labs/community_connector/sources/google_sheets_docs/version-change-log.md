# `google_sheets_docs` connector version history

Newest releases first. Versions match `version` in `sources/google_sheets_docs/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.2.1 — 2026-12-17 - PATCH

### Changes
- The generated Spark source can be registered without serializing the driver's Spark session.
- The generated reader supports the optional AvailableNow hook. This connector keeps its existing trigger behavior.

### Compatibility
- All tables retain their existing schemas and offsets. Requires `lakeflow-community-connectors>=0.2.0`.

### Upgrade instructions
- No action required.

### Rollback
- Downgrading to 0.2.0 is safe for existing tables and restores the previous generated Spark registration code.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/339

## 0.2.0 — 2026-12-16 - MINOR

### Changes
- Snapshot batch reads of `spreadsheets` and `documents` follow the page offset (framework 0.2.0 `batch_read_follows_offsets`), so every page is read. Only the first page was read before, and the snapshot apply deleted the rows on the other pages.
- Picks up the framework's data-loss fixes (see the framework change log).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.2.0`. Tables with more than one page gain the rows that were missing; no configuration change.

### Upgrade instructions
- No action required. To repair rows ingested with corrupted values, run a full refresh of the affected tables.

### Rollback
- Safe. Downgrading brings back the framework issues listed above.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/387

## 0.1.0 — 2026-11-03 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Google Sheets and Docs.
- **Connection:** Google OAuth (client ID and secret with a refresh token).
- **Tables (3):** `documents`, `sheet_values` and `spreadsheets`.
- **Ingestion types:** `snapshot` (3).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295
