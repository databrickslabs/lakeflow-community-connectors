# `klaviyo` connector version history

Newest releases first. Versions match `version` in `sources/klaviyo/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-09 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Klaviyo (JSON:API, revision `2026-07-15`).
- **Connection:** private API key (`pk_…`), plus an optional `api_revision`.
- **Tables (8):** `campaigns`, `events`, `flows`, `lists`, `metrics`, `profiles`, `segments` and `templates`.
- **Ingestion types:** `cdc` (7), `snapshot` (1).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.2.0,<1.0` (uses `batch_read_follows_offsets` and `read_whole_table`, added in 0.2.0).

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/175
