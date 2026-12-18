# `google_cm360` connector version history

Newest releases first. Versions match `version` in `sources/google_cm360/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-14 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Google Campaign Manager 360 Reporting API v5.
- **Connection:** OAuth access token with the reporting scope, plus a CM360 user `profile_id`.
- **Tables (5):** `ad_report_daily`, `reach_report_daily`, `ad_report_placement_daily`, `reach_report_period` and `reach_report_period_incremental`.
- **Ingestion types:** `cdc` (4: the three daily tables and `reach_report_period_incremental`, which is read as a partitioned stream), `snapshot` (1: `reach_report_period`).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/297
