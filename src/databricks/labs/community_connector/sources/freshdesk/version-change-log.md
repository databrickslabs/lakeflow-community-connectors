# `freshdesk` connector version history

Newest releases first. Versions match `version` in `sources/freshdesk/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-10 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Freshdesk (REST API v2).
- **Connection:** helpdesk domain and API key.
- **Tables (8):** `tickets`, `conversations`, `time_entries`, `satisfaction_ratings`, `contacts`, `companies`, `agents` and `groups`.
- **Ingestion types:** `cdc` (4), `snapshot` (4).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: TBD
