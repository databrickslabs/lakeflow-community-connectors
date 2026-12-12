# `clickup` connector version history

Newest releases first. Versions match `version` in `sources/clickup/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-12 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** ClickUp (API v2).
- **Connection:** personal API token.
- **Tables:** `teams`, `spaces`, `folders`, `lists` (snapshot); `tasks`, `time_entries` (cdc).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: TBD
