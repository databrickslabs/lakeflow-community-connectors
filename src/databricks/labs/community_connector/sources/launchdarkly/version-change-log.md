# `launchdarkly` connector version history

Newest releases first. Versions match `version` in `sources/launchdarkly/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-12 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** LaunchDarkly REST API v2.
- **Connection:** `access_token` (and optional `base_url`).
- **Tables:** `projects`, `environments`, `flags`, `members` (snapshot) and `audit_log` (append).
- **Table options:** `audit_log` accepts `window_seconds` and `start_timestamp`.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.
