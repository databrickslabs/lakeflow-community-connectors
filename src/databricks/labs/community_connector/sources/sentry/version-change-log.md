# `sentry` connector version history

Newest releases first. Versions match `version` in `sources/sentry/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-12 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Sentry (Web API `/api/0/`).
- **Connection:** `auth_token`, `organization`, optional `hostname` and `projects`.
- **Tables:** `projects`, `teams`, `organization_members` (snapshot), `issues` (cdc, cursor `lastSeen`), `releases` (append, cursor `dateCreated`).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: pending
