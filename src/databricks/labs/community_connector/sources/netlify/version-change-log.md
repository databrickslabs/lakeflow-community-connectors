# `netlify` connector version history

Newest releases first. Versions match `version` in `sources/netlify/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-12 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Netlify.
- **Connection:** `api_token` (Personal Access Token).
- **Tables:** `accounts`, `sites`, `deploys`, `forms`, `submissions`.
- **Ingestion types used:** `snapshot`, `cdc`, `append`.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: TBD
