# `digitalocean` connector version history

Newest releases first. Versions match `version` in `sources/digitalocean/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-12 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** DigitalOcean API v2.
- **Connection:** personal access token (`api_token`).
- **Tables:** `droplets`, `volumes`, `domains`, `projects`, `invoices` (all `snapshot`; the `invoice_preview` row is excluded).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: TBD
