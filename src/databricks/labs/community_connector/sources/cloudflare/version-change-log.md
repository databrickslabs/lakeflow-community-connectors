# `cloudflare` connector version history

Newest releases first. Versions match `version` in `sources/cloudflare/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-12 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Cloudflare.
- **Connection:** API token.
- **Tables (4):** `accounts`, `zones`, `dns_records` and `audit_logs`.
- **Ingestion types:** `append` (1), `snapshot` (3).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.
