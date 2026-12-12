# `recurly` connector version history

Newest releases first. Versions match `version` in `sources/recurly/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-12 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Recurly (REST API v3, version `v2021-02-25`).
- **Connection:** private API key (`api_key`) and optional `region` (`us` or `eu`).
- **Tables:** `accounts`, `subscriptions`, `invoices`, `transactions`, `plans`, `coupons`.
- **Ingestion types used:** `cdc` (cursor `updated_at`).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- None.
