# `google_ad_manager` connector version history

Newest releases first. Versions match `version` in `sources/google_ad_manager/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-17 - INITIAL

### Changes
- First version of the connector.
- **Source:** Google Ad Manager REST API v1.
- **Connection:** `network_code`, `client_id`, `client_secret` and `refresh_token` (OAuth refresh-token flow).
- **Tables:** `networks`, `orders`, `line_items`, `ad_units`, `placements`, `companies`, `delivery_report_daily`.
- **Ingestion types used:** `snapshot`, `cdc`.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: not yet opened
