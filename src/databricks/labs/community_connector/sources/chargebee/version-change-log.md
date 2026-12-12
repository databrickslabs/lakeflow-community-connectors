# `chargebee` connector version history

Newest releases first. Versions match `version` in `sources/chargebee/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-12 - INITIAL

### Changes
- First version.
- **Source:** Chargebee Billing API v2 (read-only).
- **Connection:** `site`, `site_api_key`, optional `start_date`.
- **Tables:** `customers`, `subscriptions`, `invoices`, `transactions`, `credit_notes`, `item_prices`.
- **Ingestion types used:** `cdc_with_deletes` (all but `item_prices`), `cdc` (`item_prices`).
- **Table options:** `window_seconds` (default 86400), `max_records_per_batch` (default 10000, stops starting new windows once reached), `lookback_seconds` (default 5).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: TBD
