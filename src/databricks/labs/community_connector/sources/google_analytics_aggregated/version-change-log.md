# `google_analytics_aggregated` connector version history

Newest releases first. Versions match `version` in `sources/google_analytics_aggregated/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.1 — 2026-12-16 - PATCH

### Changes
- Picks up the framework fix to value conversion (framework 0.1.1). Binary columns decode base64 strictly (standard, then base64url), so base64url values are no longer corrupted. Integer columns reject values with a fractional part instead of silently truncating them, and large integral values written with a decimal point keep every digit.

### Compatibility
- Only values the previous conversion corrupted are affected: they now ingest correctly, or fail the read with a conversion error instead of being stored wrong. All other values are unchanged.
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- No action required. To repair rows ingested with corrupted values, run a full refresh of the affected tables.

### Rollback
- Safe. Downgrading brings back the silent truncation and the base64url corruption.

### References
- PR: TBD

## 0.1.0 — 2026-11-03 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Google Analytics Aggregated Data.
- **Connection:** Google service account credentials (JSON).
- **Tables:** 15 prebuilt reports (`traffic_by_country`, `user_acquisition`, `events_summary`, `page_performance`, `device_breakdown`, `landing_page_performance`, `ecommerce_purchases`, `purchase_journey`, `checkout_journey`, `promotions_performance`, `user_retention`, `demographic_details`, `audience_performance`, `tech_details` and `advertising_channels`), plus custom reports defined with table options.
- **Ingestion types used:** `cdc`.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295
