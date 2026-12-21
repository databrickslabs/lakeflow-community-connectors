# `google_analytics_aggregated` connector version history

Newest releases first. Versions match `version` in `sources/google_analytics_aggregated/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.2 — 2026-12-17 - PATCH

### Changes
- The generated Spark source can be registered without serializing the driver's Spark session.
- The generated reader supports the optional AvailableNow hook. This connector keeps its existing trigger behavior.

### Compatibility
- All tables retain their existing schemas and offsets. Requires `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- No action required.

### Rollback
- Downgrading to 0.1.1 is safe for existing tables and restores the previous generated Spark registration code.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/339

## 0.1.1 — 2026-12-16 - PATCH

### Changes
- Picks up the framework's data-loss fixes (framework 0.2.0): micro-batch replay no longer leaves a gap, the delete stream always reads deletes, and binary and large integer values are no longer corrupted.

### Compatibility
- No configuration change.

### Upgrade instructions
- No action required. To repair rows ingested with corrupted values, run a full refresh of the affected tables.

### Rollback
- Safe. Downgrading brings back the framework issues listed above.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/387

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
