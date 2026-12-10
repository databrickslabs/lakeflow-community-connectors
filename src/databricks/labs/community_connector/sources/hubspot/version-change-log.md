# `hubspot` connector version history

Newest releases first. Versions match `version` in `sources/hubspot/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.1 — 2026-12-09 - PATCH

### Changes
- The generated Spark source can be registered without serializing the driver's Spark session.
- The generated reader supports the optional AvailableNow hook. This connector keeps its existing trigger behavior.

### Compatibility
- All tables retain their existing schemas and offsets. Requires `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- No action required.

### Rollback
- Downgrading to 0.1.0 restores the previous generated Spark registration code.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/339

## 0.1.0 — 2026-11-03 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** HubSpot.
- **Connection:** private app access token.
- **Tables:** the standard CRM objects (`contacts`, `companies`, `deals`, `tickets`, `calls`, `emails`, `meetings`, `tasks` and `notes`), plus custom objects discovered from the portal.
- **Ingestion types used:** `cdc`, `cdc_with_deletes`.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295
