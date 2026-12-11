# `amplitude` connector version history

Newest releases first. Versions match `version` in `sources/amplitude/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.2 — 2026-12-09 - PATCH

### Changes
- The generated Spark source can be registered without serializing the driver's Spark session.
- The generated reader supports the optional AvailableNow hook. This connector keeps its existing trigger behavior.

### Compatibility
- All tables retain their existing schemas and offsets. Requires `lakeflow-community-connectors>=0.1.0,<1.0`.

### Upgrade instructions
- No action required.

### Rollback
- Downgrading to 0.1.1 restores the previous generated Spark registration code.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/339

## 0.1.0 — 2026-11-03 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Amplitude.
- **Connection:** project API key and secret key.
- **Tables (10):** `active_users_counts`, `annotations`, `average_session_length`, `cohorts`, `events`, `events_list`, `session_length_distribution`, `sessions_per_user`, `taxonomy_events` and `taxonomy_user_properties`.
- **Ingestion types:** `append` (1), `cdc` (3), `snapshot` (6).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0,<1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295
