# `mixpanel` connector version history

Newest releases first. Versions match `version` in `sources/mixpanel/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 1.0.2 — 2026-12-17 - PATCH

### Changes
- The generated Spark source can be registered without serializing the driver's Spark session.
- The generated reader supports the optional AvailableNow hook. This connector keeps its existing trigger behavior.

### Compatibility
- All tables retain their existing schemas and offsets. Requires `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- No action required.

### Rollback
- Downgrading to 1.0.1 is safe for existing tables and restores the previous generated Spark registration code.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/339

## 1.0.1 — 2026-12-16 - PATCH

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

## 1.0.0 — 2026-12-14 - MAJOR

### Changes
- Expose `time` on `events` and `$last_seen` on `engage` as top-level cursor columns for managed ingestion. The nested values remain available.

### Compatibility
- The cursor metadata now names `time` and `$last_seen`. Consumers of that metadata must use the top-level names.

### Upgrade instructions
- Update explicit cursor references from `properties.time` and `$properties.$last_seen` to the new top-level columns.

### Rollback
- A downgrade to 0.1.0 removes the top-level columns. Pipelines that require top-level cursors must stay on 1.0.0 or later.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/322

## 0.1.0 — 2026-11-03 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Mixpanel.
- **Connection:** service account, or project API secret.
- **Tables (4):** `cohort_members`, `cohorts`, `engage` and `events`.
- **Ingestion types:** `cdc` (2), `snapshot` (2).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295
