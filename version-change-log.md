# `lakeflow-community-connectors` framework version history

Newest releases first. Versions match `version` in the root `pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.2.0 — 2026-12-09 - MINOR

### Changes
- Streaming sources can require AvailableNow per table during planning. A worker can replay an already planned batch without receiving the planning callback.

### Compatibility
- Existing connectors keep their streaming behavior by default. Batch reads use their existing interfaces.

### Upgrade instructions
- No action required.

### Rollback
- Downgrading to 0.1.0 is safe for connectors that use the default. Keep 0.2.0 or later for any connector that requires AvailableNow enforcement.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/339

## 0.1.0 — 2026-11-03 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.

### Compatibility
- Requires Python `>=3.10`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295
