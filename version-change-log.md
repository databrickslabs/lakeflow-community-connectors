# `lakeflow-community-connectors` framework version history

Newest releases first. Versions match `version` in the root `pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.2.0 — 2026-12-09 - MINOR

### Changes
- Streaming sources can opt in to an AvailableNow check before source I/O.

### Compatibility
- Existing connectors keep their streaming behavior by default. Batch reads use their existing interfaces.

### Upgrade instructions
- No action required.

### Rollback
- Sources that require the new hook must keep framework 0.2.0 or later.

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
