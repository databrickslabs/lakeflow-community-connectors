# `lakeflow-community-connectors` framework version history

Newest releases first. Versions match `version` in the root `pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.2.0 — 2026-12-10 - MINOR

### Changes
- `find_data_source()` and `register()` resolve connectors declared as `lakeflow.connectors` entry points before the in-tree `sources/<name>` package, so connectors can be shipped as separate wheels.

### Compatibility
- Connectors under `sources/` keep working unchanged; the in-tree lookup remains the fallback.
- Requires Python `>=3.10`.

### Upgrade instructions
- No action required.

### Rollback
- Downgrading to 0.1.0 is safe; entry-point connectors are no longer discovered.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/337
- Issue: https://github.com/databrickslabs/lakeflow-community-connectors/issues/336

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
