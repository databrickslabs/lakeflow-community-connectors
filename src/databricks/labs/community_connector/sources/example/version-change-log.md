# `example` connector version history

Newest releases first. Versions match `version` in `sources/example/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.2 — 2026-12-16 - PATCH

### Changes
- The merged source file (`_generated_example_python_source.py`) is self-contained again: it inlines the simulated source library instead of importing it from `databricks.labs.community_connector`. On a cluster without that package installed, Spark failed to create the data source on its Python workers with `ModuleNotFoundError: No module named 'databricks.labs'`.

### Compatibility
- No configuration change.

### Upgrade instructions
- No action required.

### Rollback
- Safe. Downgrading brings back the worker import error when the framework package is not installed.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/388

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
- **Source:** Example.
- **Connection:** username and password.
- **Tables:** served by the example source's `/tables` endpoint (reference connector for contributors).
- **Ingestion types used:** `append`, `cdc`, `cdc_with_deletes`, `snapshot`.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295
