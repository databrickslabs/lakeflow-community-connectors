# `lakeflow-community-connectors` framework version history

Newest releases first. Versions match `version` in the root `pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.1 — 2026-12-16 - PATCH

### Changes
- The delete stream of a `cdc_with_deletes` table now always uses the simple stream reader, which reads deleted records through `read_table_deletes()`. Before, a connector implementing `SupportsPartitionedStream` read its delete stream through `read_partition()`, which returns upserted records, so every upserted record was applied as a delete.
- `LakeflowPartitionedStreamReader` now refuses a delete-flow read, and a batch read with `isDeleteFlow=true` fails instead of returning upserted records.

### Compatibility
- Connectors that implement `SupportsPartitionedStream` and declare a `cdc_with_deletes` table now apply only real deletes. No connector in this repository does today.
- Other connectors and tables keep their behavior.
- Requires Python `>=3.10`.

### Upgrade instructions
- No action required.

### Rollback
- Downgrading is safe for every connector in this repository. For a partitioned connector with a `cdc_with_deletes` table, it brings back the wrong deletes.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/384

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
