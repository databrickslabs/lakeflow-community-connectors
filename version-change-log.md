# `lakeflow-community-connectors` framework version history

Newest releases first. Versions match `version` in the root `pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.1 — 2026-12-16 - PATCH

### Changes
- Batch reads (used for `snapshot` tables) now follow `read_table` offsets until the table is fully read. They called `read_table` once and dropped the returned offset, so a connector that splits a snapshot table across calls returned only its first call's rows.
- A batch read stops when `read_table` returns `None`, `{}` or its start offset. It raises an error instead of returning a partial read if a connector never stops returning new offsets.
- A failing `get_partitions` now logs a warning before the batch read falls back to `read_table`.

### Compatibility
- Fixes `snapshot` tables of connectors whose `read_table` paginates with offsets: a snapshot apply deleted every row after the first call's rows from the destination.
- Snapshot tables whose `read_table` returns everything in one call keep their behavior.
- No interface change for connectors.

### Upgrade instructions
- No action required.

### Rollback
- Downgrading to 0.1.0 brings back the single-call batch read.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/385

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
