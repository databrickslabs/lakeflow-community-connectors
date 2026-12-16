# `lakeflow-community-connectors` framework version history

Newest releases first. Versions match `version` in the root `pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.1 — 2026-12-16 - PATCH

### Changes
- `LakeflowStreamReader.readBetweenOffsets` now chains reads from the batch's start offset until a read returns the batch's end offset, or until the source makes no progress. Before, it returned a single read from the start offset, so replaying an uncommitted micro-batch after a restart could skip the records between that read's end and the batch's end, or include records past it. A call cap raises an error instead of returning a partial batch.

### Compatibility
- No interface changes; connectors need no code changes. Offset formats are unchanged.
- Requires Python `>=3.10`.

### Upgrade instructions
- No action required.

### Rollback
- Downgrading to 0.1.0 is safe for data already ingested, but brings back the replay gap.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/383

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
