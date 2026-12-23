# `collibra` connector version history

Newest releases first. Versions match `version` in `sources/collibra/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.2.0 — 2026-12-17 - MINOR

### Changes
- The `assets` resumable read (ID-sorted path) now uses the shared framework helper `libs/resumable.py`. Resume semantics are unchanged: a capped or interrupted pass resumes from the saved page token, and the `lastModifiedOn` watermark only advances after a complete pass. The new default caps a batch at 50 pages scanned.
- Offsets keep the existing `cursor` / `page_token` / `pass_ts` keys, so pipelines resume from their current checkpoints.
- New `assets` options: `max_pages_per_batch` (default `50`; `0` turns it off) stops a batch after that many pages scanned and saves the resume point, so a pass over a large instance survives a short-lived token even when few records changed. `lookback_seconds` (off by default) re-reads that many seconds below the watermark on each pass, for clock skew or indexing lag.
- `max_records_per_batch`, `max_pages_per_batch` and `lookback_seconds` ignore a negative or non-numeric value with a warning and use the default. `0` still turns a limit off.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.3.0,<1.0` (for `libs/resumable.py`).
- Which rows a pipeline gets is unchanged: lookback is off by default, and the page cap only splits a pass across more batches.
- A negative `max_records_per_batch` used to mean no cap; it now keeps the default of `5000` and logs a warning. Use `0` for no cap.

### Upgrade instructions
- No action required. Install with framework `0.3.0` or later. To use the new options in a managed pipeline, add `max_pages_per_batch` and `lookback_seconds` to the connection's `externalOptionsAllowList`.

### Rollback
- Roll back to `0.1.3` together with framework `0.2.0`. Saved offsets stay compatible both ways.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/278

## 0.1.3 — 2026-12-16 - PATCH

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
- **Source:** Collibra.
- **Connection:** API token, or a service principal (OAuth M2M).
- **Tables (4):** `assets`, `attributes`, `domains` and `responsibilities`.
- **Ingestion types:** `cdc` (3), `snapshot` (1).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295
