# `collibra` connector version history

Newest releases first. Versions match `version` in `sources/collibra/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.2.0 — 2026-12-09 - MINOR

### Changes
- The `assets` resumable read (ID-sorted path) now uses the shared framework helper `libs/resumable.py`. Behavior is unchanged: a capped or interrupted pass resumes from the saved page token, and the `lastModifiedOn` watermark only advances after a complete pass.
- Offsets keep the existing `cursor` / `page_token` / `pass_ts` keys, so pipelines resume from their current checkpoints.
- New `assets` options: `max_pages_per_batch` (default `50`) stops a batch after that many pages scanned and saves the resume point, so a pass over a large instance survives a short-lived token even when few records changed; `lookback_seconds` (default `600`) re-reads that window below the watermark on each pass to tolerate clock skew. Set either to `0` to turn it off.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.2.0,<1.0` (for `libs/resumable.py`).

### Upgrade instructions
- No action required. Install with framework `0.2.0` or later. To use the new options in a managed pipeline, add `max_pages_per_batch` and `lookback_seconds` to the connection's `externalOptionsAllowList`.

### Rollback
- Roll back to `0.1.2` together with framework `0.1.0`. Saved offsets stay compatible both ways.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/278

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
