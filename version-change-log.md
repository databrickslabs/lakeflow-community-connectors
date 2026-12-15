# `lakeflow-community-connectors` framework version history

Newest releases first. Versions match `version` in the root `pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.2.0 — 2026-12-09 - MINOR

### Changes
- New shared helper `libs/resumable.py` (`resumable_cdc_read`): a resumable incremental read for keyset- or continuation-paginated endpoints. Progress within a pass is kept by page token, so a run killed mid-scan (e.g. an expired OAuth token) resumes from the last page, and the modified-since watermark only advances after a complete pass. Batches can be capped by records emitted (`max_records`) and by pages scanned (`max_pages`), and `lookback` re-reads a window below the watermark to tolerate clock skew and visibility lag (numeric cursors only; other types raise `ValueError`). Its offset keys are a stable checkpoint format, exported as `RESUMABLE_WATERMARK`, `RESUMABLE_RESUME_TOKEN` and `RESUMABLE_SNAPSHOT_TS`; `offset_keys` maps them to names a connector already saves.
- The merge script inlines optional shared libs into a connector's merged source only when the connector imports them.

### Compatibility
- Requires Python `>=3.10`.
- Additive: no existing framework symbol changes. Connectors need no change; only connectors that use `libs/resumable.py` must require `lakeflow-community-connectors>=0.2.0`.

### Upgrade instructions
- None.

### Rollback
- Roll back to `0.1.0` together with any connector version that requires `>=0.2.0`.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/278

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
