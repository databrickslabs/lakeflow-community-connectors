# `lakeflow-community-connectors` framework version history

Newest releases first. Versions match `version` in the root `pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.3.0 — 2026-12-17 - MINOR

### Changes
- New shared helper `libs/resumable.py` (`resumable_cdc_read`): a resumable incremental read for keyset- or continuation-paginated endpoints. Progress within a pass is kept by page token, so a run killed mid-scan (e.g. an expired OAuth token) resumes from the last completed batch, and the modified-since watermark only advances after a complete pass. Batches can be capped by records emitted (`max_records`) and by pages scanned (`max_pages`), and `lookback` re-reads a window below the watermark to tolerate clock skew and visibility lag (numeric cursors only; other types raise `ValueError`). Its offset keys are a stable checkpoint format, exported as `RESUMABLE_WATERMARK`, `RESUMABLE_RESUME_TOKEN` and `RESUMABLE_SNAPSHOT_TS`; `offset_keys` maps them to names a connector already saves.
- The merge script inlines optional shared libs into a connector's merged source only when the connector imports them.

### Compatibility
- Requires Python `>=3.10`.
- Additive: no existing framework symbol changes. Connectors need no change; only connectors that use `libs/resumable.py` must require `lakeflow-community-connectors>=0.3.0`.

### Upgrade instructions
- None.

### Rollback
- Roll back to `0.2.0` together with any connector version that requires `>=0.3.0`.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/278

## 0.2.0 — 2026-12-16 - MINOR

### Changes
- New `LakeflowConnect.batch_read_follows_offsets(table_name, table_options)` hook (default `False`). A batch read (used for `snapshot` tables) calls `read_table` once, as before; for a table whose hook returns True it follows the returned offsets, keeping every call's records, until the offset is `None`, `{}` or unchanged, so a snapshot that pages across calls is read in full instead of only its first page (the snapshot apply deleted the rest). More than 100,000 calls raise instead of returning a partial table. The ingestion-agent read path uses the same helper. A failing `get_partitions` now logs a warning before falling back to `read_table`.
- The `cdc_with_deletes` delete stream is always read through `read_table_deletes`. On `SupportsPartitionedStream` connectors it used to go through `read_partition`, which returns upserts, so every upserted row would have been applied as a delete. A batch read with `isDeleteFlow=true` now raises.
- Replaying an uncommitted micro-batch after a restart (`readBetweenOffsets`) chains reads from `start` until one returns `end`, instead of returning a single `read(start)` that could stop short of `end` and leave a gap. If the source can no longer land on `end`, it reads until a call makes no progress or 100 reads have been made, and logs a warning; rows past `end` may then be ingested twice. A read that returns records without advancing its offset raises, as on the live path.
- `parse_value` decodes `BinaryType` strings strictly: standard base64 (ignoring only line breaks), then hex, then UTF-8. Lenient decoding dropped characters outside the alphabet, so text and base64url values came back as the wrong bytes. Text such as `user_123` or `test data` now converts as UTF-8, and a base64url value is kept as its text; a connector that knows a field is base64url decodes it itself.
- `parse_value` converts `IntegerType`/`LongType` strings without going through `float`, so large values such as `"9007199254740993.0"` keep every digit. Fractional values still truncate toward zero.

### Compatibility
- Connectors need no change: batch reads of tables that don't opt in behave as before. MINOR because of the new `batch_read_follows_offsets` hook.
- Only values the previous conversion corrupted change: binary strings that are not standard base64 are kept as their UTF-8 text instead of partly decoded bytes, and large integral integers keep every digit.
- Requires Python `>=3.10`.

### Upgrade instructions
- No action required. To repair rows ingested with corrupted binary or integer values, run a full refresh of the affected tables.

### Rollback
- Safe. Downgrading brings back the truncated snapshot reads, the replay gap and the value corruption.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/387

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
