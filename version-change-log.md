# `lakeflow-community-connectors` framework version history

Newest releases first. Versions match `version` in the root `pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.2.0 — 2026-12-16 - MINOR

### Changes
- New `LakeflowConnect.batch_read_follows_offsets(table_name, table_options)` hook (default `False`). A batch read (used for `snapshot` tables) calls `read_table` once, as before; for a table whose hook returns True it follows the returned offsets, keeping every call's records, until the offset is `None`, `{}` or unchanged, so a snapshot that pages across calls is read in full instead of only its first page (the snapshot apply deleted the rest). More than 100,000 calls raise instead of returning a partial table. The ingestion-agent read path uses the same helper. A failing `get_partitions` now logs a warning before falling back to `read_table`.
- The `cdc_with_deletes` delete stream is always read through `read_table_deletes`. On `SupportsPartitionedStream` connectors it used to go through `read_partition`, which returns upserts, so every upserted row would have been applied as a delete. A batch read with `isDeleteFlow=true` now raises.
- Replaying an uncommitted micro-batch after a restart (`readBetweenOffsets`) chains reads from `start` until one returns `end`, instead of returning a single `read(start)` that could stop short of `end` and leave a gap. If the source can no longer land on `end`, it reads until a call makes no progress (no rows lost; rows past `end` may be ingested twice) and logs a warning. A read that returns records without advancing its offset raises, as on the live path; more than 10,000 reads raise.
- `parse_value` decodes `BinaryType` strings strictly: standard base64, then padded base64url, then hex, then UTF-8. Lenient decoding dropped characters outside the alphabet, so base64url values such as `-_-_AQID` came back as the wrong bytes. Text such as `hello-world` still converts as UTF-8.
- `parse_value` converts `IntegerType`/`LongType` strings without going through `float`, so large values such as `"9007199254740993.0"` keep every digit. Fractional values still truncate toward zero.

### Compatibility
- Connectors need no change: batch reads of tables that don't opt in behave as before. MINOR because of the new `batch_read_follows_offsets` hook.
- Only values the previous conversion corrupted change: base64url binary values and large integral integers now convert correctly.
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
