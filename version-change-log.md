# `lakeflow-community-connectors` framework version history

Newest releases first. Versions match `version` in the root `pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.3.0 — 2026-12-17 - MINOR

### Changes
- `find_data_source()` and `register()` resolve connectors declared as `lakeflow.connectors` entry points before the in-tree `sources/<name>` package, so connectors can be shipped as separate wheels.
- Resolving an entry point registers the connector's package and the framework's `sparkpds`, `interface` and `libs` subpackages for pickling by value for the whole process (this changes process-wide `cloudpickle` state); in-tree `sources.*` classes are not affected. An info message names the distribution and version that served the source, and a warning is logged when an entry point overrides an in-tree source.

### Compatibility
- Connectors under `sources/` keep working unchanged; the in-tree lookup remains the fallback.
- Requires Python `>=3.10`.

### Upgrade instructions
- No action required for connectors under `sources/`. Connectors shipped as separate wheels that declare a `lakeflow.connectors` entry point need framework 0.3.0 or later.

### Rollback
- Downgrading to 0.2.0 is safe for connectors under `sources/`. Pipelines that run an entry-point connector fail with "Source not found" until the framework is back on 0.3.0 or later.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/337
- Issue: https://github.com/databrickslabs/lakeflow-community-connectors/issues/336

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
