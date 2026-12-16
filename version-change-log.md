# `lakeflow-community-connectors` framework version history

Newest releases first. Versions match `version` in the root `pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.2.0 — 2026-12-16 - MINOR

### Changes
- Batch reads (used for `snapshot` tables) follow `read_table` offsets instead of calling it once. A connector that pages a snapshot across calls used to return only its first page, and the snapshot apply then deleted every row it did not return. Reading stops when the returned offset is `None`, `{}` or equal to the offset passed in; a page that returns records without advancing its offset, or more than 100,000 calls, raises instead of truncating. A failing `get_partitions` now logs a warning before falling back to `read_table`.
- New `LakeflowConnect.batch_read_single_call` attribute (default `False`) for connectors whose first `read_table` call already returns the whole table.
- The `cdc_with_deletes` delete stream is always read through `read_table_deletes`. On `SupportsPartitionedStream` connectors it used to go through `read_partition`, which returns upserts, so every upserted row would have been applied as a delete. A partitioned reader or a batch read built for the delete flow now raises.
- Replaying an uncommitted micro-batch after a restart (`readBetweenOffsets`) chains reads from `start` until one returns `end`, instead of returning a single `read(start)` that could stop short of `end` and leave a gap. If the source can no longer land on `end`, it reads until a call makes no progress (no rows lost; rows past `end` may be ingested twice) and logs a warning; more than 10,000 reads raise.
- `parse_value` decodes `BinaryType` strings strictly: standard base64, then base64url, then hex, then UTF-8. Lenient decoding dropped characters outside the alphabet, so base64url values such as `-_-_AQID` came back as the wrong bytes. A string valid in more than one encoding still decodes as standard base64.
- `parse_value` converts `IntegerType`/`LongType` values without going through `float`: large integral strings such as `"9007199254740993.0"` keep every digit, and values with a fractional part (`"3.7"`, `3.9`) raise instead of being truncated.

### Compatibility
- Connectors need no change. MINOR because of the new `batch_read_single_call` attribute.
- Values the previous conversion corrupted now convert correctly or fail the read with a conversion error; all other values are unchanged.
- Requires Python `>=3.10`.

### Upgrade instructions
- No action required. Snapshot tables truncated by the single-call batch read are complete again on their next update. To repair rows ingested with corrupted binary or integer values, run a full refresh of the affected tables.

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
