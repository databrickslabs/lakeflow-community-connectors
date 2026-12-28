# `microsoft_teams` connector version history

Newest releases first. Versions match `version` in `sources/microsoft_teams/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.2 — 2026-12-21 - PATCH

### Changes
- Legacy CDC reads of `messages` and `message_replies` (`use_delta_api` `false`) no longer fail the stream with `SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE`. When a re-read inside the `lookback_seconds` window returns only records at the checkpoint cursor, the connector now returns an empty batch and keeps the offset, instead of returning records with an unchanged offset.
- The connector logs a warning when it empties a batch this way. Run these tables as triggered runs, for example hourly, and not as a continuous stream: in a long-running query, records newer than the connector's start time wait until the query restarts. The README's scheduling guidance now says this.
- A 429 `Retry-After` wait is capped at 300 seconds (`MAX_RETRY_AFTER_SECONDS`), so one throttled call cannot hold a read for hours.
- The README documents that `max_records_per_batch` is read only with `use_delta_api` `true`, and lists it in the `externalOptionsAllowList` example.
- A 403 or 404 that skips a channel or thread is now logged with its team, channel and message ids. What is skipped is unchanged (tracked in #418).
- Known limits: a `messages` read that starts with an empty offset can still return records without advancing it (tracked in #307). A new record with exactly the checkpoint's `lastModifiedDateTime` is held back until a later record moves the cursor.

### Compatibility
- No configuration change. The offset format is unchanged.

### Upgrade instructions
- No action required. A continuous pipeline does not need to change its connection or table configuration.
- Recommended, not required: run `messages` and `message_replies` as triggered runs (for example hourly). In a continuous query, records newer than the connector's start time are read only after the query restarts.

### Rollback
- Safe. Downgrading brings back the failure above on affected re-reads.

### References
- Issue: https://github.com/databrickslabs/lakeflow-community-connectors/issues/407
- Related: #307

## 0.1.1 — 2026-12-16 - PATCH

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
- **Source:** Microsoft Teams.
- **Connection:** Microsoft Entra app (tenant ID, client ID and client secret).
- **Tables (5):** `channels`, `members`, `message_replies`, `messages` and `teams`.
- **Ingestion types:** `cdc` (2), `snapshot` (3).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295
