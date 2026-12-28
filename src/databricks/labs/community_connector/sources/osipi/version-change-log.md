# `osipi` connector version history

Newest releases first. Versions match `version` in `sources/osipi/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.3 — 2026-12-17 - PATCH

### Changes
- `pi_timeseries` no longer fails with `SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE` when a tag has a recorded value exactly on the run's end time. The reader now skips an empty or inverted time window without sending any request to PI, as the interpolated reader already does.

### Compatibility
- Affects `pi_timeseries` only. The rows it writes are unchanged; runs that failed and were retried now complete the first time.
- With an `endTime` option earlier than the saved offset, the window is inverted. 0.1.2 sent that range to PI and could move the offset back; 0.1.3 returns no rows and keeps the offset. This is intended, not a regression.
- Other tables retain their existing behavior.
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- No action required.

### Rollback
- Downgrading to 0.1.2 is safe and brings back the failed runs on `pi_timeseries`.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/376
- Same guard in the interpolated reader: https://github.com/databrickslabs/lakeflow-community-connectors/pull/293

## 0.1.2 — 2026-12-16 - PATCH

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

## 0.1.1 — 2026-11-13 - PATCH

### Changes
- Requests send `X-Requested-With: XMLHttpRequest`, so `POST /piwebapi/batch` works on PI Web API servers with CSRF defense enabled.
- `pi_current_value`, `pi_value_at_time`, `pi_interpolated` and `pi_streamset_interpolated` fall back to per-tag requests if a batch call is still refused.
- `pi_interpolated` and `pi_streamset_interpolated` no longer fail with `SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE` once caught up: the reader skips an empty or inverted time window.
- Asset framework and event-frame reads skip, with a warning, an asset server the credential can't see (401/403), instead of failing the whole read.
- Event-frame reads treat a 404 from an asset database as the end of its pages. Other errors, including 5xx, still fail the read so the window is retried.

### Compatibility
- No configuration change. Other tables retain their existing behavior.
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- No action required.

### Rollback
- Safe. Downgrading to 0.1.0 brings back the failures listed above.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/293

## 0.1.0 — 2026-11-03 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** OSI PI.
- **Connection:** bearer token, OIDC client credentials, or HTTP basic auth.
- **Tables (39):** `pi_af_hierarchy`, `pi_af_table_rows`, `pi_af_tables`, `pi_analyses`, `pi_analysis_templates`, `pi_assetdatabases`, `pi_assetservers`, `pi_attribute_templates`, `pi_calculated`, `pi_categories`, `pi_current_value`, `pi_dataservers`, `pi_element_attributes`, `pi_element_template_attributes`, `pi_element_templates`, `pi_end`, `pi_event_frames`, `pi_eventframe_acknowledgements`, `pi_eventframe_annotations`, `pi_eventframe_attributes`, `pi_eventframe_referenced_elements`, `pi_eventframe_template_attributes`, `pi_eventframe_templates`, `pi_interpolated`, `pi_links`, `pi_plot`, `pi_point_attributes`, `pi_point_type_catalog`, `pi_points`, `pi_recorded_at_time`, `pi_streamset_end`, `pi_streamset_interpolated`, `pi_streamset_plot`, `pi_streamset_recorded`, `pi_streamset_summary`, `pi_summary`, `pi_timeseries`, `pi_units_of_measure` and `pi_value_at_time`.
- **Ingestion types:** `append` (10), `snapshot` (29).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295
