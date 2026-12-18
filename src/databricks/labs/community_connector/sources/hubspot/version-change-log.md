# `hubspot` connector version history

Newest releases first. Versions match `version` in `sources/hubspot/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.2.0 — 2026-12-11 - MINOR

### Changes
- Reads custom objects as tables, one per discovered custom object schema, named by the schema `name` in lowercase and addressed by `objectTypeId`.
- Reads associations with HubSpot's association batch read and pages each parent's links on its own, so association columns are complete on full, snapshot and incremental reads.
- New table options, all opt-in with defaults that keep 0.1.0 behavior:
  - `associations`: all discovered targets (default), none, or a comma-separated subset.
  - `association_value_mode`: `ids` (default) or `typed` (`id`, `typeId`, `category`, `label` structs).
  - `association_sync_mode`: `incremental` (default) or `full_refresh` (reads the whole table as a snapshot).
  - `custom_object_deletes`: `false` (default) or `true` (custom-object tables use `cdc_with_deletes`).
- Retries HTTP 429, every 5xx, connection errors and timeouts on schema discovery, association, object list, search and property reads, honouring `Retry-After`.
- Requests use HubSpot's date-versioned `2026-09` routes; schema discovery falls back to `/crm/v3/schemas` on 404 or 410.

### Compatibility
- Standard tables gain one nullable association column per discovered custom object associated with them (for example `contacts.<custom_object>`). Existing columns keep their names and types.
- Custom-object tables stay `cdc` unless `custom_object_deletes=true`.
- If custom-object discovery fails with anything but HTTP 403, reads fail closed instead of writing rows without the custom association columns; a custom table name the caller requests stays listed and its read raises the discovery error. A 403 lists standard tables only and emits a `RuntimeWarning`; standard rows read during that interval can lack custom association values. After granting the scope, restart the connector and use the documented full-refresh repair if those rows need backfilling.
- Switching `association_sync_mode` on an existing table changes its ingestion type and needs a full refresh of that table.
- Requires framework `lakeflow-community-connectors>=0.1.0,<1.0`.

### Upgrade instructions
- No destination rebuild is required to upgrade to 0.2.0; the new association columns are nullable and existing pipelines keep their configured ingestion mode by default.
- Optional historical repair: association columns on rows written by 0.1.0 incremental reads stay empty until the parent changes. To fill them, run `association_sync_mode=full_refresh` with a full refresh of the destination table, then switch back to `incremental` and full-refresh the destination again.
- If schema discovery returned HTTP 403, grant `crm.schemas.custom.read`, restart the connector to clear its cached discovery result, and use the same optional full-refresh repair for rows read while access was missing.

### Rollback
- Downgrading to 0.1.0 brings back empty association columns on incremental reads, and drops support for custom-object tables, their association columns and the new options. Rows already written keep their values.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/324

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
- **Source:** HubSpot.
- **Connection:** private app access token.
- **Tables:** the standard CRM objects (`contacts`, `companies`, `deals`, `tickets`, `calls`, `emails`, `meetings`, `tasks` and `notes`), plus custom objects discovered from the portal.
- **Ingestion types used:** `cdc`, `cdc_with_deletes`.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295
