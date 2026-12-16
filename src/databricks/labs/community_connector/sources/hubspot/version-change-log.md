# `hubspot` connector version history

Newest releases first. Versions match `version` in `sources/hubspot/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.4.0 — 2026-12-11 - MINOR

### Changes
- New resource snapshot tables, each read as a complete snapshot:
  - `owners` (`id`): active and archived owners.
  - `pipelines` (`objectTypeId`, `id`): pipelines and their nested stages.
  - `forms` (`id`): active and archived forms.
  - `contact_lists` (`listId`): lists with their current and, when available, legacy IDs.
  - `contact_list_memberships` (`listId`, `recordId`): current members of every discovered contact list.
  - `form_submissions` (`formId`, `submissionId`): submissions for every discovered form.
- New table options:
  - `pipeline_object_types`: an explicit comma-separated set of object types for `pipelines` (default: the built-in pipeline types plus discovered custom objects).
  - `legacy_list_id_required`: `false` (default) leaves `legacyListId` null when legacy-ID enrichment is unavailable; `true` fails the snapshot instead.
  - `membership_processing_max_polls` (default 12) and `membership_processing_poll_seconds` (default 5): bound the wait for dynamic lists that are still processing.
- The README lists the HubSpot Private App scopes each table needs.

### Compatibility
- Existing tables keep their behavior. A custom object that already owns one of the six new table names keeps it; the built-in table is then exposed as `custom_<name>`, or hidden with a warning if a custom object owns that alias too.
- Resource snapshots ignore `max_records_per_batch`, so they never publish an incomplete set.
- While a non-403 custom-schema discovery failure is cached, resource snapshot reads fail closed like the CRM reads.
- Requires framework `lakeflow-community-connectors>=0.1.0,<1.0`.

### Upgrade instructions
- No action required.

### Rollback
- Downgrading to 0.3.0 is safe for existing tables. The six resource tables and their options are no longer available.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/327

## 0.3.0 — 2026-12-11 - MINOR

### Changes
- Incremental reads finish every record that shares the current `updatedAt` before they advance the checkpoint. When HubSpot's 10,000-result search window ends inside a timestamp group, the connector replays that group sorted by ID and stores `updatedAtId` next to `updatedAt` in a partial checkpoint.
- Searches and returned checkpoints are capped at the watermark captured when the connector starts.
- Checkpoints whose timestamp group is complete carry `updatedAtExclusive: true`, and the next read starts strictly after `updatedAt`. A checkpoint with neither `updatedAtExclusive` nor `updatedAtId` was written by 0.2.0, which could stop inside a timestamp group when `max_records_per_batch` was set; the initial reads after upgrading re-read that exact timestamp by object ID, then continue after it.
- Archive (delete) reads stream page by page, with duplicate identities and cursors tracked in temporary on-disk indexes instead of memory. They return every record archived after the checkpoint, including records archived after the connector starts; the delete checkpoint stays capped at the start watermark, so a later read may return those records again, and the primary-key merge absorbs the repeat.
- Every read retries HTTP 429, 5xx and request errors up to five times, honouring numeric or HTTP-date `Retry-After`.
- New table options, all opt-in with defaults that keep 0.2.0 behavior:
  - `calls_deletes`: `false` (default) or `true` (reconcile archived calls; `calls` uses `cdc_with_deletes`).
  - `meetings_sync_mode`: `incremental` (default) or `snapshot` (complete active-meetings snapshot).
  - `numeric_value_mode`: `bigint` (default) or `decimal` (`DECIMAL(38,18)`, exact values).

### Compatibility
- `calls` and `meetings` keep their 0.2.0 ingestion types unless the new options are set.
- A configured `max_records_per_batch` can be exceeded to finish a timestamp group.
- Numeric properties stay `BIGINT` by default, with the shared parser's truncation of fractional values. In `decimal` mode, values that cannot be represented exactly fail the read before checkpointing.
- Requires framework `lakeflow-community-connectors>=0.1.0,<1.0`.

### Upgrade instructions
- No action required for tables that keep the default options. During the initial incremental reads after upgrading, the checkpoint timestamp is replayed once; this may span multiple microbatches. Rows a 0.2.0 batch left unread in that timestamp group are ingested, and rows read again merge by primary key.
- Setting `meetings_sync_mode`, `calls_deletes` or `numeric_value_mode` on an existing table changes its ingestion type or column types; run a full refresh of that table when you change them.

### Rollback
- Downgrading to 0.2.0 is safe for tables that keep the default options. 0.2.0 ignores `updatedAtExclusive` and `updatedAtId` and reads from `updatedAt` inclusively, so records of that timestamp may be read again.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/326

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
- If custom-object discovery fails with anything but HTTP 403, reads fail closed instead of writing rows without the custom association columns; a custom table name the caller requests stays listed and its read raises the discovery error. A 403 lists standard tables only and emits a `RuntimeWarning`.
- Switching `association_sync_mode` on an existing table changes its ingestion type and needs a full refresh of that table.
- Requires framework `lakeflow-community-connectors>=0.1.0,<1.0`.

### Upgrade instructions
- No action required.
- Optional: association columns on rows written by 0.1.0 incremental reads stay empty until the parent changes. To fill them, run `association_sync_mode=full_refresh` once, with a full refresh of the table, then switch back the same way.

### Rollback
- Downgrading to 0.1.0 brings back empty association columns on incremental reads, and drops support for custom-object tables, their association columns and the new options. Rows already written keep their values.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/324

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
