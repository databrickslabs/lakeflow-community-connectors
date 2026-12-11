# HubSpot API — Connector Reference

This document maps each connector table to its underlying HubSpot CRM v3 API
endpoint(s), pagination strategy, and rate-limit behavior. The implementation
lives in `hubspot.py`; tables and authentication are documented in `README.md`.

## Authentication

All endpoints use HubSpot Private App tokens, sent as a Bearer token:

```
Authorization: Bearer <access_token>
Content-Type: application/json
```

Private apps must be granted the appropriate CRM scopes for each object type
(`crm.objects.contacts.read`, `crm.objects.companies.read`, etc.).

## Base URL

```
https://api.hubapi.com
```

## Rate Limits

- 100 requests per 10 seconds per token (default).
- 250,000 requests per day per token (free / starter; varies by plan).
- 429 responses include a `Retry-After` header. Every connector request
  (discovery, properties, object list/search, associations) retries HTTP 429,
  5xx, and request errors up to five times, honouring numeric or HTTP-date
  `Retry-After` and otherwise backing off exponentially (capped at 30 s).
  Exhausted retries or other unexpected or unhandled statuses fail the read
  before the offset is checkpointed. Handled exceptions: association batch
  reads accept 207 (per-parent `NO_ASSOCIATIONS_FOUND` errors), a per-parent
  association GET 404 means the parent is gone, discovery tolerates 403, and
  (unless `legacy_list_id_required=true`) a failed optional legacy list-ID
  lookup leaves `legacyListId` null.

## Pagination

HubSpot CRM search paginates with an opaque `paging.next.after` cursor and
permits one sort rule per request. Incremental reads sort by the cursor property.
If the 10,000-result window ends within a timestamp group, the connector replays
that group sorted by object ID; a partial tie-group checkpoint carries both
`updatedAt` and `updatedAtId`. The configured `max_records_per_batch` may be
exceeded to finish a timestamp group, while an ID-sorted tie-group replay can
resume at the configured limit.

## Tables

| Table        | Endpoint (full refresh)                  | Endpoint (incremental search)                  | Primary Key | Cursor Field |
|--------------|------------------------------------------|------------------------------------------------|-------------|--------------|
| `contacts`   | `GET /crm/v3/objects/contacts`           | `POST /crm/v3/objects/contacts/search`         | `id`        | `updatedAt`  |
| `companies`  | `GET /crm/v3/objects/companies`          | `POST /crm/v3/objects/companies/search`        | `id`        | `updatedAt`  |
| `deals`      | `GET /crm/v3/objects/deals`              | `POST /crm/v3/objects/deals/search`            | `id`        | `updatedAt`  |
| `tickets`    | `GET /crm/v3/objects/tickets`            | `POST /crm/v3/objects/tickets/search`          | `id`        | `updatedAt`  |
| `calls`      | `GET /crm/v3/objects/calls`              | `POST /crm/v3/objects/calls/search`            | `id`        | `updatedAt`  |
| `emails`     | `GET /crm/v3/objects/emails`             | `POST /crm/v3/objects/emails/search`           | `id`        | `updatedAt`  |
| `meetings`   | `GET /crm/v3/objects/meetings`           | `POST /crm/v3/objects/meetings/search`         | `id`        | `updatedAt`  |
| `tasks`      | `GET /crm/v3/objects/tasks`              | `POST /crm/v3/objects/tasks/search`            | `id`        | `updatedAt`  |
| `notes`      | `GET /crm/v3/objects/notes`              | `POST /crm/v3/objects/notes/search`            | `id`        | `updatedAt`  |

Every CRM object schema includes `id`, `createdAt`, `updatedAt`, `archived`,
and a nested `properties` struct. Discovered association columns are also
included; they are ID arrays by default and arrays of typed association values
when `association_value_mode=typed` is selected.

Associations (`association_hydration`):

- `legacy` (default, identical to v0.1.0): full reads request built-in targets
  embedded in the list call, `GET /crm/v3/objects/{type}?associations=a,b`, and
  copy `associations.<target>.results[].id` in HubSpot's order, including
  repeated IDs (one entry per association type), exactly as v0.1.0. Custom-object
  targets are never put on `associations=` (HubSpot would key them as
  `p<portal>_<name>`). Custom-object
  targets and typed values are read per parent (below) on full reads only.
  Incremental search reads and delete reads write `[]`.
- `complete`: every target on every active-record read (full, snapshot and
  incremental search; delete rows keep `[]` as in v0.1.0) is read per parent with
  `POST /crm/v4/associations/{fromType}/{toType}/batch/read` (1000 inputs per
  call, per-parent `paging.next.after`). Parents the batch cannot resolve fall
  back to `GET /crm/v4/objects/{fromType}/{id}/associations/{toType}`, and an
  empty or 404 answer is confirmed with `GET /crm/v3/objects/{fromType}/{id}`.
  Run a one-time full refresh after switching to repair rows written with `[]`.

Custom objects are discovered through `GET /crm/v3/schemas`. The connector retries HTTP 429 and 5xx
responses. Discovery 403 is tolerated and leaves standard CRM reads available
without custom association columns. Other discovery failures are cached and
CRM reads fail closed to avoid writing rows without discovered association
columns. Explicit custom-object reads also fail closed when discovery is
unavailable.

A custom object keeps the table name it already owns. When that name belongs
to a resource snapshot table below, the built-in table is exposed under its
`custom_` alias instead, or hidden when a custom object owns the alias too.
While a discovery failure is cached for the process, the resource snapshot
reads raise the cached error rather than publish a built-in resource that a
hidden custom object may own.

### Resource snapshot tables

| Table | Endpoint(s) | Primary key |
|---|---|---|
| `owners` | `GET /crm/v3/owners` | `id` |
| `pipelines` | `GET /crm/v3/pipelines/{objectTypeId}` | `objectTypeId`, `id` |
| `forms` | `GET /marketing/v3/forms` | `id` |
| `contact_lists` | `POST /crm/v3/lists/search`; optional v1 ID mapping | `listId` |
| `contact_list_memberships` | list search, processing-status reads, and `GET /crm/v3/lists/{listId}/memberships` | `listId`, `recordId` |
| `form_submissions` | forms plus `GET /form-integrations/v1/submissions/forms/{formId}` | `formId`, `submissionId` |

Columns per table (types and notes are in the README's "Resource table
columns"):

- `owners`: `id`, `email`, `firstName`, `lastName`, `type`, `userId`, `userIdIncludingInactive`, `createdAt`, `updatedAt`, `archived`, `teams`, `payload`
- `pipelines`: `objectTypeId`, `id`, `label`, `createdAt`, `updatedAt`, `displayOrder`, `archived`, `stages`, `payload`
- `forms`: `id`, `name`, `formType`, `createdAt`, `updatedAt`, `archivedAt`, `configuration`, `displayOptions`, `fieldGroups`, `legalConsentOptions`, `archived`, `payload`
- `contact_lists`: `listId`, `legacyListId`, `name`, `objectTypeId`, `processingType`, `processingStatus`, `createdAt`, `updatedAt`, `additionalProperties`, `listVersion`, `payload`
- `contact_list_memberships`: `listId`, `recordId`, `membershipTimestamp`, `payload`
- `form_submissions`: `formId`, `submissionId`, `conversionId`, `pageUrl`, `submittedAt`, `values`, `payload`

These endpoints are drained as complete snapshots without a Lakeflow continuation
offset. Pages are emitted incrementally to bound connector memory, but any
malformed, repeated, inaccessible, or failed page aborts the task before the
snapshot can be committed as complete. Temporary SQLite indexes bound duplicate
detection and legacy-ID mapping memory. Optional legacy-ID enrichment can fail
open to null IDs or be required with `legacy_list_id_required=true`.

### Custom object tables

Each schema returned by discovery becomes a table named after the schema `name`
(lowercased); every request for it (properties, object list, search, archived,
and associations) uses the canonical `objectTypeId`, because HubSpot answers a
custom object's name with 400 "Unable to infer object type". A name
that collides with a standard CRM table is exposed as `custom_<name>` (then
`custom_<name>_2_<id>`); a resource snapshot name stays with the
custom object, as described above. Required scopes:
`crm.objects.custom.read` and `crm.schemas.custom.read`.

| Table | Endpoint (full refresh) | Endpoint (incremental search) | Primary Key | Cursor Field | Ingestion type |
|---|---|---|---|---|---|
| `<custom object name>` | `GET /crm/v3/objects/{objectTypeId}` | `POST /crm/v3/objects/{objectTypeId}/search` | `id` | `updatedAt` | `cdc` (`cdc_with_deletes` with `custom_object_deletes=true`) |
| `lfcc_asset` (simulator corpus example, `2-90000001`) | `GET /crm/v3/objects/2-90000001` | `POST /crm/v3/objects/2-90000001/search` | `id` | `updatedAt` | `cdc` |

Columns: `id`, `createdAt`, `updatedAt`, `archived`, one association column per
target declared in the schema's association definitions, and the nested
`properties` struct from `GET /properties/v2/{objectTypeId}/properties`. For
`lfcc_asset` those are `id`, `createdAt`, `updatedAt`, `archived`, `contacts`, and
`properties` (`asset_name`, `asset_tier`, `asset_value`, `hs_createdate`,
`hs_lastmodifieddate`, `hs_object_id`); `contacts` gains an `lfcc_asset` column.
The search cursor property is `hs_lastmodifieddate`.

### Cursor property mapping

The search API filters on the property-level cursor field, which differs from
the response-level `updatedAt`:

| Table       | Property cursor field   |
|-------------|-------------------------|
| `contacts`  | `lastmodifieddate`      |
| All others  | `hs_lastmodifieddate`   |

### Deletes (CDC)

HubSpot supports `archived=true` queries on the following tables. The
connector emits these via `read_table_deletes`:

- `contacts`, `companies`, `deals`, `tickets`, `emails`, `tasks`, `notes`
- `calls` only when `calls_deletes=true`

The delete offset keeps v0.1.0's format and meaning: `{"updatedAt": <latest
archivedAt emitted>}`, capped at the init-time bound (the incoming checkpoint,
or `{}`, when nothing new was archived). Archive listing is ordered by ID, not
archive time, so the connector scans every archived page for records archived
after the checkpoint before returning (like v0.1.0 there is no upper bound:
records archived after the connector started are included, and only the
offset is capped). `max_records_per_batch` then caps the
rows returned, earliest `archivedAt` first, extended to the end of the last
`archivedAt` group so the strict `archivedAt > checkpoint` resume skips
nothing. The full-archive scan is unavoidable for ID-ordered archives and
repeats on every delete batch, so a small `max_records_per_batch` costs one
full archive listing per batch. Scanned payloads are spooled to a temporary
SQLite file (not held in memory) and streamed back in `(archivedAt, id)`
order. Invalid records, conflicting duplicate IDs, malformed paging, and
later-page failures fail the read before publishing a checkpoint; a partially
scanned window never produces one.
Archive reads cover records retained and returned by HubSpot; they do not detect
hard deletes or records outside the source retention window.

Meetings remain incremental by default. `meetings_sync_mode=snapshot` opts into
complete active snapshots because HubSpot rejects archived listing for meetings.

## Schema discovery

Each table's column set is discovered at runtime via:

```
GET /properties/v2/{objectType}/properties
```

`{objectType}` is the standard object name for the nine standard tables (for
example `contacts`, exactly as v0.1.0) or a custom object's `objectTypeId` (for
example `2-90000001`). The response is a bare JSON array of property definitions. Each
property becomes a field of the nested `properties` struct.

The connector caches the schema per `HubspotLakeflowConnect` instance.

## Search API request shape

Incremental reads use the search API with a filter on the property-level
cursor field. Example request body for `contacts` (`_search_body` in
`hubspot_cursors.py`):

```json
{
  "filterGroups": [{
    "filters": [
      {"propertyName": "lastmodifieddate", "operator": "GT",
       "value": "<checkpoint, epoch milliseconds>"}
    ]
  }],
  "sorts": [{"propertyName": "lastmodifieddate", "direction": "ASCENDING"}],
  "limit": 100,
  "properties": ["<discovered property names>"],
  "after": "<paging cursor>"
}
```

Every read from a checkpoint first drains the checkpoint timestamp itself with
`EQ <checkpoint>`, sorted by `hs_object_id` (resuming at
`hs_object_id GT <updatedAtId>` when the offset carries one), then walks
upward with `GT <checkpoint>`. Together that is v0.1.0's `GTE <checkpoint>`:
an offset without `updatedAtId` (every v0.1.0 offset, and this connector's
own between-group offsets) re-reads rows tied at its timestamp, and the PK
merge stays idempotent. Only an `updatedAtId` offset skips tied rows, and only
those with an ID at or below it. A first read starts `GTE` the epoch. If the
batch cap is reached inside a timestamp group, the offset records
`updatedAtId` so the next read resumes after that ID. As in v0.1.0 there is no
upper bound: records modified after the connector started are returned too,
and the incremental offset is capped at the init-time timestamp (`<init_ts>`,
captured once per connector instance), so the next microbatch short-circuits
and `Trigger.AvailableNow` terminates. Full reads return the real latest
`updatedAt`, uncapped, as in v0.1.0. When a timestamp walk reaches HubSpot's
10,000-result search window, the connector re-reads the last timestamp on that
page as a tie with `EQ <timestamp>` (plus `hs_object_id GT <last id>` once a
tie page itself reaches the window), sorted by `hs_object_id`; a walk whose
window ends past `<init_ts>` stops there instead of restarting, so records that
keep changing cannot keep a read running. `limit` is lowered to the remaining
`max_records_per_batch` budget when that option is set.

## References

- HubSpot CRM v3 API: https://developers.hubspot.com/docs/api/crm
- Search API: https://developers.hubspot.com/docs/api/crm/search
- Properties API: https://developers.hubspot.com/docs/api/crm/properties
- Rate limits: https://developers.hubspot.com/docs/api/usage-details
