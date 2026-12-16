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
  association GET 404 counts as "parent gone" only after a GET of the parent
  object also returns 404, discovery tolerates 403 with a `RuntimeWarning`, and
  a 404/410 from the date-versioned schema route falls back to
  `/crm/v3/schemas`, and (unless `legacy_list_id_required=true`) a failed
  optional legacy list-ID lookup leaves `legacyListId` null.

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
| `contacts`   | `GET /crm/objects/2026-09/contacts`           | `POST /crm/objects/2026-09/contacts/search`         | `id`        | `updatedAt`  |
| `companies`  | `GET /crm/objects/2026-09/companies`          | `POST /crm/objects/2026-09/companies/search`        | `id`        | `updatedAt`  |
| `deals`      | `GET /crm/objects/2026-09/deals`              | `POST /crm/objects/2026-09/deals/search`            | `id`        | `updatedAt`  |
| `tickets`    | `GET /crm/objects/2026-09/tickets`            | `POST /crm/objects/2026-09/tickets/search`          | `id`        | `updatedAt`  |
| `calls`      | `GET /crm/objects/2026-09/calls`              | `POST /crm/objects/2026-09/calls/search`            | `id`        | `updatedAt`  |
| `emails`     | `GET /crm/objects/2026-09/emails`             | `POST /crm/objects/2026-09/emails/search`           | `id`        | `updatedAt`  |
| `meetings`   | `GET /crm/objects/2026-09/meetings`           | `POST /crm/objects/2026-09/meetings/search`         | `id`        | `updatedAt`  |
| `tasks`      | `GET /crm/objects/2026-09/tasks`              | `POST /crm/objects/2026-09/tasks/search`            | `id`        | `updatedAt`  |
| `notes`      | `GET /crm/objects/2026-09/notes`              | `POST /crm/objects/2026-09/notes/search`            | `id`        | `updatedAt`  |

Every CRM object schema includes `id`, `createdAt`, `updatedAt`, `archived`,
and a nested `properties` struct. Discovered association columns are also
included; they are ID arrays by default and arrays of typed association values
when `association_value_mode=typed` is selected.

Custom objects are discovered through
`GET /crm-object-schemas/2026-09/schemas`. The connector retries HTTP 429 and 5xx
responses. Discovery 403 is tolerated with a `RuntimeWarning` and leaves standard
CRM reads available without custom association columns. Other discovery failures are cached and
CRM reads fail closed to avoid writing rows without discovered association
columns. Explicit custom-object reads also fail closed when discovery is
unavailable; a requested custom table name stays listed and its read raises
the cached discovery error. If the date-versioned route reports 404 or 410, the connector
falls back to `GET /crm/v3/schemas` for tenant compatibility.

A custom object keeps the table name it already owns. When that name belongs
to a resource snapshot table below, the built-in table is exposed under its
`custom_` alias instead, or hidden when a custom object owns the alias too.
While a discovery failure is cached for the process, the resource snapshot
reads raise the cached error rather than publish a built-in resource that a
hidden custom object may own.

### Resource snapshot tables

| Table | Endpoint(s) | Primary key |
|---|---|---|
| `owners` | `GET /crm/owners/2026-09` | `id` |
| `pipelines` | `GET /crm/pipelines/2026-09/{objectTypeId}` | `objectTypeId`, `id` |
| `forms` | `GET /marketing/v3/forms` | `id` |
| `contact_lists` | `POST /crm/lists/2026-09/search`; optional v1 ID mapping | `listId` |
| `contact_list_memberships` | list search, processing-status reads, and `GET /crm/lists/2026-09/{listId}/memberships` | `listId`, `recordId` |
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
(lowercased); every request for it uses the canonical `objectTypeId`. A name
that collides with a standard CRM table is exposed as `custom_<name>` (then
`custom_<name>_2_<id>`); a resource snapshot name stays with the
custom object, as described above. Required scopes:
`crm.objects.custom.read` and `crm.schemas.custom.read`.

| Table | Endpoint (full refresh) | Endpoint (incremental search) | Primary Key | Cursor Field | Ingestion type |
|---|---|---|---|---|---|
| `<custom object name>` | `GET /crm/objects/2026-09/{objectTypeId}` | `POST /crm/objects/2026-09/{objectTypeId}/search` | `id` | `updatedAt` | `cdc` (`cdc_with_deletes` with `custom_object_deletes=true`) |
| `lfcc_asset` (simulator corpus example, `2-90000001`) | `GET /crm/objects/2026-09/2-90000001` | `POST /crm/objects/2026-09/2-90000001/search` | `id` | `updatedAt` | `cdc` |

Columns: `id`, `createdAt`, `updatedAt`, `archived`, one association column per
target declared in the schema's association definitions, and the nested
`properties` struct from `GET /crm/properties/2026-09/{objectTypeId}`. For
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

The connector drains every archived page and returns every record archived after
the checkpoint, including records archived after the connector started. The
returned delete checkpoint is capped at the connector's start time, so a later
read can return those records again; the primary-key merge absorbs the repeat.
Archive listing is not ordered by archive time, so this scan ignores
`max_records_per_batch`. Invalid records, conflicting duplicate IDs, malformed
paging, and later-page failures fail the read before publishing a checkpoint.
Archive reads cover records retained and returned by HubSpot; they do not detect
hard deletes or records outside the source retention window.

Meetings remain incremental by default. `meetings_sync_mode=snapshot` opts into
complete active snapshots because HubSpot rejects archived listing for meetings.

## Schema discovery

Each table's column set is discovered at runtime via:

```
GET /crm/properties/2026-09/{objectType}
```

`{objectType}` is the standard object name (for example `contacts`) or, for
custom objects, the discovered `objectTypeId` (for example `2-90000001`).
Each property becomes a field of the nested `properties` struct.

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
       "value": "<checkpoint, epoch milliseconds>"},
      {"propertyName": "lastmodifieddate", "operator": "LTE",
       "value": "<init_ts, epoch milliseconds>"}
    ]
  }],
  "sorts": [{"propertyName": "lastmodifieddate", "direction": "ASCENDING"}],
  "limit": 100,
  "properties": ["<discovered property names>"],
  "after": "<paging cursor>"
}
```

The lower filter is `GTE` from the epoch on a first read and `GT` once a
checkpoint exists. The `LTE` upper bound is an init-time timestamp
(`<init_ts>`) captured once per connector instance, which guarantees
`Trigger.AvailableNow` termination. When a timestamp walk reaches HubSpot's
10,000-result search window, the connector re-reads the last timestamp on that
page as a tie with `EQ <timestamp>` (plus `hs_object_id GT <last id>` once a
tie page itself reaches the window), sorted by `hs_object_id`. `limit` is lowered to the remaining `max_records_per_batch`
budget when that option is set.

## References

- HubSpot CRM v3 API: https://developers.hubspot.com/docs/api/crm
- Search API: https://developers.hubspot.com/docs/api/crm/search
- Properties API: https://developers.hubspot.com/docs/api/crm/properties
- Rate limits: https://developers.hubspot.com/docs/api/usage-details
