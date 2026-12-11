# Lakeflow HubSpot Connector

The Lakeflow HubSpot Connector allows you to extract data from your HubSpot instance and load it into your data lake or warehouse. This connector supports both incremental and full refresh synchronization patterns for HubSpot objects.

## Set up

### Prerequisites
- Access to a HubSpot instance with API permissions
- HubSpot Private App with appropriate read permissions
- Developer or admin role in HubSpot (depending on the data you want to access)

### Required Parameters

To configure the HubSpot connector, you'll need to provide the following parameters in your connector options:

1. access_token

### Getting Your Private App Access Token

1. Log in to your HubSpot account as an admin
2. Navigate to Settings → Integrations → Private Apps
3. Click "Create a private app"
4. Configure the app name and description
5. Grant the read scopes for the tables you will ingest (see [Required HubSpot Private App scopes](#required-hubspot-private-app-scopes))
6. Create the app and copy the access token
7. Store the token securely (you won't be able to see it again)

### Required HubSpot Private App scopes

Grant the read scope for every table you ingest. CRM scopes follow the
"Scope requirements" listed in HubSpot's object API guides.

| Tables | Required HubSpot Private App scopes |
|---|---|
| `contacts` | `crm.objects.contacts.read` |
| `companies` | `crm.objects.companies.read` |
| `deals` | `crm.objects.deals.read` |
| `tickets` | `crm.objects.tickets.read` |
| `calls`, `meetings`, `tasks`, `notes` | `crm.objects.contacts.read` |
| `emails` | `crm.objects.contacts.read` and `sales-email-read` |
| Discovered custom objects | `crm.objects.custom.read` |
| `owners` | `crm.objects.owners.read` |
| `pipelines` | Read scope for each selected CRM object; `crm.schemas.custom.read` for discovered custom objects |
| `forms`, `form_submissions` | `forms` |
| `contact_lists`, `contact_list_memberships` | `crm.lists.read` |

> **`emails` needs `sales-email-read`.** Without it,
> `GET /properties/v2/emails/properties` and `GET /crm/v3/objects/emails`
> return HTTP 403; with it granted, the properties, object, and search
> requests for `emails` succeed. The error names an internal scope
> (`connected-email-data-access`) that does not appear in the Private App
> scope picker; the scope to grant is `sales-email-read`.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.

The connection can also be created using the standard Unity Catalog API.

## Objects Supported

The HubSpot connector supports the following CRM objects with dynamic schema discovery and incremental synchronization:

| Table Name | Primary Key | Cursor Field | Associations |
|------------|-------------|--------------|--------------|
| `contacts` | `id` | `updatedAt` | companies |
| `companies` | `id` | `updatedAt` | contacts |
| `deals` | `id` | `updatedAt` | contacts, companies, tickets |
| `tickets` | `id` | `updatedAt` | contacts, companies, deals |
| `calls` | `id` | `updatedAt` | contacts, companies, deals, tickets |
| `emails` | `id` | `updatedAt` | contacts, companies, deals, tickets |
| `meetings` | `id` | `updatedAt` | contacts, companies, deals, tickets |
| `tasks` | `id` | `updatedAt` | contacts, companies, deals, tickets |
| `notes` | `id` | `updatedAt` | contacts, companies, deals, tickets |

> **Note**: Table names are case-sensitive. Use the exact names shown above (lowercase with underscores). Custom objects are also supported and will be discovered automatically.

### Resource snapshots

These additive tables read complete snapshots. Rows are yielded page by page;
temporary on-disk indexes detect conflicting duplicates without retaining the
full snapshot in memory. The batch fails closed if a partition or later page
cannot be read, and removals are reconciled only after the complete read succeeds.

| Table | Primary key | Coverage |
|---|---|---|
| `owners` | `id` | Active and archived owners |
| `pipelines` | `objectTypeId`, `id` | Pipelines and nested stages |
| `forms` | `id` | Active and archived forms |
| `contact_lists` | `listId` | Lists with current and, when available, legacy IDs |
| `contact_list_memberships` | `listId`, `recordId` | Current membership for every discovered contact list |
| `form_submissions` | `formId`, `submissionId` | Submissions for every discovered form |

These names belong to the built-in tables unless a custom object already owns
one; the custom object then keeps the name and the built-in table moves to its
`custom_` alias (see Custom objects and associations). While a custom-schema
discovery failure is cached for the process, these reads raise the cached error
rather than publish a snapshot a hidden custom object may own.

Resource snapshots ignore `max_records_per_batch`, because stopping early would
publish an incomplete current set. `pipeline_object_types` may provide an
explicit comma-separated set such as `0-3,0-5`; otherwise the connector reads
the built-in pipeline types plus discovered custom objects. Missing permissions
fail the selected snapshot and identify the failing endpoint.

`legacy_list_id_required=false` leaves `legacyListId` null when optional legacy
ID enrichment is unavailable or malformed. Set it to `true` to fail the snapshot
instead. Dynamic lists that are processing are polled before reading memberships;
`membership_processing_max_polls` (default 12) and
`membership_processing_poll_seconds` (default 5) bound that wait.

`submissionId` equals HubSpot's `conversionId` when present. Otherwise it is a
stable hash of the form identity and raw submission, while `conversionId` remains
null. This preserves submissions whose responses omit a conversion ID.

#### Resource table columns

Every resource table carries a `payload` column with the raw HubSpot object as
JSON, so fields that are not modeled as columns are not lost. Nested objects
noted as "JSON string" are serialized, not typed. Timestamps are ISO-8601
strings unless stated otherwise.

##### `owners`

| Column | Type | Notes |
|---|---|---|
| `id` | `string` | Owner ID (primary key) |
| `email` | `string` |  |
| `firstName` | `string` |  |
| `lastName` | `string` |  |
| `type` | `string` | Owner type, for example `PERSON` or `QUEUE` |
| `userId` | `string` | Active user ID, as a string |
| `userIdIncludingInactive` | `string` | User ID including deactivated users, as a string |
| `createdAt` | `string` |  |
| `updatedAt` | `string` |  |
| `archived` | `boolean` | `true` for rows from the archived listing |
| `teams` | `array<struct<id:string,name:string,primary:boolean>>` | Teams: `id`, `name`, `primary` |
| `payload` | `string` | Raw HubSpot source object as JSON (lossless; includes fields not modeled as columns) |

##### `pipelines`

| Column | Type | Notes |
|---|---|---|
| `objectTypeId` | `string` | Object type the pipeline belongs to, for example `0-3` (primary key part) |
| `id` | `string` | Pipeline ID (primary key part) |
| `label` | `string` |  |
| `createdAt` | `string` |  |
| `updatedAt` | `string` |  |
| `displayOrder` | `bigint` |  |
| `archived` | `boolean` |  |
| `stages` | `array<struct<id:string,label:string,createdAt:string,updatedAt:string,displayOrder:bigint,metadata:map<string,string>>>` | Stages: `id`, `label`, `createdAt`, `updatedAt`, `displayOrder`, `metadata` (string map; non-string values are JSON-encoded) |
| `payload` | `string` | Raw HubSpot source object as JSON (lossless; includes fields not modeled as columns) |

##### `forms`

| Column | Type | Notes |
|---|---|---|
| `id` | `string` | Form ID (primary key) |
| `name` | `string` |  |
| `formType` | `string` |  |
| `createdAt` | `string` |  |
| `updatedAt` | `string` |  |
| `archivedAt` | `string` |  |
| `configuration` | `string` | JSON string |
| `displayOptions` | `string` | JSON string |
| `fieldGroups` | `string` | JSON string |
| `legalConsentOptions` | `string` | JSON string |
| `archived` | `boolean` | `true` for rows from the archived listing |
| `payload` | `string` | Raw HubSpot source object as JSON (lossless; includes fields not modeled as columns) |

##### `contact_lists`

| Column | Type | Notes |
|---|---|---|
| `listId` | `string` | Current list ID (primary key) |
| `legacyListId` | `string` | Legacy v1 list ID; null when unmapped or enrichment is unavailable |
| `name` | `string` |  |
| `objectTypeId` | `string` |  |
| `processingType` | `string` | `MANUAL`, `DYNAMIC`, or `SNAPSHOT` |
| `processingStatus` | `string` |  |
| `createdAt` | `string` |  |
| `updatedAt` | `string` |  |
| `additionalProperties` | `string` | JSON string |
| `listVersion` | `bigint` |  |
| `payload` | `string` | Raw HubSpot source object as JSON (lossless; includes fields not modeled as columns) |

##### `contact_list_memberships`

| Column | Type | Notes |
|---|---|---|
| `listId` | `string` | List ID (primary key part) |
| `recordId` | `string` | Contact record ID (primary key part) |
| `membershipTimestamp` | `string` |  |
| `payload` | `string` | Raw HubSpot source object as JSON (lossless; includes fields not modeled as columns) |

##### `form_submissions`

| Column | Type | Notes |
|---|---|---|
| `formId` | `string` | Form ID (primary key part) |
| `submissionId` | `string` | `conversionId` when present, otherwise a stable hash (primary key part) |
| `conversionId` | `string` | Null when HubSpot omits it |
| `pageUrl` | `string` |  |
| `submittedAt` | `bigint` | Epoch milliseconds |
| `values` | `array<struct<name:string,value:string>>` | Submitted values: `name`, `value` |
| `payload` | `string` | Raw HubSpot source object as JSON (lossless; includes fields not modeled as columns) |

### Custom objects and associations

Custom tables keep their lowercase schema names, while every API request for
them (properties, object list, search, archived, and associations) uses
HubSpot's canonical `objectTypeId`: HubSpot answers a custom object's name with
HTTP 400 "Unable to infer object type". An existing custom table never loses its name to a
built-in table. When a custom object owns the name of a resource snapshot table
(`owners`, `pipelines`, `forms`, `contact_lists`, `contact_list_memberships`, or
`form_submissions`), the custom table keeps it and the built-in table takes the
deterministic `custom_` alias, such as `custom_forms` for the built-in marketing
forms table; if a custom object owns that alias too, the built-in table stays
hidden and a warning reports it. A custom object named after a standard CRM table
could never be read before, so the standard table keeps its name and the custom
table receives the `custom_` prefix, with an object-type suffix if the prefixed
name is also occupied. Directional definitions add columns
for standard, custom, and self relationships. Association batch reads page each
parent independently and fail before checkpointing if a response is incomplete.
When custom objects exist, their directional definitions can therefore add new
association columns to standard tables as well as custom tables.
Custom objects retain `cdc` by default. Set `custom_object_deletes=true` on a
custom table to opt into `cdc_with_deletes` and remove archived records on later
runs. A 403 schema response is cached as no custom-object access for the process;
standard CRM tables remain readable. Other discovery failures are cached for
the process, leave standard tables listable, and fail CRM reads closed so a
partial schema cannot be written. Use a new connector instance to retry
discovery. Explicitly reading a custom table fails closed when it cannot be
discovered. Resource snapshots also fail closed on non-403 discovery failures,
so a missing custom-object type cannot produce an incomplete `pipelines` table.
When schema discovery returns 403, the connector retains built-in resource
routes and `pipelines` uses built-in object types only. A custom object that owns
a resource name cannot be distinguished from that built-in until schema access
is restored.

Association columns are ID arrays by default. Source-specific table options can
change that behavior:

| Option | Values | Behavior |
|---|---|---|
| `associations` | omitted, empty, or comma-separated names | Fetch all discovered targets, none, or the named subset. Unknown names fail validation. |
| `association_value_mode` | `ids` (default), `typed` | Emit `array<string>` IDs or structs containing `id`, `typeId`, `category`, and `label`. |
| `association_hydration` | `legacy` (default), `complete` | `legacy` keeps v0.1.0's association values (see below). `complete` reads every parent's full association set through the v4 association batch API on every active-record read (full, snapshot, and incremental search). Delete (archived) rows keep `[]`, as in v0.1.0. |
| `association_sync_mode` | `incremental` (default), `full_refresh` | Refresh relationships with changed parents or rescan all parents as a snapshot so removals can be reconciled. |
| `custom_object_deletes` | `false` (default), `true` | Opt a custom object into archived-record reconciliation without changing existing defaults. |

`association_hydration=legacy` (the default) reproduces v0.1.0 exactly, so
existing pipelines upgrade without a full refresh: full (snapshot) reads fill
association columns from HubSpot's list-embedded associations
(`GET /crm/v3/objects/{type}?associations=...`, values exactly as HubSpot
embeds them, in HubSpot's order and including repeated IDs: HubSpot embeds one
entry per association type, so a contact linked to a company by two types lists
that company ID twice, as v0.1.0 did), and
incremental search reads and delete reads write `[]`. Every association column
of a table follows that one rule; columns v0.1.0 could not fill this way
(custom-object targets, `association_value_mode=typed`) are read per parent on
full reads and are also `[]` on incremental reads.

`association_hydration=complete` fills every association column on every
active-record read (full, snapshot, and incremental search) with the parent's
complete, de-duplicated association set (IDs in numeric order). Delete rows
read from HubSpot's archive keep empty association arrays in both modes, as in
v0.1.0; they only mark the record as deleted. Because legacy incremental reads wrote `[]`, tables ingested before the
switch hold empty arrays for rows last written by an incremental read. To
repair that history, set `association_hydration=complete` and run a one-time
full refresh of the table; later incremental runs keep the columns complete.

`association_sync_mode=full_refresh` makes the entire table a snapshot, not only
its association columns; archived-record delete reads do not run in that mode.

### Object Details

### Standard CRM Objects

#### `contacts`
- **Primary Key**: `id`
- **Incremental Strategy**: Cursor-based on `updatedAt`
- **Associations**: companies
- **Schema**: All contact properties (discovered dynamically) including standard fields like email, firstname, lastname, and all custom properties

#### `companies`
- **Primary Key**: `id`
- **Incremental Strategy**: Cursor-based on `updatedAt`
- **Associations**: contacts
- **Schema**: All company properties (discovered dynamically) including standard fields like name, domain, and all custom properties

#### `deals`
- **Primary Key**: `id`
- **Incremental Strategy**: Cursor-based on `updatedAt`
- **Associations**: contacts, companies, tickets
- **Schema**: All deal properties (discovered dynamically) including standard fields like dealname, amount, stage, and all custom properties

#### `tickets`
- **Primary Key**: `id`
- **Incremental Strategy**: Cursor-based on `updatedAt`
- **Associations**: contacts, companies, deals
- **Schema**: All ticket properties (discovered dynamically) including standard fields like subject, content, priority, and all custom properties

### Engagement Objects

#### `calls`
- **Primary Key**: `id`
- **Incremental Strategy**: Cursor-based on `updatedAt`
- **Associations**: contacts, companies, deals, tickets
- **Schema**: All call properties (discovered dynamically) including standard fields like duration, outcome, recording details, and all custom properties

#### `emails`
- **Primary Key**: `id`
- **Incremental Strategy**: Cursor-based on `updatedAt`
- **Associations**: contacts, companies, deals, tickets
- **Schema**: All email properties (discovered dynamically) including standard fields like subject, body, sender, recipient, and all custom properties

#### `meetings`
- **Primary Key**: `id`
- **Incremental Strategy**: Cursor-based on `updatedAt`
- **Associations**: contacts, companies, deals, tickets
- **Schema**: All meeting properties (discovered dynamically) including standard fields like title, start time, end time, location, and all custom properties

#### `tasks`
- **Primary Key**: `id`
- **Incremental Strategy**: Cursor-based on `updatedAt`
- **Associations**: contacts, companies, deals, tickets
- **Schema**: All task properties (discovered dynamically) including standard fields like subject, due date, status, priority, and all custom properties

#### `notes`
- **Primary Key**: `id`
- **Incremental Strategy**: Cursor-based on `updatedAt`
- **Associations**: contacts, companies, deals, tickets
- **Schema**: All note properties (discovered dynamically) including standard fields like body, timestamp, and all custom properties

### Custom object tables

- **Discovery**: `list_tables()` reads `GET /crm/v3/schemas` and adds one table
  per custom object schema after the nine standard tables.
- **Table name**: the schema `name`, lowercased. Object, search, and
  association requests for the table use the schema's canonical `objectTypeId`
  (for example `2-90000001`), so renaming a custom object's labels does not rename the table. A name that
  collides with a standard CRM table is exposed as `custom_<name>` (then
  `custom_<name>_2_<id>`, for example `custom_contacts_2_123`, if that is taken
  too); a custom object that
  owns a resource snapshot name keeps it, and the built-in table moves to its
  `custom_` alias (see Custom objects and associations). Two custom objects
  whose names differ only by case fail discovery.
- **Primary key / cursor**: `id` / `updatedAt` (search on `hs_lastmodifieddate`).
- **Ingestion type**: `cdc`; with `custom_object_deletes=true`, `cdc_with_deletes`
  (archived records are removed on later runs).
- **Columns**: `id`, `createdAt`, `updatedAt`, `archived`, one association column
  per associated table declared in the schema's association definitions, and the
  nested `properties` struct built from
  `GET /properties/v2/{objectTypeId}/properties`.
  Association definitions also add a column for the custom object to the
  associated standard tables (for example `contacts.<custom_object>`). Edges to
  HubSpot-internal types the connector does not model (such as postal mail) are
  skipped.
- **Scopes**: `crm.objects.custom.read` to read records and
  `crm.schemas.custom.read` to discover schemas, plus the read scope of each
  associated table.

The bundled simulator corpus (used by the offline test suite) provides one
example custom object, `lfcc_asset` (objectTypeId `2-90000001`), so simulate-mode
`list_tables()` returns it as a tenth table:

| Table | Primary Key | Cursor Field | Ingestion type | Associations | Properties |
|---|---|---|---|---|---|
| `lfcc_asset` | `id` | `updatedAt` | `cdc` | contacts | `asset_name`, `asset_tier`, `asset_value`, `hs_createdate`, `hs_lastmodifieddate`, `hs_object_id` |

In that corpus `contacts` also gains an `lfcc_asset` association column. A real
portal lists its own custom objects instead.

### Common Schema Structure
All objects follow the same base structure:
- **Base Fields**: `id`, `createdAt`, `updatedAt`, `archived`
- **Associations**: One column per association target (standard and discovered custom objects). Arrays of associated object IDs by default; arrays of `{id, typeId, category, label}` structs with `association_value_mode=typed`
- **Properties**: A single nested `properties` struct column with one field per discovered HubSpot property (not flattened). Query a value as `properties.<property_name>`, for example `properties.email`
- **Dynamic Discovery**: Schema adapts automatically to your HubSpot configuration

## Table Configurations

### Source & Destination

These are set directly under each `table` object in the pipeline spec:

| Option | Required | Description |
|---|---|---|
| `source_table` | Yes | Table name in the source system |
| `destination_catalog` | No | Target catalog (defaults to pipeline's default) |
| `destination_schema` | No | Target schema (defaults to pipeline's default) |
| `destination_table` | No | Target table name (defaults to `source_table`) |

### Common `table_configuration` options

These are set inside the `table_configuration` map alongside any source-specific options:

| Option | Required | Description |
|---|---|---|
| `scd_type` | No | `SCD_TYPE_1` (default) or `SCD_TYPE_2`. Only applicable to tables with CDC or SNAPSHOT ingestion mode; APPEND_ONLY tables do not support this option. |
| `primary_keys` | No | List of columns to override the connector's default primary keys |
| `sequence_by` | No | Column used to order records for SCD Type 2 change tracking |

The association options above are optional source-specific table configurations.

### Activity reliability and numeric values

Incremental reads from an existing checkpoint (including a v0.1.0 one) are
inclusive of the checkpoint timestamp, as in v0.1.0, so records tied at it are
re-read rather than skipped. Activity incrementals finish every record sharing
the current timestamp before advancing their checkpoint. Archive reads scan the
complete window before returning and keep v0.1.0's delete offset (the latest
`archivedAt` emitted) and `max_records_per_batch` cap, and
meetings can opt into complete active snapshots because HubSpot does not support
their archive listing. Read-only GETs and POSTs retry `429` and `5xx` responses
up to five times and honor numeric or HTTP-date `Retry-After` values.

Existing meetings and calls behavior remains unchanged by default. Set
`meetings_sync_mode=snapshot` to reconcile all active meetings with an
offset-free snapshot, or `calls_deletes=true` to reconcile archived calls.
Incremental searches use one sort rule per request. When HubSpot's 10,000-result
window ends within a timestamp group, the connector replays that group sorted by
ID and stores both `updatedAt` and `updatedAtId` in a partial checkpoint. A
configured `max_records_per_batch` can be exceeded to finish a timestamp group;
the API-cap replay can resume within a group by ID. As in v0.1.0, searches have
no upper bound (records modified after the connector starts are returned) and
only the incremental checkpoint is capped at the start watermark; full reads
return the real latest `updatedAt`. Because HubSpot lists archives in ID
order, every delete batch scans the complete archive window; its payloads,
duplicate identities and cursors are spooled to a temporary on-disk SQLite file
rather than held in memory.

Numeric properties remain `BIGINT` by default for backward compatibility;
fractional values retain the shared parser's existing truncation behavior. Set
`numeric_value_mode=decimal` to preserve exact values with `DECIMAL(38,18)`.
Recognizable long binary-float expansions such as HubSpot's long form of `0.1`
normalize to their shortest representation. Other overflow, nonfinite,
malformed, or non-binary values with more than 18 fractional digits fail before
checkpointing in decimal mode.

## How to Run

### Step 1: Clone/Copy the Source Connector Code

Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline

1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. (Optional) Customize the source connector code if needed for special use cases.

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start Small**: Begin by syncing contacts to test your pipeline
- **Monitor API Limits**: HubSpot has rate limits (100 requests per 10 seconds for most endpoints)
- **Use Incremental Sync**: Reduces API calls and improves performance
- **Set Appropriate Schedules**: Balance data freshness needs with API usage
- **Test Thoroughly**: Validate data accuracy and completeness after initial setup

#### Troubleshooting

**Common Issues:**
- **Authentication Errors**: Verify access token is correct and has proper scopes
- **Rate Limiting**: Reduce sync frequency or implement exponential backoff
- **Missing Data**: Check Private App permissions and scopes
- **Schema Changes**: Update connector code if HubSpot adds new fields

**Error Handling:**
Every HubSpot read (discovery, properties, object list, search, and association calls) retries HTTP 429 and 5xx responses and request errors up to five times, honouring `Retry-After`. A response that still fails, or any other unexpected or unhandled status, fails the read before its offset is checkpointed, so the next run resumes from the last committed cursor. Handled statuses: association batch reads accept HTTP 207 (partial results with per-parent `NO_ASSOCIATIONS_FOUND` errors); a 404 from the per-parent association GET means the parent no longer exists; custom-object discovery tolerates 403 (standard tables only); any other schema-discovery status fails CRM reads closed; and, unless `legacy_list_id_required=true`, a failed optional legacy list-ID lookup (`/contacts/v1/lists` or `/crm/v3/lists/idmapping`) leaves `legacyListId` null instead of failing `contact_lists`. Check the pipeline logs for the failing endpoint and status.
