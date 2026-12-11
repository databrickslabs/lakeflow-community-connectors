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
5. Set the required scopes (contacts read permissions)
6. Create the app and copy the access token
7. Store the token securely (you won't be able to see it again)

> **`emails` needs `sales-email-read`.** Without it,
> `GET /crm/properties/2026-09/emails` and `GET /crm/objects/2026-09/emails`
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

### Custom objects and associations

Custom tables keep their lowercase schema names while API requests use HubSpot's
canonical `objectTypeId`. Directional schema definitions add association columns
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
discovered: the table name you request stays in `list_tables()`, and its read
raises the cached discovery error.

Association columns are ID arrays by default. Source-specific table options can
change that behavior:

| Option | Values | Behavior |
|---|---|---|
| `associations` | omitted, empty, or comma-separated names | Fetch all discovered targets, none, or the named subset. Unknown names fail validation. |
| `association_value_mode` | `ids` (default), `typed` | Emit `array<string>` IDs or structs containing `id`, `typeId`, `category`, and `label`. |
| `association_sync_mode` | `incremental` (default), `full_refresh` | Refresh relationships with changed parents or rescan all parents as a snapshot so removals can be reconciled. |
| `custom_object_deletes` | `false` (default), `true` | Opt a custom object into archived-record reconciliation without changing existing defaults. |

`association_sync_mode=full_refresh` makes the entire table a snapshot, not only
its association columns; archived-record delete reads do not run in that mode.
If historical empty associations need repair, a downstream migration can
optionally run this mode once, then return to incremental mode. It is not
required to upgrade or to populate associations on newly changed parent rows.

Switching `association_sync_mode` on an existing table changes its ingestion
type (`cdc` or `cdc_with_deletes` to `snapshot`, and back). The pipeline builds a
different flow for each type, so run a full refresh of that destination table
every time you switch the mode in either direction.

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

- **Discovery**: `list_tables()` reads `GET /crm-object-schemas/2026-09/schemas`
  (falling back to `GET /crm/v3/schemas` on 404/410) and adds one table per
  custom object schema after the nine standard tables.
- **Table name**: the schema `name`, lowercased. Every API request for the
  table uses the schema's canonical `objectTypeId` (for example `2-90000001`),
  so renaming a custom object's labels does not rename the table. A name that
  collides with a standard table or another custom object fails discovery
  rather than silently shadowing a table.
- **Primary key / cursor**: `id` / `updatedAt` (search on `hs_lastmodifieddate`).
- **Ingestion type**: `cdc`; with `custom_object_deletes=true`, `cdc_with_deletes`
  (archived records are removed on later runs).
- **Columns**: `id`, `createdAt`, `updatedAt`, `archived`, one association column
  per associated table declared in the schema's association definitions, and the
  nested `properties` struct built from `GET /crm/properties/2026-09/{objectTypeId}`.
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

Activity incrementals finish every record sharing the current timestamp before
advancing their checkpoint. Archive reads drain every page and return every record
archived after the checkpoint, including records archived after the connector
started; the delete checkpoint stays at the start time, so a later read may return
those again, harmlessly. Meetings can opt into complete active snapshots because HubSpot does not support
their archive listing. Read-only GETs and POSTs retry `429` and `5xx` responses
up to five times and honor numeric or HTTP-date `Retry-After` values.

Existing meetings and calls behavior remains unchanged by default. Set
`meetings_sync_mode=snapshot` to reconcile all active meetings with an
offset-free snapshot, or `calls_deletes=true` to reconcile archived calls.
Incremental searches use one sort rule per request. When HubSpot's 10,000-result
window ends within a timestamp group, the connector replays that group sorted by
ID and stores both `updatedAt` and `updatedAtId` in a partial checkpoint. A
configured `max_records_per_batch` can be exceeded to finish a timestamp group;
the API-cap replay can resume within a group by ID. Searches and returned
checkpoints are capped at the watermark captured when the connector starts.
A checkpoint whose timestamp group is complete carries `updatedAtExclusive`, and
the next read starts after that timestamp. A checkpoint with neither key comes
from 0.2.0, which could stop inside a group; the first read after the upgrade
re-reads that exact timestamp by ID, then continues after it.
Archive rows stream page by page, with duplicate identities and cursors tracked
in temporary on-disk indexes.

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
Every HubSpot read (discovery, properties, object list, search, and association calls) retries HTTP 429 and 5xx responses and request errors up to five times, honouring `Retry-After`. A response that still fails, or any other unexpected or unhandled status, fails the read before its offset is checkpointed, so the next run resumes from the last committed cursor. Handled statuses: association batch reads accept HTTP 207 (partial results with per-parent `NO_ASSOCIATIONS_FOUND` errors); a 404 from the per-parent association GET is confirmed with a GET of the parent object, and counts as "parent no longer exists" only when that also returns 404 (if the parent still exists, the read fails); custom-object discovery tolerates 403 (standard tables only) and emits a `RuntimeWarning`; and a 404 or 410 from the date-versioned schema route falls back to `GET /crm/v3/schemas`. Check the pipeline logs for the failing endpoint and status.
