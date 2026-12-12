# Lakeflow Front Community Connector

This documentation provides setup instructions and reference information for the Front source connector. The connector reads data from the Front Core API (`https://api2.frontapp.com`) in read-only mode.

## Prerequisites

- A Front account with permission to create company API tokens (company admin).
- A Front **API token** with read access to conversations, contacts, accounts, teammates, inboxes and tags.
- Network access from the Databricks environment to `https://api2.frontapp.com`.

## Setup

### Required Connection Parameters

To configure the connector, provide the following parameters in your connector options:

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `api_token` | string | Yes | Front company API token, sent as a bearer token. | `eyJ0eXAi...` |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of table-specific option names that may be passed to the connector. This connector supports table-specific options, so this connection option is required. Use exactly the value shown below. | `start_date,page_limit,max_records_per_batch` |

The full list of supported table-specific options for `externalOptionsAllowList` is:
`start_date,page_limit,max_records_per_batch`

### Obtain the API token

1. Sign in to Front as a company admin.
2. Open **Settings → Developers → API tokens** (company settings).
3. Create a new API token and grant the read scopes for conversations, contacts, accounts, teammates, inboxes and tags.
4. Copy the token and store it securely. Use it as the `api_token` connection option.

The connector uses the token as given. It does not refresh or renew tokens, so a revoked or expired token produces an authentication error that you fix by creating a new token and updating the connection.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `start_date,page_limit,max_records_per_batch`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

The connector exposes a static list of tables. Every table has the primary key `id`.

| Table | Ingestion type | Primary key | Cursor field |
|---|---|---|---|
| `conversations` | `cdc` | `id` | `updated_at` |
| `accounts` | `cdc` | `id` | `updated_at` |
| `contacts` | `snapshot` | `id` | n/a |
| `teammates` | `snapshot` | `id` | n/a |
| `inboxes` | `snapshot` | `id` | n/a |
| `tags` | `snapshot` | `id` | n/a |

### Incremental behavior

- **`conversations` and `accounts`** are listed by Front newest first, with no server-side time filter. The connector reads pages from the newest record backwards and stops after a full page of records older than the stored cursor minus a one-hour safety window (this covers conversations whose order changes through Front's "bump" settings). The cursor is the highest `updated_at` seen. The offset also stores a hash of the records in the one-hour window, so a record that shows up late with an older `updated_at` is still emitted once, and the run ends when the window stops changing. On the first run, all records are read unless `start_date` is set. A single run reads everything in its window, so the first run on a large workspace can take a while. `max_records_per_batch` is an opt-in cap on these two tables (see Table options). The connector still reads the whole window each call, sorts it by `updated_at` and emits at most that many rows, extended to include every row sharing the last `updated_at`. The rest are delivered by the following calls, so no rows are dropped; each capped call re-reads the window, so a small cap costs extra API requests. With a cap the connector holds about that many rows plus the one-hour window in memory; without a cap it holds the whole window, so set a cap on very large workspaces. Snapshot tables are streamed page by page.
- `conversations` are requested with every status (`assigned`, `unassigned`, `archived`, `trashed`), so archived and trashed conversations are included. They appear as updated rows with their current `status`.
- **`contacts`, `teammates`, `inboxes` and `tags`** are snapshots. Each run reads the full table and replaces its contents.
- The connector does not detect deletions. Records removed in Front are not removed from `conversations` or `accounts`. Snapshot tables reflect the current state on each run.

### Special columns

- `custom_fields` (on conversations, contacts, accounts, teammates, inboxes, and nested in assignee and links) is stored as a **JSON string** because its values vary by workspace.
- `created_at`, `updated_at`, `waiting_since` and `due_at` are epoch seconds stored as doubles.
- Nested objects such as `assignee`, `recipient`, `tags`, `links` and `scheduled_reminders` are kept as structs and arrays.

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
| `cluster_by` | No | List of columns to cluster the destination Delta table by (Liquid Clustering). Consumed by the pipeline; not forwarded to the source. |

Special `table_configuration` options (all must be listed in `externalOptionsAllowList`):

| Option | Required | Applies to | Description |
|---|---|---|---|
| `start_date` | No | `conversations`, `accounts` | Lower bound for the first run. Records with `updated_at` before it are skipped. Accepts epoch seconds, epoch milliseconds or ISO 8601 (for example `2024-01-01T00:00:00Z`). Ignored once a cursor exists, and ignored by snapshot tables. |
| `max_records_per_batch` | No | `conversations`, `accounts` | Optional cap on rows newer than the cursor per batch; cut only where `updated_at` changes. Positive integer. Unset by default (no cap). |
| `page_limit` | No | All tables except `teammates` and `inboxes` | Page size for list requests, an integer from 1 to 100. Default `100`. Values outside this range are rejected. `teammates` and `inboxes` are read without pagination. |

## Data Type Mapping

| Front type | Databricks type |
|---|---|
| string / id | `STRING` |
| boolean | `BOOLEAN` |
| timestamp (epoch seconds) | `DOUBLE` |
| array | `ARRAY<...>` |
| object (known shape) | `STRUCT<...>` |
| `custom_fields` object | `STRING` (JSON) |

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Add the tables you want to ingest, with optional table options:

```json
{
  "pipeline_spec": {
    "connection_name": "front_connection",
    "object": [
      {
        "table": {
          "source_table": "conversations",
          "table_configuration": {
            "start_date": "2024-01-01T00:00:00Z",
            "page_limit": "50"
          }
        }
      },
      {
        "table": {
          "source_table": "accounts"
        }
      },
      {
        "table": {
          "source_table": "teammates"
        }
      },
      {
        "table": {
          "source_table": "inboxes"
        }
      },
      {
        "table": {
          "source_table": "tags"
        }
      },
      {
        "table": {
          "source_table": "contacts"
        }
      }
    ]
  }
}
```

3. (Optional) Customize the source connector code if needed for special use cases.

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start Small**: Begin with a few tables, and set `start_date` on `conversations` to limit the first run.
- **Use Incremental Sync**: `conversations` and `accounts` only keep new and changed records after the first run.
- **Set Appropriate Schedules**: Front enforces API rate limits, so avoid very frequent runs on large workspaces.
- **Contacts can be large**: `contacts` is a full snapshot each run, so schedule it less often than the incremental tables.

#### Troubleshooting

**Common Issues:**

- **401/403 errors**: The token is invalid, revoked, or lacks a required read scope. Create a new token and update the connection. The connector does not refresh tokens.
- **Rate limiting (429) and server errors (5xx)**: The connector makes up to 5 attempts per request. It waits for the `Retry-After` value (capped at 60 seconds) or uses exponential backoff, and fails the run if the last attempt still fails. Other 4xx errors fail immediately. Rerun the pipeline later or reduce the schedule frequency.
- **Network failures and timeouts**: Each request has a 30 second timeout and is retried up to the same 5 attempts.
- **`page_limit must be between 1 and 100`**: Set `page_limit` to an integer in that range.
- **Option ignored or rejected**: Make sure `externalOptionsAllowList` is set to `start_date,page_limit,max_records_per_batch` on the connection.
- **Missing deleted records**: Deletions are not detected for `conversations` and `accounts`.

## References

- Front Core API documentation: https://dev.frontapp.com/reference/introduction
- Front API authentication: https://dev.frontapp.com/docs/create-and-manage-api-tokens
