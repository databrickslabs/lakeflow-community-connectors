# Lakeflow Freshdesk Community Connector

This documentation provides setup instructions and reference information for the Freshdesk source connector. It reads data from the Freshdesk REST API v2 (read-only).

## Prerequisites

- A Freshdesk helpdesk and its host name, for example `acme.freshdesk.com`.
- A Freshdesk API key. The key follows the permissions of the user that owns it, so that user must be able to view the data you want to ingest.
- `satisfaction_ratings` requires the customer satisfaction survey feature on your Freshdesk plan.

## Setup

### Required Connection Parameters

| Parameter | Type | Required | Description | Example |
|-----------|------|----------|-------------|---------|
| `domain` | string | Yes | Your Freshdesk helpdesk host. It must be the Freshdesk domain, not a custom CNAME. A leading `https://` is accepted and removed. | `acme.freshdesk.com` |
| `api_key` | string (secret) | Yes | Freshdesk API key. | |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of table-specific options that may be passed to the connector. Set it to exactly: `max_records_per_batch,start_date,lookback_days` | `max_records_per_batch,start_date,lookback_days` |

### How to get the API key

1. Sign in to your Freshdesk support portal.
2. Click your profile picture and open **Profile settings**.
3. Copy the API key shown on the right side of the page.

Use a key owned by a user with access to all the tickets, contacts, companies, agents and groups you want to ingest.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `max_records_per_batch,start_date,lookback_days`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

| Table | Ingestion type | Primary key | Cursor field | Notes |
|-------|----------------|-------------|--------------|-------|
| `tickets` | CDC | `id` | `updated_at` | Includes the description, requester and stats. Deleted and spam tickets are not returned. |
| `conversations` | CDC | `id` | `updated_at` | Replies and notes of the tickets updated since the cursor. Makes one request per ticket. Assumes a reply or note bumps the ticket's `updated_at`. |
| `time_entries` | Snapshot | `id` | None | Full read on every run. |
| `satisfaction_ratings` | CDC | `id` | `updated_at` | The server can only filter by creation time, so a lookback re-reads recent ratings (see `lookback_days`). |
| `contacts` | CDC | `id` | `updated_at` | Blocked and deleted contacts are not returned by the API. |
| `companies` | Snapshot | `id` | None | Full read on every run; no date filter is relied on. |
| `agents` | Snapshot | `id` | None | Full read on every run. |
| `groups` | Snapshot | `id` | None | Full read on every run. |

Deletes are not propagated. No table uses delete synchronization.

No upper bound is sent to the API. A trigger stops once a read leaves the stored cursor at or after the time the connector started, so rows changed during a run may be read in that run and the rest wait for the next trigger. Rows committed later with the same `updated_at` as the stored cursor are still delivered, because the offset also records the ids already read at that cursor. Rows older than the requested start (a server that ignores its date filter) are dropped and logged.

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

### Special `table_configuration` options

| Option | Tables | Required | Default | Description |
|--------|--------|----------|---------|-------------|
| `max_records_per_batch` | `tickets`, `conversations`, `satisfaction_ratings`, `contacts` | No | `1000` | Stop reading more pages once this many tickets have been read. The batch is cut where `updated_at` changes, so rows sharing a timestamp are deferred to the next run, never dropped. A batch can exceed the value when many tickets share one timestamp. For `conversations` the value counts tickets, not conversations. For `satisfaction_ratings` and `contacts` the API has no documented sort order, so the value is best effort: the whole window is always read and returned in full (a larger window is logged), never cut. Snapshot tables are read in full on each run. Must be a positive integer. |
| `start_date` | `tickets`, `conversations`, `satisfaction_ratings`, `contacts` | No | 3650 days before the run | ISO-8601 timestamp (for example `2024-01-01T00:00:00Z`) used for the first read only. Later runs continue from the stored cursor. |
| `lookback_days` | `satisfaction_ratings` | No | `14` | Days subtracted from the cursor on the first read of each trigger, to catch ratings updated after creation. Must be a positive integer. |

All three options must be listed in the connection's `externalOptionsAllowList`.

## Data Type Mapping

| Freshdesk type | Databricks type |
|----------------|-----------------|
| Integer ids and counters | `BIGINT` |
| String | `STRING` |
| Boolean | `BOOLEAN` |
| ISO-8601 datetime (`created_at`, `updated_at`, ...) | `TIMESTAMP` |
| Array of strings (for example `tags`, `cc_emails`) | `ARRAY<STRING>` |
| Attachments | `ARRAY<STRUCT<...>>` |
| Requester, stats and other nested objects | `STRUCT<...>` |
| Survey ratings (`satisfaction_ratings.ratings`) | `MAP<STRING, BIGINT>` |
| Free-form objects (`custom_fields`, `structured_description`, `structured_body`, `source_info`, `source_additional_info`, `other_companies`, `social_handler`) | `VARIANT` |

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Add the tables you want and any table options:

```json
{
  "pipeline_spec": {
    "connection_name": "<YOUR_CONNECTION_NAME>",
    "object": [
      {
        "table": {
          "source_table": "tickets",
          "table_configuration": {
            "start_date": "2024-01-01T00:00:00Z",
            "max_records_per_batch": "500"
          }
        }
      },
      {
        "table": {
          "source_table": "satisfaction_ratings",
          "table_configuration": {
            "lookback_days": "30"
          }
        }
      },
      {
        "table": {
          "source_table": "agents"
        }
      }
    ]
  }
}
```

3. (Optional) Customize the source connector code if needed for special use cases.

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start Small**: Begin with a few tables, for example `groups` and `agents`, to check the connection before running `tickets`.
- **Use Incremental Sync**: Tables with a cursor read only changes after the first run.
- **Set `start_date`**: The default first read goes back about 10 years. Set `start_date` to limit the initial load.
- **Be careful with `conversations`**: It makes one request per ticket, so it is the heaviest table against your plan's per-minute API limit. Use a smaller `max_records_per_batch` if you hit limits.
- **Set Appropriate Schedules**: Balance data freshness against your Freshdesk API rate limit.

#### Troubleshooting

**Common Issues:**

- **HTTP 401 / 403**: The API key is wrong, or its owner lacks permission for the table. Check the key and the owner's role. Authentication errors are not retried.
- **HTTP 404 on the domain**: `domain` must be your `*.freshdesk.com` host, not a custom CNAME.
- **HTTP 429 or 5xx**: The connector retries up to 5 attempts in total, with exponential backoff and jitter, and honors a numeric `Retry-After` header. If the last attempt still fails, the run fails with an error naming the table. Rerun later or lower the load.
- **Connection errors and timeouts**: Retried the same way, up to 5 attempts.
- **Missing conversations for a ticket**: If a ticket's conversations return 404 (for example the ticket was deleted mid-run), that ticket is skipped and a warning is logged.
- **Empty `satisfaction_ratings`**: Check that the satisfaction survey feature is enabled on your plan.
- **Table option errors**: `max_records_per_batch` and `lookback_days` must be positive integers, and `start_date` must be an ISO-8601 timestamp.

## Limitations

- `time_entries` cannot be filtered by modification time, so it is read as a snapshot.
- `satisfaction_ratings` updates older than the lookback window can be missed.
- Deleted records are not removed from the destination.

## References

- [Freshdesk API v2 reference](https://developers.freshdesk.com/api/)
- [Tickets](https://developers.freshdesk.com/api/#tickets), [Conversations](https://developers.freshdesk.com/api/#conversations), [Time entries](https://developers.freshdesk.com/api/#time_entries), [Satisfaction ratings](https://developers.freshdesk.com/api/#satisfaction_ratings), [Contacts](https://developers.freshdesk.com/api/#contacts), [Companies](https://developers.freshdesk.com/api/#companies), [Agents](https://developers.freshdesk.com/api/#agents), [Groups](https://developers.freshdesk.com/api/#groups)
