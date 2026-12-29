# Lakeflow Calendly Community Connector

This documentation provides setup instructions and reference information for the Calendly source connector. The connector reads scheduling data from the Calendly API v2 (read-only).

## Prerequisites

- A Calendly account with a Personal Access Token.
- The token's user must be an **admin or owner** of the Calendly organization. Organization-wide listing is not available to regular users.

## Setup

### Required Connection Parameters

To configure the connector, provide the following parameters in your connector options:

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `api_key` | string (secret) | Yes | Calendly Personal Access Token, sent as a bearer token. | `eyJraWQiOi...` |
| `organization` | string | No | Organization URI. When omitted, the connector discovers it from the token's user (`GET /users/me`). | `https://api.calendly.com/organizations/XXXX` |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of the table-specific options the connection allows. Set it to exactly: `start_date,max_records_per_batch` | `start_date,max_records_per_batch` |

`externalOptionsAllowList` is a required connection option because this connector supports table-specific options. Use the list shown above.

### How to Obtain the Required Parameters

1. Sign in to Calendly as an organization admin or owner.
2. Go to **Integrations & apps** -> **API & Webhooks**.
3. Under **Personal access tokens**, generate a new token and copy it. Use it as `api_key`.
4. (Optional) To set `organization` explicitly, use the organization URI returned by Calendly (`https://api.calendly.com/organizations/<id>`). Otherwise leave it out.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `start_date,max_records_per_batch`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

| Table | Primary key | Ingestion type | Cursor field |
|---|---|---|---|
| `scheduled_events` | `uri` | `cdc` | `updated_at` |
| `event_invitees` | `uri` | `cdc` | `updated_at` (the invitee's own) |
| `event_types` | `uri` | `cdc` | `updated_at` |
| `organization_memberships` | `uri` | `snapshot` | none (full refresh each run) |

Table names are lowercase, exactly as shown.

Notes:
- `scheduled_events`, `event_invitees` and `event_types` are read incrementally. Calendly has no delete feed: cancellations appear as `status = canceled`, and removed event types are not reported as deletes.
- `organization_memberships` is re-read in full on every run. Memberships removed in Calendly disappear on the next snapshot.
- `id` (in `scheduled_events` and `event_invitees`) and `scheduled_event_id` (in `event_invitees`) are derived from the trailing part of the record URIs; the API does not return them.
- `scheduled_events.location.data` is stored as a JSON string.
- `event_invitees` requests the invitees of every scheduled event on each run (one request series per event) and keeps those whose own `updated_at` changed, because invitee changes are not documented to update the parent event. An event that returns 404 while its invitees are read is skipped and logged.

### How incremental reads work

Calendly has no server-side `updated_at` filter, and `scheduled_events` cannot be sorted by `updated_at`. Each run therefore scans the endpoint to the end once and filters on `updated_at` on the client: rows updated at or after the saved cursor are returned (rows equal to the cursor are read again, which upserts make harmless), and rows updated after the connector started are left for the next run. Because the scan cannot be cut short safely, the whole endpoint is drained and sorted first; the optional `max_records_per_batch` is applied afterwards, and deferred rows are served from memory by the next batch of the same run without another scan. Only changed rows are held in memory. Cost grows with history; set `start_date` to bound the scan. Every read returns both active and canceled records so status changes reach the destination.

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

### Source-specific `table_configuration` options

| Option | Tables | Default | Description |
|---|---|---|---|
| `start_date` | `scheduled_events`, `event_invitees` | none | ISO-8601 timestamp (`Z` or a numeric offset), sent to Calendly as `min_start_time`. Filters on the meeting start time, not `updated_at`: events starting before it are never read, even if they change later. |
| `max_records_per_batch` | `scheduled_events`, `event_invitees`, `event_types` | none | Optional soft cap on rows per batch, applied after the full drain and sort by `updated_at`. Batches are cut only where `updated_at` changes, so a batch can exceed the cap when rows share a value; the remaining rows are read by the next batch. Must be an integer >= 1. |

`organization_memberships` has no source-specific options.

## Data Type Mapping

| Calendly type | Databricks type |
|---|---|
| String (URIs, names, emails, enums) | `STRING` |
| ISO-8601 timestamp | `TIMESTAMP` |
| Boolean | `BOOLEAN` |
| Integer (counts, positions) | `BIGINT` |
| Decimal (`event_types.duration`, `event_invitees.payment.amount`) | `DOUBLE` |
| Object (for example `location`, `invitees_counter`, `tracking`, `payment`, `cancellation`, `profile`, `user`) | `STRUCT` |
| List of objects (for example `event_memberships`, `event_guests`, `questions_and_answers`, `locations`, `custom_questions`) | `ARRAY<STRUCT>` |
| List of integers (`event_types.duration_options`) | `ARRAY<BIGINT>` |

## How to Run

### Step 1: Clone/Copy the Source Connector Code

Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline

1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Add the source-specific options you need to each table's `table_configuration`:

```json
{
  "pipeline_spec": {
    "connection_name": "calendly_connection",
    "object": [
      {
        "table": {
          "source_table": "scheduled_events",
          "table_configuration": {
            "start_date": "2024-01-01T00:00:00Z"
          }
        }
      },
      {
        "table": {
          "source_table": "event_invitees",
          "table_configuration": {
            "start_date": "2024-01-01T00:00:00Z"
          }
        }
      },
      {
        "table": {
          "source_table": "event_types"
        }
      },
      {
        "table": {
          "source_table": "organization_memberships"
        }
      }
    ]
  }
}
```

3. (Optional) Customize the source connector code if needed for special use cases.

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start Small**: Begin by syncing a subset of objects to test your pipeline.
- **Bound the Scan**: Set `start_date` on `scheduled_events` and `event_invitees` so each run does not scan the full history.
- **Set Appropriate Schedules**: Balance data freshness against Calendly API rate limits.

#### Troubleshooting

**Common Issues:**

- **401 Unauthorized**: The token is invalid or revoked. Generate a new Personal Access Token and update `api_key`. The connector does not refresh tokens.
- **403 Forbidden or empty organization data**: The token's user is not an admin or owner of the organization.
- **Rate limiting (429) and server errors (5xx)**: Connection errors, timeouts, 429 and 5xx responses are retried with exponential backoff, up to 5 attempts per request in total (a numeric `Retry-After` header is honored). If all attempts fail the read fails. Other 4xx responses fail immediately.
- **Option rejected**: `start_date` must be an ISO-8601 timestamp and `max_records_per_batch` an integer >= 1. Make sure the option is listed in `externalOptionsAllowList`.

## References

- [Calendly Developer Portal](https://developer.calendly.com/)
- [Calendly API v2 reference](https://developer.calendly.com/api-docs)
