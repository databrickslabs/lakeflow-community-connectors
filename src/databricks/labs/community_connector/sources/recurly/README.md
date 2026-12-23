# Lakeflow Recurly Community Connector

This documentation describes how to configure and use the **Recurly** Lakeflow community connector to ingest data from the Recurly REST API v3 (version `v2021-02-25`) into Databricks. The connector uses read-only requests.

## Prerequisites

- **Recurly site** with access to **Integrations > API Credentials** (an administrator can create keys).
- **Private API key** with read access to the objects you want to ingest.
- **Network access** from the environment running the connector to `https://v3.recurly.com` (US) or `https://v3.eu.recurly.com` (EU).
- A Databricks workspace where you can create a Unity Catalog connection and run Lakeflow ingestion pipelines.

## Setup

### Required Connection Parameters

| Parameter | Type | Required | Description | Example |
|---|---|---|---|---|
| `api_key` | string (secret) | Yes | Recurly private API key with read access. | `<your private API key>` |
| `region` | string | No | Recurly data center of your site: `us` (default, `https://v3.recurly.com`) or `eu` (`https://v3.eu.recurly.com`). | `eu` |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of table-specific options the connector accepts. This connector supports table-specific options, so this parameter is required and must be set to exactly: `start_date,max_records_per_batch` | `start_date,max_records_per_batch` |

### How to obtain the API key

1. Sign in to your Recurly site as an administrator.
2. Go to **Integrations > API Credentials**.
3. Create or copy a **private** API key. Use a key with read-only access if your plan allows it.
4. Note whether your site is hosted in the US or EU data center, and set `region` accordingly.

The key is sent as the HTTP Basic username with an empty password. Store it only as a secret in the connection.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `start_date,max_records_per_batch`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

The connector supports six objects. Use the exact lowercase names below as `source_table`.

| Table | Ingestion type | Primary key | Cursor field |
|---|---|---|---|
| `accounts` | `cdc` | `id` | `updated_at` |
| `subscriptions` | `cdc` | `id` | `updated_at` |
| `invoices` | `cdc` | `id` | `updated_at` |
| `transactions` | `cdc` | `id` | `updated_at` |
| `plans` | `cdc` | `id` | `updated_at` |
| `coupons` | `cdc` | `id` | `updated_at` |

**Incremental ingestion.** Each table is read incrementally by `updated_at`, in ascending order. Recurly lists are requested 200 records per page, bounded by a start time (the saved cursor, or `start_date` on the first read) and an end time fixed when the run starts, so a run never chases data that arrives while it is running. The lower bound is inclusive, so rows at the boundary are read again on the next run; because records are upserted on `id`, this does not create duplicates.

**Streaming and ordering.** Without `max_records_per_batch`, one `limit=1` request for the newest row in the window fixes the end offset, and rows then stream page by page without buffering the window. Rows newer than the start of the run wait for the next run; rows returned out of ascending `updated_at` order fail the read rather than risk skipping data.

**Deletes.** Recurly has no feed of hard-deleted records, so delete synchronization is not supported. Deactivated plans, closed accounts and expired coupons remain in the list with `state`, `deleted_at` or `expired_at` set, and arrive as ordinary updates.

**Special columns.**
- Nested objects such as addresses, billing info, line items, custom fields and shipping addresses are stored as JSON strings. Small reference objects (`account`, `plan`, `invoice`, `discount`) are structs.
- `hosted_login_token` on accounts is a secret and is not ingested.
- `accounts` and `transactions` contain personal data; apply the appropriate access controls to the destination tables.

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
| `scd_type` | No | `SCD_TYPE_1` (default) or `SCD_TYPE_2`. |
| `primary_keys` | No | List of columns to override the connector's default primary keys |
| `sequence_by` | No | Column used to order records for SCD Type 2 change tracking |
| `cluster_by` | No | List of columns to cluster the destination Delta table by (Liquid Clustering). Consumed by the pipeline; not forwarded to the source. |

### Special `table_configuration` options

These options are accepted by every table and must be listed in `externalOptionsAllowList`.

| Option | Required | Default | Description |
|---|---|---|---|
| `start_date` | No | none (full history) | ISO 8601 lower bound for the first read, for example `2024-01-01T00:00:00Z`. Ignored once the pipeline has saved progress. |
| `max_records_per_batch` | No | none (read everything up to the start of the run) | Positive integer. Soft cap on rows per microbatch. A batch is only cut where `updated_at` changes, so rows sharing the same `updated_at` are never split and a batch may exceed the cap. Invalid or non-positive values fail the read. |

## Data Type Mapping

| Recurly type | Databricks type |
|---|---|
| String, enum, UUID-like identifiers | `STRING` |
| ISO 8601 date-time (for example `created_at`, `updated_at`) | `TIMESTAMP` |
| Integer | `BIGINT` |
| Decimal amounts (such as totals and prices) | `DOUBLE` |
| Boolean | `BOOLEAN` |
| Nested objects and lists (addresses, billing info, line items, custom fields, ...) | `STRING` containing JSON |
| Small reference objects (`account`, `plan`, `invoice`, `discount`) | `STRUCT` |

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Add the tables to ingest, with optional table-specific options:

```json
{
  "pipeline_spec": {
    "connection_name": "recurly_connection",
    "object": [
      {
        "table": {
          "source_table": "accounts",
          "table_configuration": {
            "start_date": "2024-01-01T00:00:00Z"
          }
        }
      },
      {
        "table": {
          "source_table": "invoices",
          "table_configuration": {
            "max_records_per_batch": "50000"
          }
        }
      },
      { "table": { "source_table": "subscriptions" } },
      { "table": { "source_table": "transactions" } },
      { "table": { "source_table": "plans" } },
      { "table": { "source_table": "coupons" } }
    ]
  }
}
```

3. (Optional) Customize the source connector code if needed for special use cases.

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start small**: Begin with a subset of tables, or set `start_date`, to test your pipeline before loading full history.
- **Use incremental sync**: Subsequent runs only read records updated since the saved cursor.
- **Bound large backfills**: Use `max_records_per_batch` on large tables such as `transactions` and `invoices` to keep each microbatch manageable.
- **Set appropriate schedules**: Balance data freshness with Recurly API rate limits.

#### Troubleshooting

**Common Issues:**
- **HTTP 401 / 403**: The API key is wrong, revoked, or lacks read access. Create a new private key and update the connection. Authentication errors are not retried.
- **No data or wrong host**: Check that `region` matches the data center of your site (`us` or `eu`).
- **Unsupported region error**: `region` must be `us` or `eu`.
- **Option ignored or rejected**: Confirm `externalOptionsAllowList` is set to `start_date,max_records_per_batch` on the connection.
- **Rate limiting (HTTP 429) and server errors (5xx)**: The connector makes up to 5 attempts per request, waiting between attempts (honoring a numeric `Retry-After` header, otherwise exponential backoff, up to 120 seconds). Connection errors and timeouts are retried the same way. If it still fails, the run fails with an error; rerun later. Other 4xx errors fail immediately.

## References

- [Recurly API v3 reference](https://recurly.com/developers/api/v2021-02-25/index.html)
- [Recurly API keys](https://docs.recurly.com/docs/api-credentials)
