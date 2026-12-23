# Lakeflow Chargebee Community Connector

This documentation provides setup instructions and reference information for the Chargebee source connector. The connector reads from the Chargebee Billing API (v2) and is read-only.

## Prerequisites

- A Chargebee account (site) with access to the Billing API.
- A Chargebee API key. A read-only key is sufficient.
- For `item_prices`: the site must use Product Catalog 2.0. On Product Catalog 1.0 sites the connector logs a warning and returns no rows for this table.

## Setup

### Required Connection Parameters

To configure the connector, provide the following parameters in your connector options:

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `site` | string | Yes | Chargebee site sub-domain (for `acme.chargebee.com`, use `acme`). | `acme` |
| `site_api_key` | string | Yes | Chargebee API key. Sent as the HTTP Basic username. | `live_xxxxxxxx` |
| `start_date` | string | No | ISO-8601 timestamp. Records updated before it are not read on the initial sync. If omitted, the sync starts at the oldest record. | `2024-01-01T00:00:00Z` |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of the table-specific options this connector accepts. Set it to exactly: `window_seconds,max_records_per_batch,lookback_seconds` | `window_seconds,max_records_per_batch,lookback_seconds` |

`externalOptionsAllowList` is required because the connector supports table-specific options. Use the full list shown above.

### How to obtain the required parameters

1. Sign in to your Chargebee site.
2. Go to **Settings > Configure Chargebee > API Keys and Webhooks > API Keys**.
3. Click **Add API Key**, choose **Read-Only Key**, and give it a name.
4. Copy the key and use it as `site_api_key`. Your site name is the first part of your Chargebee URL (`<site>.chargebee.com`).

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `window_seconds,max_records_per_batch,lookback_seconds`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

The connector supports the following tables. Use these exact lowercase names as `source_table`.

| Table | Primary key | Cursor field | Ingestion type |
|---|---|---|---|
| `customers` | `id` | `updated_at` | `cdc_with_deletes` |
| `subscriptions` | `id` | `updated_at` | `cdc_with_deletes` |
| `invoices` | `id` | `updated_at` | `cdc_with_deletes` |
| `transactions` | `id` | `updated_at` | `cdc_with_deletes` |
| `credit_notes` | `id` | `updated_at` | `cdc_with_deletes` |
| `item_prices` | `id` | `updated_at` | `cdc` |

**Incremental strategy.** Each table is read in bounded time windows using Chargebee's `updated_at[after]` and `updated_at[before]` filters. Each window is read completely and the stored offset moves to the end of that window. Reads are capped at the time the connector starts, so a run never chases data written during the run. On the first read of a table, the starting point is `start_date` if set, otherwise the oldest record in the table. The first read of each run also looks back a few seconds (`lookback_seconds`) to avoid missing records written at a window boundary.

**Deletes.** For `customers`, `subscriptions`, `invoices`, `transactions` and `credit_notes`, deleted records are found by querying with `include_deleted=true` and keeping rows where `deleted` is `true`. `item_prices` does not support delete synchronization.

**Special columns.**
- Free-form JSON fields (`meta_data` and `exemption_details` and `tax_providers_fields` on customers, `metadata` on item prices, and similar fields on other tables) are stored as JSON strings.
- Monetary amounts are integers in the currency's smallest unit (for example, cents), as returned by Chargebee. `*_in_decimal` columns are strings.
- Timestamps are returned as Unix epoch seconds in `long` columns.
- `credit_notes` is ordered by `date` when reading, because Chargebee cannot sort credit notes by `updated_at`. Filtering still uses `updated_at`.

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

Special `table_configuration` options (all optional, apply to every table):

| Option | Default | Description |
|---|---|---|
| `window_seconds` | `86400` | Size in seconds of each `updated_at` window. Must be a positive integer. |
| `max_records_per_batch` | `10000` | Once this many records have been read in a run, no further windows are started. Windows are always read completely, so no rows are dropped, and a batch can exceed this number. Must be a positive integer. |
| `lookback_seconds` | `5` | Seconds subtracted from the saved cursor on the first read of each table in a run. Must not be negative. |

## Data Type Mapping

| Chargebee type | Databricks type |
|---|---|
| string, enum, ID | `STRING` |
| integer, timestamp (epoch seconds), amount in minor units | `BIGINT` |
| decimal number (for example `tax_rate`, `exchange_rate`) | `DOUBLE` |
| boolean | `BOOLEAN` |
| nested object (for example `billing_address`) | `STRUCT` |
| list of objects (for example `line_items`, `contacts`, `custom_fields`) | `ARRAY<STRUCT>` |
| free-form JSON (for example `meta_data`) | `STRING` (JSON text) |

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Add the tables to ingest. Table options are optional:

```json
{
  "pipeline_spec": {
    "connection_name": "my_chargebee_connection",
    "object": [
      {
        "table": {
          "source_table": "customers",
          "table_configuration": {
            "window_seconds": "86400",
            "max_records_per_batch": "10000",
            "lookback_seconds": "5"
          }
        }
      },
      {
        "table": {
          "source_table": "invoices"
        }
      },
      {
        "table": {
          "source_table": "item_prices"
        }
      }
    ]
  }
}
```
3. (Optional) Customize the source connector code if needed for special use cases.

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start Small**: Begin by syncing a subset of tables to test your pipeline.
- **Use `start_date`**: For large sites, set `start_date` to limit the initial backfill.
- **Tune windows**: Use a smaller `window_seconds` on very busy sites to keep each request set small; use a larger one on quiet sites to reduce calls.
- **Set Appropriate Schedules**: Balance data freshness with Chargebee API rate limits.

#### Troubleshooting

**Common Issues:**
- **401 / authentication errors**: Check `site` and `site_api_key`. Authentication errors are not retried and fail the run.
- **Rate limiting (429) or server errors (5xx)**: The connector retries up to 5 times with backoff, honoring `Retry-After` when provided. If it still fails, the run fails with an error. Reduce schedule frequency or reread later.
- **`item_prices` returns no rows**: The site is probably on Product Catalog 1.0.
- **Invalid option errors**: `window_seconds` and `max_records_per_batch` must be positive integers, and `lookback_seconds` must be non-negative. Also check that `externalOptionsAllowList` is set.
- **Invalid `start_date`**: Use an ISO-8601 timestamp such as `2024-01-01T00:00:00Z`.

## References

- [Chargebee API reference](https://apidocs.chargebee.com/docs/api)
- [Chargebee API keys](https://www.chargebee.com/docs/billing/2.0/site-configuration/api_keys)
