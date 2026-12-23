# Lakeflow DigitalOcean Community Connector

This documentation provides setup instructions and reference information for the DigitalOcean source connector. The connector reads from the DigitalOcean API v2 (`https://api.digitalocean.com`) and is read-only.

## Prerequisites

- A DigitalOcean account with access to the resources you want to ingest.
- A DigitalOcean personal access token with read access to Droplets, block storage (volumes), domains, projects and billing.
- Network access from the Databricks environment to `https://api.digitalocean.com`.

## Setup

### Required Connection Parameters

To configure the connector, provide the following parameters in your connector options:

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `api_token` | string | Yes | DigitalOcean personal access token with read scopes for droplets, block storage, domains, projects and billing. | `dop_v1_xxx...` |

This connector does not support any table-specific options, so `externalOptionsAllowList` does **not** need to be included as a connection parameter.

### Obtaining the Required Parameters

1. Sign in to the DigitalOcean control panel.
2. Go to **API** → **Tokens** and select **Generate New Token**.
3. Grant read access to the resources you want to ingest (Droplets, Block Storage/Volumes, Domains, Projects, and Billing for invoices). A read-only token is sufficient. A custom-scope token must include read scopes for each table you plan to ingest; a table whose scope is missing fails with an authorization error.
4. Copy the token immediately (it is shown only once) and store it securely. Use it as the `api_token` connection option.

The token is used as-is for every request. The connector does not refresh or rotate tokens, so replace the token in the connection if it is revoked or expires.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. No table-specific options exist for this connector, so leave `externalOptionsAllowList` out.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

The connector exposes a static list of tables. All of them are ingested as **snapshots**: each run reads the full current list from the API and replaces the destination content. There is no cursor field and no incremental reading, and deleted records are not detected separately (they simply no longer appear in the snapshot).

| Table | Source endpoint | Primary key | Ingestion type |
|---|---|---|---|
| `droplets` | `/v2/droplets` | `id` | snapshot |
| `volumes` | `/v2/volumes` | `id` | snapshot |
| `domains` | `/v2/domains` | `name` | snapshot |
| `projects` | `/v2/projects` | `id` | snapshot |
| `invoices` | `/v2/customers/my/invoices` | `invoice_uuid` | snapshot |

Notes:
- `droplets` contains nested columns: `image`, `size`, `networks` (with `v4` and `v6` address lists) and `region`.
- `volumes` contains a nested `region` column and `droplet_ids`, the droplets the volume is attached to.
- `invoices` returns finalized invoices only. The current-month invoice preview is not included because it is still changing.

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

There are no source-specific `table_configuration` options for this connector.

## Data Type Mapping

| DigitalOcean (JSON) | Databricks type |
|---|---|
| Integer identifiers and counts (e.g. droplet `id`, `memory`, `vcpus`, `disk`, `size_gigabytes`, `ttl`) | `LONG` |
| String (e.g. `name`, `status`, `slug`, volume and project `id`, `invoice_uuid`) | `STRING` |
| Monetary amounts and transfer values (`amount`, `price_monthly`, `price_hourly`, `transfer`) | `STRING` (kept as returned by the API) |
| Boolean (e.g. `locked`, `available`, `is_default`) | `BOOLEAN` |
| ISO 8601 timestamp (`created_at`, `updated_at`) | `TIMESTAMP` |
| Array of strings / integers (e.g. `tags`, `features`, `droplet_ids`) | `ARRAY<STRING>` / `ARRAY<LONG>` |
| Object (e.g. `image`, `size`, `networks`, `region`) | `STRUCT` |

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. List the tables to ingest. No source-specific table options are needed:
```json
{
  "pipeline_spec": {
      "connection_name": "<YOUR_CONNECTION_NAME>",
      "object": [
        {
            "table": {
                "source_table": "droplets"
            }
        },
        {
            "table": {
                "source_table": "volumes"
            }
        },
        {
            "table": {
                "source_table": "domains"
            }
        },
        {
            "table": {
                "source_table": "projects"
            }
        },
        {
            "table": {
                "source_table": "invoices"
            }
        }
      ]
  }
}
```
3. (Optional) Customize the source connector code if needed for special use cases.

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start Small**: Begin by syncing a subset of tables (for example `projects` and `domains`) to test your pipeline.
- **Set Appropriate Schedules**: Every run re-reads the full table, so choose a schedule that matches how quickly your infrastructure changes and keeps within DigitalOcean API rate limits.
- **Rate limits**: The connector reads 200 records per page. On HTTP 429, HTTP 5xx, connection errors and timeouts it retries up to 5 times (6 attempts in total) with exponential backoff, honoring the numeric `Retry-After` header when present, otherwise waiting until `ratelimit-reset` (capped at 60 seconds), otherwise jittered exponential backoff. Other errors fail immediately.

#### Troubleshooting

**Common Issues:**
- **401 Unauthorized**: The token is invalid, revoked or expired. The connector does not refresh tokens; generate a new one and update the connection.
- **403 Forbidden**: The token lacks the read scope for the requested table (for example billing for `invoices`).
- **429 Too Many Requests / persistent 5xx**: The request still fails after the 5 retries. Reduce the number of tables per run or the schedule frequency and run again.
- **Missing data**: Only resources visible to the token's account or team are returned.

## References

- [DigitalOcean API reference](https://docs.digitalocean.com/reference/api/)
- [How to create a personal access token](https://docs.digitalocean.com/reference/api/create-personal-access-token/)
