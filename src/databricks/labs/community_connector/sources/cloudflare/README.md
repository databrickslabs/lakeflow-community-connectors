# Lakeflow Cloudflare Community Connector

This documentation provides setup instructions and reference information for the Cloudflare source connector. The connector reads data from the Cloudflare API v4 and is read-only.

## Prerequisites

- A Cloudflare account with access to the accounts and zones you want to ingest.
- A Cloudflare API token with read access (see [How to obtain the API token](#how-to-obtain-the-api-token)).

## Setup

### Required Connection Parameters

| Parameter | Type | Required | Description | Example |
|---|---|---|---|---|
| `api_token` | string (secret) | Yes | Cloudflare API token, sent as a Bearer token. | `<your-api-token>` |
| `base_url` | string | No | Base URL of the Cloudflare API. Defaults to `https://api.cloudflare.com/client/v4`. | `https://api.cloudflare.com/client/v4` |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of table-specific options that may be passed to the connector. Set it to exactly: `start_date,window_seconds,max_records_per_batch,lookback_seconds` | `start_date,window_seconds,max_records_per_batch,lookback_seconds` |

### How to obtain the API token

1. Sign in to the Cloudflare dashboard and open **My Profile > API Tokens** (or **Manage Account > Account API Tokens**).
2. Click **Create Token** and choose **Create Custom Token**.
3. Grant the following read permissions:
   - **Account** > **Account Settings** > **Read**
   - **Account** > **Audit Logs** > **Read**
   - **Zone** > **Zone** > **Read**
   - **Zone** > **DNS** > **Read**
4. Under **Account Resources** and **Zone Resources**, include the accounts and zones to ingest.
5. Create the token and copy it. It is shown only once.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `start_date,window_seconds,max_records_per_batch,lookback_seconds`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

| Table | Primary key | Ingestion type | Cursor field |
|---|---|---|---|
| `accounts` | `id` | snapshot | n/a |
| `zones` | `id` | snapshot | n/a |
| `dns_records` | `id` | snapshot | n/a |
| `audit_logs` | `id` | append | `when` |

- `accounts`: accounts the token can access.
- `zones`: zones (domains) the token can access.
- `dns_records`: DNS records of every accessible zone. The connector adds `zone_id` and `zone_name` columns.
- `audit_logs`: audit events for every accessible account, read incrementally by time window using the `when` timestamp. The connector adds an `account_id` column. Events are not read past the time the run started; later events are picked up by the next run. Late-arriving events older than the stored cursor are only re-read when `lookback_seconds` is set. A batch reads at most 32 windows; the remaining windows are read by following batches, and empty windows still cost one request per account.

Snapshot tables are fully re-read on every run.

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

### Special `table_configuration` options (`audit_logs` only)

| Option | Required | Default | Description |
|---|---|---|---|
| `start_date` | No | oldest event | RFC3339 timestamp to start from on the first run. Ignored once a cursor is stored. |
| `window_seconds` | No | `86400` | Size of each time window in seconds (positive integer). Each window is read completely. |
| `max_records_per_batch` | No | unset | Positive integer. Stop reading further windows once at least this many rows were collected. Best effort: a batch ends on a window boundary, so it can exceed this value. |
| `lookback_seconds` | No | `0` | Non-negative integer. Re-read this many seconds before the stored cursor at the start of each batch to catch late-committed events. Re-read events are appended again, so enable it only if duplicates are acceptable. |

The `accounts`, `zones` and `dns_records` tables have no special options.

## Data Type Mapping

| Cloudflare type | Databricks type |
|---|---|
| string (IDs, names, enums) | `STRING` |
| timestamp (RFC3339) | `STRING` (kept as returned by the API) |
| boolean | `BOOLEAN` |
| integer (for example `ttl`, `priority`, `development_mode`) | `BIGINT` |
| array of strings | `ARRAY<STRING>` |
| small fixed objects (`account`, `owner`, `action`, `actor`, `resource`) | `STRUCT` |
| free-form objects | `STRING` containing JSON |

Free-form object columns stored as JSON strings: `accounts` (`settings`, `managed_by`, `legacy_flags`), `zones` (`meta`, `plan`, `tenant`, `tenant_unit`), `dns_records` (`meta`, `settings`, `data`) and `audit_logs` (`metadata`). In `audit_logs`, `newValue` and `oldValue` are also strings.

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Add the tables to ingest. Options for `audit_logs` go in `table_configuration`:

```json
{
  "pipeline_spec": {
    "connection_name": "...",
    "object": [
      { "table": { "source_table": "accounts" } },
      { "table": { "source_table": "zones" } },
      { "table": { "source_table": "dns_records" } },
      {
        "table": {
          "source_table": "audit_logs",
          "table_configuration": {
            "start_date": "2025-01-01T00:00:00Z",
            "window_seconds": "86400",
            "max_records_per_batch": "100000"
          }
        }
      }
    ]
  }
}
```

3. (Optional) Customize the source connector code if needed for special use cases.

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start Small**: Begin by syncing `accounts` and `zones` to test your pipeline.
- **Bound the audit log backfill**: Set `start_date` and `max_records_per_batch` for the first run on accounts with long audit history.
- **Set Appropriate Schedules**: Snapshot tables are fully re-read each run, and `dns_records` makes requests for every zone. Balance freshness against API usage.
- **Rate limits**: Cloudflare allows 1,200 API requests per 5 minutes per token.

#### Troubleshooting

**Common Issues:**
- **401/403 errors**: The token is invalid or lacks one of the read permissions or resource scopes listed above.
- **Rate limiting (429) or server errors (5xx)**: The connector retries these, and network errors, up to 5 attempts per request, honoring `Retry-After` when present and otherwise using exponential backoff. After that the run fails with an error.
- **Missing audit events**: Audit logs are read per account, so the token needs `Audit Logs: Read` on every account. Events are read only up to the run start time.
- **Invalid option errors**: `window_seconds` and `max_records_per_batch` must be positive integers; `start_date` must be an RFC3339 timestamp.

## References

- [Cloudflare API documentation](https://developers.cloudflare.com/api/)
- [Cloudflare API tokens](https://developers.cloudflare.com/fundamentals/api/get-started/create-token/)
- [Cloudflare audit logs](https://developers.cloudflare.com/fundamentals/account/account-security/review-audit-logs/)
