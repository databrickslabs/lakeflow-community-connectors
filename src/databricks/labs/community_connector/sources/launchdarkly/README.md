# Lakeflow LaunchDarkly Community Connector

This documentation provides setup instructions and reference information for the LaunchDarkly source connector. The connector reads from the LaunchDarkly REST API v2.

## Prerequisites

- A LaunchDarkly account.
- A personal or service access token with the built-in `Reader` role (read-only access is sufficient).
- Network access from Databricks to `https://app.launchdarkly.com`, or to your regional host (see `base_url` below).

## Setup

### Required Connection Parameters

To configure the connector, provide the following parameters in your connector options:

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `access_token` | string | Yes | LaunchDarkly access token with the `Reader` role. It is sent as-is in the `Authorization` header (no `Bearer` prefix). | `api-xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx` |
| `base_url` | string | No | API base URL. Defaults to `https://app.launchdarkly.com`. Use `https://app.launchdarkly.us` for federal accounts or `https://app.eu.launchdarkly.com` for EU accounts. | `https://app.eu.launchdarkly.com` |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of table-specific options that may be passed per table. This connector supports exactly: `window_seconds,start_timestamp,max_records_per_batch` | `window_seconds,start_timestamp,max_records_per_batch` |

`externalOptionsAllowList` is a required connection option for this connector. Set it to the full list above; all three options apply to the `audit_log` table.

### How to Obtain the Access Token

1. Sign in to LaunchDarkly and open **Organization settings** > **Authorization**.
2. Under **Access tokens**, select **Create token**.
3. Give the token a name and assign the built-in **Reader** role. Choose a service token if the pipeline should not depend on a specific person.
4. Create the token and copy it immediately. LaunchDarkly shows it only once.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `window_seconds,start_timestamp,max_records_per_batch`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

| Table | Ingestion type | Primary key | Cursor field |
|---|---|---|---|
| `projects` | Snapshot | `_id` | n/a |
| `environments` | Snapshot | `project_key`, `_id` | n/a |
| `flags` | Snapshot | `project_key`, `key` | n/a |
| `members` | Snapshot | `_id` | n/a |
| `audit_log` | Append | `_id` | `date` |

Table names are lowercase, exactly as shown.

- **Snapshot tables** (`projects`, `environments`, `flags`, `members`) are fully re-read on every run.
- **`environments` and `flags`** are read once per project, and each row carries a `project_key` column. If a project returns HTTP 403 or 404, it is logged and skipped. Any other error fails the read.
- **`flags`** includes archived flags (fetched in a second pass filtered to `state:archived`). Per-environment flag configuration (targeting, rules), experiments and the `stale` field are not ingested.
- **`environments`** does not include the secret `apiKey` and `mobileKey` fields.
- **`audit_log`** is incremental, using `date` (epoch milliseconds) as the cursor. Each run reads one time window and advances the cursor to the end of that window. Each read also re-queries one minute behind the cursor to catch entries committed late and skips ones already emitted (the offset carries their `_id` values); entries committed more than a minute late are missed. Reads never go past the time the connector instance started, so a run always terminates; newer entries are picked up by the next run.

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

### Special `table_configuration` options (`audit_log` only)

| Option | Required | Default | Description |
|---|---|---|---|
| `window_seconds` | No | `86400` | Size, in seconds, of the time window read per run. Must be a positive integer. Each run drains its whole window (the API returns newest entries first), so this value controls batch size. |
| `max_records_per_batch` | No | none | Opt-in, best-effort target for rows per batch. A window is never cut (that would drop rows); when a window returns more rows than this, the next windows of the same run are halved (down to one second), and they grow back (up to `window_seconds`) when batches are under half of it. A second with more rows than the cap is still returned whole. Must be a positive integer. Has no effect on the first call when neither a cursor nor `start_timestamp` exists. |
| `start_timestamp` | No | none | Inclusive start of the history to ingest, as epoch milliseconds or an ISO 8601 timestamp (`Z` or an offset; a timestamp without a timezone is treated as UTC). Used only for the first read. Without it, the first run reads all retained history up to the connector start time. |

All options must be listed in `externalOptionsAllowList` on the connection.

## Data Type Mapping

| LaunchDarkly (JSON) | Databricks type |
|---|---|
| string | `STRING` |
| integer, epoch-millisecond timestamp (for example `creationDate`, `date`) | `BIGINT` |
| boolean | `BOOLEAN` |
| array | `ARRAY<...>` |
| object with a fixed shape (for example `_access`, `member`, `target`) | `STRUCT<...>` |
| `_links` | `MAP<STRING, STRUCT<href: STRING, type: STRING>>` |
| polymorphic or dynamic-key JSON | `STRING` containing JSON |

Fields stored as JSON strings: `approvalSettings` and `resourceApprovalSettings` in `environments`, and `customProperties` and each variation's `value` in `flags`.

All timestamps are kept as epoch milliseconds (`BIGINT`); they are not converted to `TIMESTAMP`.

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Add the tables to ingest. `audit_log` accepts the extra options described above:

```json
{
  "pipeline_spec": {
    "connection_name": "launchdarkly_conn",
    "objects": [
      {"table": {"source_table": "projects"}},
      {"table": {"source_table": "environments"}},
      {"table": {"source_table": "flags"}},
      {"table": {"source_table": "members"}},
      {
        "table": {
          "source_table": "audit_log",
          "table_configuration": {
            "window_seconds": "604800",
            "start_timestamp": "2026-01-01T00:00:00Z"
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

- **Start Small**: Begin with `projects` and `members`, then add `flags` and `audit_log`.
- **Bound the audit log backfill**: For accounts with long history, set `start_timestamp` and a larger `window_seconds` to control how much is read initially. A very large window is drained in a single run.
- **Schedule regularly**: Each `audit_log` run reads at most one window, so schedule runs often enough to keep up with the window size.
- **Mind rate limits**: The connector retries connection errors, timeouts, HTTP 429 and 5xx responses up to 5 times with exponential backoff (honouring `Retry-After`). Other 4xx errors fail immediately. Snapshot tables make one request series per project, so large accounts take longer.

#### Troubleshooting

**Common Issues:**

- **HTTP 401/403 on every table**: The token is invalid or lacks the `Reader` role. Check that the token is passed without a `Bearer` prefix.
- **Unauthorized for your region**: Set `base_url` to the host for your instance (`https://app.launchdarkly.us` or `https://app.eu.launchdarkly.com`).
- **Missing projects in `environments` or `flags`**: Projects that return 403 or 404 are skipped with a warning in the pipeline logs; check the token's access to those projects.
- **`Table option ... must be epoch milliseconds or an ISO 8601 timestamp`**: Fix the `start_timestamp` value.
- **Table option ignored or rejected**: Confirm that `externalOptionsAllowList` on the connection is set to `window_seconds,start_timestamp,max_records_per_batch`.

## References

- [LaunchDarkly REST API documentation](https://launchdarkly.com/docs/api)
- [LaunchDarkly access tokens](https://launchdarkly.com/docs/home/account/api)
- [Audit log API](https://launchdarkly.com/docs/api/audit-log)
