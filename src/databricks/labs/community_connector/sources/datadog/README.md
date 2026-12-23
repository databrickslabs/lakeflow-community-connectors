# Lakeflow Datadog Community Connector

This documentation provides setup instructions and reference information for the Datadog source connector. It ingests Datadog configuration objects (monitors, dashboards, incidents, service level objectives, users and Synthetic tests) into Databricks using the Datadog REST API (v1 and v2).

## Prerequisites

- A Datadog account with an **API key** and an **application key**.
- The application key must belong to a user or service account that has read permissions for the objects you ingest: `monitors_read`, `dashboards_read`, `incident_read`, `slos_read`, `user_access_read` and `synthetics_read`. Missing permissions cause HTTP 403 errors.
- Network access from Databricks to `https://api.<site>` for your Datadog site.
- `incidents` requires Datadog Incident Management, and `synthetics_tests` requires Synthetic Monitoring to be active (otherwise Datadog returns HTTP 404).

## Setup

### Required Connection Parameters

To configure the connector, provide the following parameters in your connection:

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `api_key` | string | Yes | Datadog API key, sent as the `DD-API-KEY` header. | `<your-api-key>` |
| `app_key` | string | Yes | Datadog application key, sent as the `DD-APPLICATION-KEY` header. | `<your-application-key>` |
| `site` | string | No | Datadog site. Defaults to `datadoghq.com`. Other values include `us3.datadoghq.com`, `us5.datadoghq.com`, `datadoghq.eu`, `ap1.datadoghq.com` and `ddog-gov.com`. | `datadoghq.eu` |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of table-specific options that may be passed per table. This connector supports table-specific options, so this connection option is required. Set it to exactly: `name,tags,monitor_tags,group_states,with_downtimes,filter_shared,filter_deleted,ids,query,tags_query,metrics_query,is_deleted,filter,filter_status,sort,sort_dir` | see left |

### How to obtain the required parameters

1. In Datadog, go to **Organization Settings → API Keys** and create (or copy) an API key.
2. Go to **Organization Settings → Application Keys** and create an application key. Create it as a user or service account that has the read permissions listed above. Scope the key to only those permissions if you use scoped application keys.
3. Note your Datadog site (the domain in your Datadog URL, for example `app.datadoghq.eu` means the site is `datadoghq.eu`). Leave `site` unset if you use `datadoghq.com`.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `name,tags,monitor_tags,group_states,with_downtimes,filter_shared,filter_deleted,ids,query,tags_query,metrics_query,is_deleted,filter,filter_status,sort,sort_dir`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

All objects are ingested as **snapshots**: the Datadog list endpoints have no modified-since filter, so every run reads all pages and replaces the table contents. There is no incremental cursor and no delete synchronization.

| Table | Primary key | Ingestion type | Table-specific options (all optional) |
|---|---|---|---|
| `monitors` | `id` | snapshot | `name`, `tags`, `monitor_tags`, `group_states`, `with_downtimes` |
| `dashboards` | `id` | snapshot | `filter_shared`, `filter_deleted` (not combinable) |
| `incidents` | `id` | snapshot | none |
| `service_level_objectives` | `id` | snapshot | `ids`, `query`, `tags_query`, `metrics_query`, `is_deleted` |
| `users` | `id` | snapshot | `filter`, `filter_status`, `sort`, `sort_dir` |
| `synthetics_tests` | `public_id` | snapshot | none |

Notes:
- `dashboards` returns dashboard summaries only (no widgets).
- Deleted dashboards and SLOs are not returned by default. Read them with `filter_deleted` = `true` (dashboards) or `is_deleted` = `true` (SLOs), typically as a separate table entry with a different `destination_table`.
- The incidents API is marked unstable by Datadog.
- Free-form objects are stored as JSON strings: `monitors.options`, `monitors.state`, `incidents.attributes.fields`, `incidents.relationships`, `users.relationships`, `service_level_objectives.sli_specification`, `synthetics_tests.config` and `synthetics_tests.options`.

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
| `scd_type` | No | `SCD_TYPE_1` (default) or `SCD_TYPE_2`. Applies to tables with CDC or SNAPSHOT ingestion mode. |
| `primary_keys` | No | List of columns to override the connector's default primary keys |
| `sequence_by` | No | Column used to order records for SCD Type 2 change tracking |
| `cluster_by` | No | List of columns to cluster the destination Delta table by (Liquid Clustering). Consumed by the pipeline; not forwarded to the source. |

### Source-specific `table_configuration` options

Each option is optional, is forwarded to Datadog as a filter, and must be listed in `externalOptionsAllowList`.

**`monitors`**

| Option | Description |
|---|---|
| `name` | Only monitors whose name matches this value. |
| `tags` | Comma-separated scope tags (for example `host:host0,env:prod`) the monitors must be scoped to. |
| `monitor_tags` | Comma-separated monitor tags (for example `team:db`) the monitors must carry. |
| `group_states` | Comma-separated group states to include (for example `alert,warn`). |
| `with_downtimes` | `true` to include downtimes matching each monitor. |

**`dashboards`** (the two options cannot be combined)

| Option | Description |
|---|---|
| `filter_shared` | `true` to return only shared dashboards. |
| `filter_deleted` | `true` to return only deleted dashboards. |

**`service_level_objectives`**

| Option | Description |
|---|---|
| `ids` | Comma-separated SLO IDs to return. |
| `query` | Free-text search on SLO name and description. |
| `tags_query` | Tag query to filter SLOs by tags. |
| `metrics_query` | Filter metric-based SLOs by the metrics in their query. |
| `is_deleted` | `true` to return deleted SLOs. |

**`users`**

| Option | Description |
|---|---|
| `filter` | Filter users by name or email substring. |
| `filter_status` | Filter by user status (for example `Active`, `Pending`, `Disabled`). |
| `sort` | Attribute to sort by (for example `name`, `email`, `status`). |
| `sort_dir` | Sort direction: `asc` or `desc`. |

`incidents` and `synthetics_tests` have no table-specific options.

## Data Type Mapping

| Datadog type | Databricks type |
|---|---|
| Integer / 64-bit ID | `LONG` |
| String | `STRING` |
| Boolean | `BOOLEAN` |
| Timestamp (ISO 8601 date-time) | `TIMESTAMP` |
| Array of strings | `ARRAY<STRING>` |
| Object with known fields (for example `creator`) | `STRUCT` |
| Free-form object (see list above) | `STRING` containing JSON |

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Add one `table` entry per object. Source-specific options go in `table_configuration`:

```json
{
  "pipeline_spec": {
    "connection_name": "<YOUR_CONNECTION_NAME>",
    "object": [
      {
        "table": {
          "source_table": "monitors",
          "table_configuration": {
            "tags": "env:prod",
            "with_downtimes": "true"
          }
        }
      },
      {
        "table": {
          "source_table": "dashboards",
          "destination_table": "deleted_dashboards",
          "table_configuration": {
            "filter_deleted": "true"
          }
        }
      },
      {
        "table": {
          "source_table": "users",
          "table_configuration": {
            "filter_status": "Active"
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

- **Start Small**: Begin by syncing a subset of objects (for example `monitors`) to test your pipeline.
- **Use Filters**: Table-specific options reduce the data read on each run, because every run is a full snapshot.
- **Set Appropriate Schedules**: Every run re-reads all pages, so schedule according to how often your configuration changes and your Datadog API rate limits.

#### Troubleshooting

**Common Issues:**
- **HTTP 401/403**: The API key or application key is invalid, or the application key's owner lacks the read permission for that table. Also confirm `site` matches your Datadog account's site.
- **HTTP 404 on `synthetics_tests` or `incidents`**: Synthetic Monitoring or Incident Management is not active for the account.
- **Options ignored or rejected**: Confirm `externalOptionsAllowList` on the connection contains the full list shown above.
- **Rate limiting (HTTP 429) and server errors (5xx)**: Connection errors, timeouts, HTTP 429 and 5xx responses are retried, for up to 5 attempts in total per request. The wait honors a numeric `Retry-After` or `X-RateLimit-Reset` header, otherwise uses exponential backoff with jitter. If all attempts fail, or any other 4xx error occurs, the run fails with the HTTP status and a short excerpt of the response.

## References

- [Datadog API reference](https://docs.datadoghq.com/api/latest/)
- [Monitors API](https://docs.datadoghq.com/api/latest/monitors/)
- [Dashboards API](https://docs.datadoghq.com/api/latest/dashboards/)
- [Incidents API](https://docs.datadoghq.com/api/latest/incidents/)
- [Service Level Objectives API](https://docs.datadoghq.com/api/latest/service-level-objectives/)
- [Users API](https://docs.datadoghq.com/api/latest/users/)
- [Synthetics API](https://docs.datadoghq.com/api/latest/synthetics/)
