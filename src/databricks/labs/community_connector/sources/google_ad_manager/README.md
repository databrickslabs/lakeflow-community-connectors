# Lakeflow Google Ad Manager Community Connector

This documentation provides setup instructions and reference information for the Google Ad Manager source connector. It reads from the [Google Ad Manager REST API v1](https://developers.google.com/ad-manager/api/beta) (`https://admanager.googleapis.com`). The connector is read-only.

## Prerequisites

- A Google Cloud project with the **Google Ad Manager API** enabled, and an **OAuth client** (client ID and secret) plus a **refresh token** obtained with the scope `https://www.googleapis.com/auth/admanager` (the report table creates and runs a report, which is a write call).
- In Ad Manager (Admin > Global settings > Network settings): enable **API access** and add the Google user that authorised the refresh token. Give that user a role and teams that can see the data you want. Rows outside the user's role or teams are not returned.
- For `delivery_report_daily`, the connector creates and runs a hidden report, so the user's role must be allowed to create reports.

## Setup

### Required Connection Parameters

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `network_code` | string | Yes | Numeric Ad Manager network code. Must contain digits only. | `123456` |
| `client_id` | string | Yes | Google OAuth client ID. | `123-abc.apps.googleusercontent.com` |
| `client_secret` | string (secret) | Yes | Google OAuth client secret. | |
| `refresh_token` | string (secret) | Yes | Long-lived OAuth refresh token for the Ad Manager user. | |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of table-specific options that may be passed per table. Set it to exactly the value below. | see below |

`externalOptionsAllowList` is required because this connector has table-specific options. Set it to:

`page_size,max_records_per_batch,start_timestamp,start_date,lookback_days,window_days`

### How to obtain the parameters

1. **Network code**: in Ad Manager, open Admin > Global settings > Network settings. The network code is shown there and appears in the Ad Manager URL.
2. **OAuth client and refresh token**: in Google Cloud, enable the Google Ad Manager API, create an OAuth client, and authorise it once as an Ad Manager user with the `https://www.googleapis.com/auth/admanager` scope to get a refresh token.
3. **Grant access**: in Ad Manager, enable API access under Admin > Global settings > Network settings, then add the authorising Google user to the network with a role and teams that can see the data.

The connector exchanges the refresh token for a short-lived access token at `https://oauth2.googleapis.com/token` and renews it before it expires. You never paste an access token.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `page_size,max_records_per_batch,start_timestamp,start_date,lookback_days,window_days`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

| Table | Ingestion type | Primary key | Cursor |
|---|---|---|---|
| `networks` | snapshot | `name` | none |
| `orders` | cdc | `name` | `updateTime` |
| `line_items` | cdc | `name` | `updateTime` |
| `ad_units` | cdc | `name` | `updateTime` |
| `placements` | cdc | `name` | `updateTime` |
| `companies` | cdc | `name` | `updateTime` |
| `delivery_report_daily` | cdc | `date`, `line_item_id` | `date` |

- `networks` is read in full on every run.
- `orders`, `line_items`, `ad_units`, `placements` and `companies` are read in ascending `updateTime` order. Each run resumes from the last `updateTime` seen. The connector stops at the time the run started, so it does not chase data that arrives during a run.
- `delivery_report_daily` is read one window of days at a time, up to yesterday (UTC). The current day is never read.
- No table reports hard deletes (none uses `cdc_with_deletes`). Orders, line items, ad units and placements are soft-deleted through `status` and `archived` and stay in the table with that value. Whether the list API returns archived rows by default is not documented, so verify this on your network. `companies` has no archive flag, so a deleted company is not detected. Run a full refresh periodically.

Special columns:
- Nested objects whose shape is not fully documented are stored as JSON text (`STRING`). Examples are `targeting`, `frequencyCaps`, `appliedLabels`, `customFieldValues`, `parentPath` and `adUnitSizes`.
- `delivery_report_daily` has the dimensions `DATE, ORDER_ID, ORDER_NAME, LINE_ITEM_ID, LINE_ITEM_NAME` and the metrics `AD_SERVER_IMPRESSIONS, AD_SERVER_CLICKS, AD_SERVER_CTR, AD_SERVER_ACTIVE_VIEW_VIEWABLE_IMPRESSIONS, AD_SERVER_REVENUE`. They map to the columns `date`, `order_id`, `order_name`, `line_item_id`, `line_item_name`, `ad_server_impressions`, `ad_server_clicks`, `ad_server_ctr`, `ad_server_active_view_viewable_impressions` and `ad_server_revenue`. `ad_server_revenue` is the integer the report API returns for the money metric. Its unit has not been verified against a live network.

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
| `scd_type` | No | `SCD_TYPE_1` (default) or `SCD_TYPE_2`. Only applicable to tables with CDC or SNAPSHOT ingestion mode. |
| `primary_keys` | No | List of columns to override the connector's default primary keys |
| `sequence_by` | No | Column used to order records for SCD Type 2 change tracking |
| `cluster_by` | No | List of columns to cluster the destination Delta table by (Liquid Clustering). Consumed by the pipeline; not forwarded to the source. |

### Special `table_configuration` options

For `orders`, `line_items`, `ad_units`, `placements` and `companies`:

| Option | Default | Description |
|---|---|---|
| `page_size` | `1000` | API page size, an integer from 1 to 1000. |
| `max_records_per_batch` | `10000` | Integer, at least 1. Soft cap on rows per batch, counted in records. For the list tables, whole pages are read and the batch ends where `updateTime` changes, so rows that share a timestamp are never split. For `delivery_report_daily`, the batch ends at a day boundary, so a day is never split. The remainder is read in the next batch. |
| `start_timestamp` | none | RFC 3339 timestamp (`Z` or an offset; no offset means UTC). Used only on the first run. Without it the first run reads all history. |

For `delivery_report_daily`:

| Option | Default | Description |
|---|---|---|
| `start_date` | 30 days before yesterday (UTC) | First day to read, `YYYY-MM-DD`. Used only on the first run. |
| `window_days` | `31` | Integer, at least 1. Days read per batch. `max_records_per_batch` can shorten a window at a day boundary. |
| `lookback_days` | `3` | Integer, at least 0. Days re-read before the stored cursor on the first batch of a run, to pick up restated numbers. Rows are upserted on the key. `0` disables it. |

A malformed or out-of-range option value fails the read with an error that names the option. `networks` has no options.

## Data Type Mapping

| Ad Manager type | Databricks type |
|---|---|
| string, enum, resource name | `STRING` |
| boolean | `BOOLEAN` |
| int32 / int64 (the API returns int64 as a string) | `LONG` |
| double | `DOUBLE` |
| timestamp (RFC 3339) | `TIMESTAMP` |
| report date | `DATE` |
| list of strings | `ARRAY<STRING>` |
| Money (`currencyCode`, `units`, `nanos`) | `STRUCT` (in `line_items`: `rate`, `valueCpm`, `budget`) |
| `stats`, `discount`, `dealInfo` on `line_items` | `STRUCT` |
| other nested objects | `STRING` containing JSON text |

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Add the tables to ingest and any table options:

```json
{
  "pipeline_spec": {
    "connection_name": "<YOUR_CONNECTION_NAME>",
    "object": [
      {
        "table": {
          "source_table": "orders",
          "table_configuration": {
            "page_size": "1000",
            "start_timestamp": "2024-01-01T00:00:00Z"
          }
        }
      },
      {
        "table": {
          "source_table": "delivery_report_daily",
          "table_configuration": {
            "start_date": "2024-01-01",
            "window_days": "7",
            "lookback_days": "3"
          }
        }
      },
      {
        "table": {
          "source_table": "networks"
        }
      }
    ]
  }
}
```

3. (Optional) Customize the source connector code if needed for special use cases.

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start small**: begin with `networks` and one list table, then add `line_items` and `delivery_report_daily`.
- **Use incremental sync**: the list tables resume from `updateTime`, which reduces API calls.
- **Report windows**: each `delivery_report_daily` batch creates and runs a report. Reduce `window_days` if reports are slow or you hit limits. A report that does not finish within 30 minutes fails the read.
- **Quotas**: Ad Manager API quotas are not documented. Reduce `window_days` or `page_size` if you hit limits.
- Each window of `delivery_report_daily` creates one hidden report (sorted by date), which the connector does not delete; they are hidden from the Ad Manager UI. Report rows are read page by page, and a capped window is continued from the same report within one run (a new run starts a new report).

#### Troubleshooting

**Common Issues:**
- **Authentication failed**: the client ID, secret or refresh token is invalid or revoked, or the user is not added to the network with API access. The error shows only the HTTP status and Google's error code.
- **Missing rows**: the user's role or teams do not cover those rows.
- **`delivery_report_daily` fails with a permission error**: the user's role cannot create reports.
- **Retries and rate limits**: connection errors, timeouts and HTTP 429, 500, 502, 503 and 504 are retried, 5 attempts in total per request. The wait is the numeric `Retry-After` header when present (capped at 60 s), otherwise exponential backoff with jitter. An HTTP 401 refreshes the token once and retries without using the retry budget. Any other 4xx fails immediately with the status, endpoint and a truncated response body.
- **Unsorted list**: if the API returns a list that is not sorted ascending by `updateTime`, or a record without `updateTime`, or report rows are not sorted by date, the read fails rather than risk skipping data. Rows that share the stored `updateTime` and appear after a batch was read are picked up on the next read.
- **Unverified against a live network**: the `orderBy`, `filter` (`updateTime >= "..."`) and report request shapes follow the API reference and have not been checked against a live network yet.

## References

- [Google Ad Manager API (beta) documentation](https://developers.google.com/ad-manager/api/beta)
