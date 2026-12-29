# Lakeflow Snapchat Ads Community Connector

This documentation provides setup instructions and reference information for the Snapchat Ads (Snap Marketing API) source connector.

## Prerequisites

- A Snapchat Business account with access to at least one Organization and Ad Account.
- A Snapchat Marketing API OAuth app (client ID and client secret).
- A refresh token granted for the `snapchat-marketing-api` scope by a user who can see the Organizations and Ad Accounts you want to ingest.

## Setup

### Required Connection Parameters

Provide the following parameters in your connector options:

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `client_id` | string | Yes | OAuth client ID of the Snapchat Marketing API app. | `12345678-abcd-...` |
| `client_secret` | string (secret) | Yes | OAuth client secret of the Snapchat Marketing API app. | `********` |
| `refresh_token` | string (secret) | Yes | OAuth refresh token granted for the `snapchat-marketing-api` scope. | `********` |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of table-specific options the connection allows. Must be set to exactly the value below. | see below |

The connector exchanges the refresh token for an access token automatically, and requests a new access token if the API rejects the current one. You never paste an access token.

`externalOptionsAllowList` is a required connection option. Set it to the full list of supported table-specific options:

`limit,max_records_per_batch,start_date,lookback_days,swipe_up_attribution_window,view_attribution_window,action_report_time`

### How to Obtain the Required Parameters

1. Sign in to [Snap Business Manager](https://business.snapchat.com/), open your Organization, and go to **Business Details** > **OAuth Apps**.
2. Create an OAuth app. Add a redirect URI that you control, because it is used once to capture the authorization code. Copy the **Client ID** and **Client Secret**.
3. Open the authorization URL for the app with scope `snapchat-marketing-api`, sign in as a user with access to the Organization and Ad Accounts, and approve access. Snapchat redirects to your redirect URI with a `code` parameter.
4. Exchange the code at `https://accounts.snapchat.com/login/oauth2/access_token` (`grant_type=authorization_code`) to receive an access token and a **refresh token**. Store the refresh token securely.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `limit,max_records_per_batch,start_date,lookback_days,swipe_up_attribution_window,view_attribution_window,action_report_time`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

All table names are lowercase, exactly as shown.

| Table | Ingestion type | Primary key | Cursor field |
|---|---|---|---|
| `organizations` | snapshot | `id` | n/a |
| `ad_accounts` | snapshot | `id` | n/a |
| `campaigns` | cdc | `id` | `updated_at` |
| `ad_squads` | cdc | `id` | `updated_at` |
| `ads` | cdc | `id` | `updated_at` |
| `creatives` | cdc | `id` | `updated_at` |
| `campaign_stats_daily` | cdc | `id`, `start_time` | `start_time` |
| `ad_stats_daily` | cdc | `id`, `start_time` | `start_time` |

- **organizations**: the Organizations the authorizing user belongs to. Fully re-read on every run.
- **ad_accounts**: Ad Accounts of every accessible Organization. Fully re-read on every run.
- **campaigns, ad_squads, ads, creatives**: read for every accessible Ad Account. The API has no "updated since" filter, so each run lists all entities and keeps only those whose `updated_at` is newer than the stored cursor. Rows are returned oldest-update first, and the cursor is the latest `updated_at` read. Deletions are not detected.
- **campaign_stats_daily, ad_stats_daily**: daily metrics (`granularity` = `DAY`) per campaign or per ad. Each row is one entity for one day, identified by `id` and `start_time`. Days are cut at midnight in each Ad Account's own timezone, and the connector never requests days after today in that timezone. On the first run it reads from `start_date`, or the last 30 days if `start_date` is not set. On later runs it re-reads a trailing window (default 28 days) before the previous run's date, so late-arriving corrections are picked up and existing rows are updated. A run that has already read up to the current date returns nothing until the next day.

Special columns:
- Nested objects (for example `targeting`, `placement_v2`, `measurement_spec`, `regulations`, and the `*_properties` columns of `creatives`) are stored as JSON strings with sorted keys.
- Stats tables contain `finalized_data_end_time` and `conversion_data_processed_end_time`, which show how far the data is final. Monetary metrics such as `spend` and `conversion_purchases_value` are in micro-units of the account currency, as returned by Snapchat.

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

All of these must be listed in `externalOptionsAllowList`.

| Option | Applies to | Required | Description |
|---|---|---|---|
| `limit` | all tables | No | Page size for list requests. Positive integer. Default `500`. |
| `max_records_per_batch` | `campaigns`, `ad_squads`, `ads`, `creatives`, `campaign_stats_daily`, `ad_stats_daily` | No | Caps rows per batch. Off by default. The cut never splits rows sharing the same `updated_at` (entity tables) or the same day (stats tables), so a batch can exceed the cap; remaining rows are read in the next batch. |
| `start_date` | stats tables | No | First day to read on the initial run, `YYYY-MM-DD`. Default: 30 days before the run. |
| `lookback_days` | stats tables | No | Days re-read before the previous run's date on incremental runs. Positive integer. Default `28`. |
| `swipe_up_attribution_window` | stats tables | No | Passed to Snapchat as-is (for example `1_DAY`, `7_DAY`, `28_DAY`). |
| `view_attribution_window` | stats tables | No | Passed to Snapchat as-is (for example `1_HOUR`, `1_DAY`, `7_DAY`). |
| `action_report_time` | stats tables | No | Passed to Snapchat as-is (`conversion` or `impression`). |

Invalid values (non-integer or non-positive numbers, a malformed `start_date`) fail the run with an explicit error.

## Data Type Mapping

| Snapchat Ads type | Databricks type |
|---|---|
| ID, name and enum strings | `STRING` |
| ISO 8601 timestamps (`created_at`, `updated_at`, `start_time`, `end_time`, ...) | `TIMESTAMP` |
| Budgets and caps in micro-units (`daily_budget_micro`, `bid_micro`, ...) | `BIGINT` |
| Booleans (`test`, `auto_bid`, `shareable`, ...) | `BOOLEAN` |
| Arrays of strings (`roles`, `delivery_status`, `funding_source_ids`, `review_status_reasons`) | `ARRAY<STRING>` |
| Nested objects (`targeting`, `placement_v2`, `regulations`, `*_properties`, ...) | `STRING` (JSON) |
| Stats counters (`impressions`, `swipes`, `spend`, `video_views`, conversions, ...) | `BIGINT` |
| `frequency` | `DOUBLE` |

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Use per-table options as needed:

```json
{
  "pipeline_spec": {
    "connection_name": "<YOUR_CONNECTION_NAME>",
    "object": [
      {
        "table": {
          "source_table": "campaigns",
          "table_configuration": {
            "max_records_per_batch": "10000"
          }
        }
      },
      {
        "table": {
          "source_table": "campaign_stats_daily",
          "table_configuration": {
            "start_date": "2025-01-01",
            "lookback_days": "28",
            "swipe_up_attribution_window": "28_DAY",
            "view_attribution_window": "1_DAY"
          }
        }
      },
      {
        "table": {
          "source_table": "ad_accounts"
        }
      }
    ]
  }
}
```
3. (Optional) Customize the source connector code if needed for special use cases.

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start Small**: Begin by syncing a few tables (for example `organizations`, `ad_accounts`, `campaigns`) before the stats tables.
- **Use Incremental Sync**: Entity tables only emit changed rows; stats tables re-read only the lookback window.
- **Set Appropriate Schedules**: Daily is usually enough for stats tables.
- **Mind API volume**: Stats tables make one request per campaign or ad per 31-day window. Use `start_date` to limit the initial backfill for large accounts. Entity tables list every entity on each run, because the API cannot filter by update time.
- Transient failures (HTTP 429, HTTP 5xx, connection errors and timeouts) are retried up to 5 times with exponential backoff, honoring `Retry-After` when present. Other HTTP errors fail immediately.

#### Troubleshooting

**Common Issues:**
- **Authentication errors (401/403)**: Check `client_id`, `client_secret` and `refresh_token`. A 401 on an API call triggers one token refresh and one replay; if the token endpoint rejects the refresh token, regenerate it.
- **Missing data**: Only Organizations and Ad Accounts visible to the user who authorized the refresh token are ingested.
- **Stats errors about timezone**: Stats windows depend on the Ad Account's `timezone`; the run fails if an account has none.
- **Rate limiting**: Lower the number of tables per run or increase the schedule interval.
- **Option ignored or rejected**: Make sure the option name appears in `externalOptionsAllowList`.

## References

- [Snap Marketing API documentation](https://developers.snap.com/api/marketing-api/Ads-API/introduction)
- [Snap Marketing API authentication](https://developers.snap.com/api/marketing-api/Ads-API/authentication)
- [Snap Marketing API measurement (stats)](https://developers.snap.com/api/marketing-api/Ads-API/measurement)
