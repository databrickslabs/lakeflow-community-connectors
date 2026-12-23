# Lakeflow Amazon Ads Community Connector

This documentation provides setup instructions and reference information for the Amazon Ads source connector. The connector ingests Sponsored Products advertising data from the Amazon Ads API into Databricks.

## Prerequisites

- An Amazon Ads account (seller or vendor) with at least one advertising profile.
- An Amazon Ads API application registered with Login with Amazon (LWA) and approved for Amazon Ads API access. You need its **client ID** and **client secret**.
- An LWA **refresh token** authorized for the Amazon Ads API (`advertising::campaign_management` scope), issued by an account that can view the profiles you want to read.
- Network access from your Databricks environment to the Amazon Ads API host for your region (and to `https://api.amazon.com` for token refresh).
- A Databricks workspace where you can create a Unity Catalog connection and run a Lakeflow pipeline.

## Setup

### Required Connection Parameters

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `client_id` | string | Yes | LWA client ID of your Amazon Ads API application. | `amzn1.application-oa2-client.xxxx` |
| `client_secret` | string | Yes | LWA client secret of your application. | `amzn1.oa2-cs.v1.xxxx` |
| `refresh_token` | string | Yes | LWA refresh token authorized for the Amazon Ads API. | `Atzr\|IwEBI...` |
| `region` | string | No | Amazon Ads API region: `NA` (default), `EU` or `FE`. Only profiles in the selected region are returned. | `EU` |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of table-specific option names that may be passed to the connector. This connector supports table-specific options, so this parameter is required. | see below |

The full list of supported table-specific options for `externalOptionsAllowList` is:

`profile_ids,marketplace_ids,start_date,look_back_window,window_days,report_chunk_days,max_records_per_batch,poll_interval_seconds,report_timeout_seconds`

The connector exchanges the refresh token for short-lived access tokens automatically and renews them as needed.

### Obtaining the Required Parameters

1. Sign in to the Amazon Ads console and apply for API access if you have not already done so.
2. Create (or reuse) a Login with Amazon security profile / Amazon Ads API application. Copy its **client ID** and **client secret**.
3. Authorize the application for the `advertising::campaign_management` scope and complete the authorization-code grant, following Amazon's "generate API tokens" guide. Copy the resulting **refresh token**. This is a one-time step done outside the connector.
4. Choose the `region` that matches where your advertising accounts live: `NA` (North America), `EU` (Europe) or `FE` (Far East). Use one connection per region.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:

1. Follow the **Lakeflow Community Connector** UI flow from the **Add Data** page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `profile_ids,marketplace_ids,start_date,look_back_window,window_days,report_chunk_days,max_records_per_batch,poll_interval_seconds,report_timeout_seconds`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

The connector exposes a static list of tables. Table names are case-sensitive and must be used exactly as shown.

| Table | Description | Primary keys | Ingestion mode |
|---|---|---|---|
| `profiles` | Advertising profiles (one per marketplace/account) visible to the credentials. | `profileId` | Snapshot |
| `sp_campaigns` | Sponsored Products campaigns, including enabled, paused and archived. | `profileId`, `campaignId` | Snapshot |
| `sp_ad_groups` | Sponsored Products ad groups, including enabled, paused and archived. | `profileId`, `adGroupId` | Snapshot |
| `sp_keywords` | Sponsored Products keywords, including enabled, paused and archived. | `profileId`, `keywordId` | Snapshot |
| `sp_campaigns_report_daily` | Daily campaign performance report (impressions, clicks, cost, sales, purchases, units sold across 1/7/14/30-day attribution windows). | `profileId`, `date`, `campaignId` | Incremental (cursor `date`) |

Notes:

- **Snapshot tables** (`profiles`, `sp_campaigns`, `sp_ad_groups`, `sp_keywords`) are fully re-read on every run. Records are iterated across all profiles in the selected region (after any `profile_ids` / `marketplace_ids` filter). The `profileId` column is added to the campaign, ad group and keyword records so they can be tied to a profile.
- **`sp_campaigns_report_daily`** is read incrementally by report date. The connector requests an asynchronous Amazon Ads report per profile, waits for it to complete, and downloads the rows. The current day is excluded because its data is partial, so the latest ingested date is yesterday (UTC). Report dates follow each profile's timezone, so for profiles west of UTC yesterday (UTC) can still be partial; keep `look_back_window` above `0` so those days are re-read on the next run. On each run the connector re-reads a look-back window of recent days (default 3) to pick up late attribution updates; rows are upserted by primary key. Amazon only retains about 60 days of report history, so earlier start dates are clamped to the last 60 days. A saved cursor older than that (for example after a long pause) is also moved forward, with a warning in the logs, and the skipped days are not ingested. If `profile_ids` / `marketplace_ids` match no profile the read fails instead of advancing the cursor. A profile added later (or newly matched by the filters) only gets data from the current cursor onward; run a full refresh to load its history.
- Some profiles may not support ad groups; the read of `sp_ad_groups` fails for such a profile (any HTTP status of 400 or above raises). Exclude it with `profile_ids` or `marketplace_ids`.
- Dates in report rows (`date`) and entity timestamps are returned as strings. Report monetary and attributed-sales columns are doubles; counts are longs.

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

All of these are optional and must be listed in `externalOptionsAllowList`.

| Option | Applies to | Description | Default |
|---|---|---|---|
| `profile_ids` | all tables | Comma-separated profile IDs to include. | all profiles in the region |
| `marketplace_ids` | all tables | Comma-separated marketplace IDs (for example `ATVPDKIKX0DER`) to include. If both `profile_ids` and `marketplace_ids` are set, a profile matching either is included. | all profiles in the region |
| `start_date` | `sp_campaigns_report_daily` | First report date to ingest on the initial run, `YYYY-MM-DD`. Limited to the last 60 days. | yesterday |
| `look_back_window` | `sp_campaigns_report_daily` | Number of days re-read before the saved cursor at the start of each run. | `3` |
| `window_days` | `sp_campaigns_report_daily` | Number of days requested per microbatch. Larger values mean fewer microbatches to catch up. The size of each report and its generation time depend on `report_chunk_days`, not on this option. | `30` |
| `poll_interval_seconds` | `sp_campaigns_report_daily` | Seconds between report status checks. | `30` |
| `report_timeout_seconds` | `sp_campaigns_report_daily` | Maximum seconds to wait for a report to complete before failing. | `3600` |
| `report_chunk_days` | `sp_campaigns_report_daily` | Days per report request; a batch is built from chunks. | `7` |
| `max_records_per_batch` | `sp_campaigns_report_daily` | Soft cap on rows per batch: no further chunk is requested once the cap is reached, so a batch can exceed it by up to one chunk; the cursor stops at the last chunk read. | `100000` |

## Data Type Mapping

| Amazon Ads type | Databricks type |
|---|---|
| Profile IDs, counts (impressions, clicks, purchases, units sold) | `BIGINT` |
| IDs of campaigns, ad groups, keywords, portfolios; names; states; enum values | `STRING` |
| Dates and timestamps (`date`, `startDate`, `creationDateTime`, ...) | `STRING` |
| Money and sales amounts, bids, budgets | `DOUBLE` |
| Booleans (for example `validPaymentMethod`) | `BOOLEAN` |
| Objects (`accountInfo`, `budget`, `dynamicBidding`, `extendedData`) | `STRUCT` |
| Lists (`placementBidding`, `servingStatusDetails`) | `ARRAY` |
| Key/value maps (`tags`) | `MAP<STRING, STRING>` |

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Add the tables to ingest and, if needed, the table-specific options:

```json
{
  "pipeline_spec": {
    "connection_name": "<YOUR_CONNECTION_NAME>",
    "object": [
      {
        "table": {
          "source_table": "profiles"
        }
      },
      {
        "table": {
          "source_table": "sp_campaigns",
          "table_configuration": {
            "marketplace_ids": "ATVPDKIKX0DER"
          }
        }
      },
      {
        "table": {
          "source_table": "sp_campaigns_report_daily",
          "table_configuration": {
            "start_date": "2026-01-01",
            "look_back_window": "3",
            "window_days": "30"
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

- **Start Small**: Begin with `profiles` and a single profile via `profile_ids` to validate credentials and region.
- **Use Incremental Sync**: Schedule `sp_campaigns_report_daily` regularly (for example daily). Within one trigger, the reader requests successive microbatches of up to `window_days` days until it catches up to yesterday.
- **Filter Profiles**: Use `profile_ids` or `marketplace_ids` to avoid running reports for profiles you do not need; each profile runs its own asynchronous report.
- **Set Appropriate Schedules**: Reports can take several minutes to generate. Amazon Ads enforces API rate limits; the connector retries with backoff on throttling (HTTP 429) and server errors.

#### Troubleshooting

**Common Issues:**

- **Token refresh failed**: Verify `client_id`, `client_secret` and `refresh_token` belong together and the refresh token has not been revoked.
- **Empty results**: Confirm `region` matches where your profiles live, and that any `profile_ids` / `marketplace_ids` filter matches an existing profile.
- **401/403 errors**: The authorizing user may lack access to the profile, or the application is not approved for Amazon Ads API access.
- **Report timeout**: Increase `report_timeout_seconds`, or reduce `report_chunk_days`.
- **Missing recent days in the report**: Today's data is excluded. Data older than about 60 days is not available from Amazon.
- **Option ignored or rejected**: Make sure the option name is included in `externalOptionsAllowList` on the connection.

## References

- Amazon Ads API overview: https://advertising.amazon.com/API/docs/en-us/guides/overview
- Amazon Ads API authorization (generate API tokens): https://advertising.amazon.com/API/docs/en-us/guides/get-started/retrieve-access-token
- Profiles API: https://advertising.amazon.com/API/docs/en-us/guides/account-management/get-started
- Sponsored Products API v3: https://advertising.amazon.com/API/docs/en-us/sponsored-products/3-0/openapi/prod
- Amazon Ads Reporting v3: https://advertising.amazon.com/API/docs/en-us/guides/reporting/v3/get-started
