# Lakeflow Apple Search Ads Community Connector

This documentation provides setup instructions and reference information for the Apple Search Ads source connector. The connector reads from the Apple Ads Campaign Management API (v5).

> **API v5 sunset.** Apple has announced that the Campaign Management API v5 will be sunset on **January 26, 2027**. After that date this connector stops working. Apple's successor is the **Apple Ads Platform API** (v1, `https://api.ads.apple.com/v1`), which uses ad-account scoping, different endpoints and request shapes, and rate-limit headers. A move to the Platform API is a major version change for this connector: existing pipelines would need a full refresh and possibly a changed connection. No migration date is set yet. The API doc's "Known Quirks / Migration" section has the details.

## Prerequisites

- An Apple Ads account with API access. The API user must have a role that can read campaigns and reports (for example, API Account Read Only or higher).
- The numeric **organization ID** (`orgId`) of the Apple Ads account you want to read.
- An API client: a public/private key pair (ES256), with the public key uploaded to Apple Ads, and the resulting `client_id` and a signed `client_secret` (JWT).
- Network access from your Databricks environment to `https://api.searchads.apple.com` and `https://appleid.apple.com`.

## Setup

### Required Connection Parameters

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `org_id` | string | Yes | Apple Ads organization ID. Sent with every request to select the account. | `1234567` |
| `client_id` | string | Yes | Client ID shown in Apple Ads after you upload your public key. | `SEARCHADS.xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx` |
| `client_secret` | string | Yes | ES256-signed JWT client secret generated from your private key. Valid for at most 180 days. | `eyJhbGciOiJFUzI1NiIs...` |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of table-specific option names that may be passed to the connector. This connector supports table-specific options, so this must be set to the full list below. | `max_records_per_batch,start_date,lookback_window,timezone,window_days` |

The full list of supported table-specific options for `externalOptionsAllowList` is:
`max_records_per_batch,start_date,lookback_window,timezone,window_days`

The connection exchanges `client_id` and `client_secret` for an access token automatically; you never paste a token.

### Obtaining the Required Parameters

1. Sign in to Apple Ads (`https://searchads.apple.com`) with an account that can manage API users.
2. Generate an ES256 key pair, for example:
   ```
   openssl ecparam -genkey -name prime256v1 -noout -out private-key.pem
   openssl ec -in private-key.pem -pubout -out public-key.pem
   ```
3. In Apple Ads, go to **Account Settings → API**, paste the contents of `public-key.pem`, and save. Apple Ads displays your `clientId` (use it as `client_id`), `teamId`, and `keyId`.
4. Build the client secret: create a JWT signed with `private-key.pem` using the ES256 algorithm, with `iss` = your `teamId`, `sub` = your `clientId`, `aud` = `https://appleid.apple.com`, `iat` = now, `exp` = at most 180 days later, and `kid` = your `keyId` in the header. Use the signed JWT as `client_secret`.
5. Find your `orgId` in Apple Ads (the account/organization selector, or via the API's "Get User ACL" call). Use it as `org_id`.

> **Note**: The client secret expires (at most 180 days). Generate a new one and update the connection before it expires; otherwise syncs fail with an authentication error.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:

1. Follow the **Lakeflow Community Connector** UI flow from the **Add Data** page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `max_records_per_batch,start_date,lookback_window,timezone,window_days`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

The connector exposes a static list of six tables.

| Table | Description | Primary key | Ingestion type | Cursor |
|---|---|---|---|---|
| `campaigns` | All campaigns in the organization | `id` | Snapshot | n/a |
| `ad_groups` | Ad groups for every campaign | `id` | Snapshot | n/a |
| `keywords` | Targeting keywords for every ad group | `id` | Snapshot | n/a |
| `ads` | Ads for every ad group | `id` | Snapshot | n/a |
| `campaign_report_daily` | Daily campaign performance metrics, by country or region | `campaignId`, `date`, `countryOrRegion` | Incremental (CDC) | `date` |
| `keyword_report_daily` | Daily keyword performance metrics, by country or region | `keywordId`, `date`, `countryOrRegion` | Incremental (CDC) | `date` |

Notes:

- **Entity tables** (`campaigns`, `ad_groups`, `keywords`, `ads`) are fully re-read on every run. Child tables are discovered by walking every campaign and ad group, so large accounts take more API calls. `ad_groups`, `keywords` and `ads` include `campaignId` (and `adGroupId` where applicable) as columns. Deleted entities are not reported as deletes.
- **Report tables** return one row per entity, day, and country or region. Metrics include impressions, taps, installs, new downloads, redownloads, latency, conversion rates, spend (`localSpend`, a struct with `amount` and `currency`), and average cost metrics. `campaign_report_daily` also includes extended metrics such as `avgCPM` and a `metadata` struct with campaign details. `keyword_report_daily` also includes a `metadata` struct and an `insights` struct (for example, bid recommendations).
- Report days are read in windows starting from the earliest allowed date, advancing until the current UTC day. On later runs the connector re-reads the last several days (the lookback window) because Apple can revise recent metrics. Apple only provides about 90 days of report history, so the first run cannot fetch data older than that.
- Campaigns with no keywords are skipped when reading keyword reports. Deleted campaigns are not queried for keywords at all.
- The `countryOrRegionServingStateReasons` column is stored as a JSON string.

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

### Source-specific options

These options apply to `campaign_report_daily` and `keyword_report_daily` only. They must be listed in `externalOptionsAllowList` on the connection.

| Option | Required | Default | Description |
|---|---|---|---|
| `start_date` | No | 90 days ago | First report date to ingest, as `YYYY-MM-DD`. Dates earlier than 90 days ago are ignored. |
| `window_days` | No | `7` | Number of report days in one read. A run keeps reading until it reaches the current UTC day. Must be at least 1. |
| `lookback_window` | No | `30` | Days (1–30) re-read at the start of each run to pick up revised metrics. Values outside 1–30 fail the read. |
| `timezone` | No | `UTC` | Report time zone: `UTC` or `ORTZ` (the organization's time zone). Any other value fails the read. |
| `max_records_per_batch` | No | `10000` | Soft cap on rows per batch. For `campaign_report_daily`, fetching stops after the day that reaches it. For `keyword_report_daily`, it stops after the campaign that reaches it, and the next batch resumes from the following campaign. |

## Data Type Mapping

| Apple Search Ads type | Databricks type |
|---|---|
| Integer IDs and counts (`id`, `impressions`, `taps`, `tapInstalls`) | `BIGINT` |
| String, enum, and date values (`name`, `status`, `date`) | `STRING` |
| Boolean flags | `BOOLEAN` |
| Rates and averages (`ttr`, `tapInstallRate`) | `DOUBLE` |
| Money (`budgetAmount`, `localSpend`, bids) | `STRUCT<amount: STRING, currency: STRING>` |
| Lists of strings or IDs | `ARRAY<STRING>` / `ARRAY<BIGINT>` |
| Targeting dimensions and report metadata | `STRUCT` (nested) |
| `countryOrRegionServingStateReasons` | `STRING` (JSON) |

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Add the tables you want to ingest, with report options where needed:

```json
{
  "pipeline_spec": {
    "connection_name": "<YOUR_CONNECTION_NAME>",
    "object": [
      {
        "table": {
          "source_table": "campaigns"
        }
      },
      {
        "table": {
          "source_table": "campaign_report_daily",
          "table_configuration": {
            "start_date": "2026-01-01",
            "lookback_window": "14",
            "timezone": "UTC"
          }
        }
      },
      {
        "table": {
          "source_table": "keyword_report_daily",
          "table_configuration": {
            "window_days": "3"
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

- **Start Small**: Begin with `campaigns` and `campaign_report_daily` before enabling `keywords`, `ads` and `keyword_report_daily`, which need many more API calls.
- **Use Incremental Sync**: The report tables only fetch new and recently revised days.
- **Backfill Gradually**: Each read covers `window_days` days, and a run keeps reading until it reaches today. A first run that starts 90 days back can take many reads, so schedule the pipeline frequently until it catches up.
- **Set Appropriate Schedules**: Daily is typically sufficient since reports are daily. The connector retries on rate limits (HTTP 429) and server errors with exponential backoff.

#### Troubleshooting

**Common Issues:**

- **Token request failed**: The `client_secret` JWT has probably expired (max 180 days) or the `client_id` is wrong. Generate a new secret and update the connection.
- **403 / permission errors**: The API user lacks access to the organization in `org_id`, or has an insufficient role.
- **Missing report data for old dates**: Apple retains limited report history (about 90 days). Earlier dates cannot be loaded.
- **Report rows change after ingestion**: Recent days can be revised by Apple. Increase `lookback_window` (up to 30) if needed.
- **Rate limiting**: Reduce schedule frequency, or lower `lookback_window`, which re-reads fewer days on each run. Lowering `window_days` does not reduce the number of API calls, because the same days are requested either way.

## References

- Apple Ads Campaign Management API: https://developer.apple.com/documentation/apple_ads
- Implementing OAuth for the Apple Ads API: https://developer.apple.com/documentation/apple_ads/implementing-oauth-for-the-apple-search-ads-api
