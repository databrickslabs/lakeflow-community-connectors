# Lakeflow YouTube Analytics Community Connector

This documentation provides setup instructions and reference information for the YouTube Analytics source connector. It ingests daily channel and video performance metrics from the YouTube Analytics API (v2) into Databricks.

## Prerequisites

- A Google account that owns, or is a manager of, the YouTube channel you want to read.
- A Google Cloud project with the **YouTube Analytics API** and **YouTube Data API v3** enabled.
- An OAuth 2.0 client (client ID and client secret) from that project.
- An OAuth 2.0 refresh token for the channel owner, granted the scopes `https://www.googleapis.com/auth/yt-analytics.readonly` and `https://www.googleapis.com/auth/youtube.readonly`.
- Network access from the pipeline to `oauth2.googleapis.com`, `youtubeanalytics.googleapis.com` and `www.googleapis.com`.

## Setup

### Required Connection Parameters

Provide the following parameters in your connector options:

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `client_id` | string | Yes | Google OAuth 2.0 client ID, used to exchange the refresh token for an access token. | `1234-abc.apps.googleusercontent.com` |
| `client_secret` | string | Yes | Google OAuth 2.0 client secret. | `GOCSPX-...` |
| `refresh_token` | string | Yes | OAuth 2.0 refresh token of the channel owner, granted the scopes above. | `1//0g...` |
| `channel_id` | string | No | Channel to read: `MINE` (the authorizing user's channel, default) or a channel ID starting with `UC`. | `MINE` |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of table-specific option names that may be passed to the connector. This connector supports table-specific options, so this parameter must be set to the full list shown below. | `start_date,lookback_days,window_days,max_records_per_batch` |

The full list of supported table-specific options for `externalOptionsAllowList` is:
`start_date,lookback_days,window_days,max_records_per_batch`

The connector uses the refresh token to obtain short-lived access tokens automatically, and renews the access token once per request if it is rejected as expired. You never paste an access token.

### Obtaining the Required Parameters

1. In the [Google Cloud Console](https://console.cloud.google.com/), create or select a project and enable the **YouTube Analytics API** and **YouTube Data API v3**.
2. Configure the OAuth consent screen and add the scopes `yt-analytics.readonly` and `youtube.readonly`.
3. Create an **OAuth client ID** under **APIs & Services → Credentials**. Copy the client ID and client secret into `client_id` and `client_secret`.
4. As the channel owner, authorize the client once with both scopes and request offline access, so that a refresh token is returned. For example, use the [Google OAuth 2.0 Playground](https://developers.google.com/oauthplayground) with your own client credentials. Copy the refresh token into `refresh_token`.
5. (Optional) To read a channel other than the one the authorizing user owns, set `channel_id` to that channel's ID (starts with `UC`). The authorizing user must have access to it.

Store these values securely, for example in a Databricks secret scope. Do not commit them to source control.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `start_date,lookback_days,window_days,max_records_per_batch`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

The connector exposes a static list of tables:

- `channel_daily_metrics`
- `video_daily_metrics`

| Table | Description | Ingestion Type | Primary Key | Cursor Field |
|---|---|---|---|---|
| `channel_daily_metrics` | One row per channel and day. | `cdc` | `channel_id`, `day` | `day` |
| `video_daily_metrics` | One row per channel, video and day, for all videos in the channel's uploads. | `cdc` | `channel_id`, `video`, `day` | `day` |

Notes:
- Both tables are read incrementally over the `day` dimension using a sliding window. YouTube restates metrics for recent days, so each run re-reads the last `lookback_days` days before the saved cursor and upserts rows on the primary key.
- The connector does not read days later than the day the run started. Days for which YouTube has not published data yet are picked up on a later run.
- Deletes are not synchronized.
- `video_daily_metrics` lists the channel's uploaded videos first and queries them in batches of up to 500 video IDs.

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

These options apply to both tables and must be listed in `externalOptionsAllowList`:

| Option | Required | Default | Description |
|---|---|---|---|
| `start_date` | No | 90 days before the first run | First day to read on the initial load, as `YYYY-MM-DD`. Ignored once a cursor exists. |
| `lookback_days` | No | `3` | Number of days before the saved cursor to re-read once per run, to capture restated metrics. `0` disables the re-read. |
| `window_days` | No | `90` | Maximum number of days read in one batch. Must be greater than 0. |
| `max_records_per_batch` | No | unset | Optional cap on rows per batch. A batch is only cut where the day changes, so the rows of one day are never split and a batch can exceed the cap. When set, the window is fetched one day at a time and reading stops at the first day that reaches the cap, so memory and requests stay bounded. Must be greater than 0. |

## Data Type Mapping

| YouTube Analytics | Databricks type |
|---|---|
| Channel ID, video ID | `STRING` |
| `day` | `DATE` |
| Count metrics (`views`, `engagedViews`, `redViews`, `comments`, `likes`, `dislikes`, `shares`, `subscribersGained`, `subscribersLost`, `videosAddedToPlaylists`, `videosRemovedFromPlaylists`, `cardImpressions`, `cardClicks`, `cardTeaserImpressions`, `cardTeaserClicks`) | `BIGINT` |
| Duration, percentage and rate metrics (`estimatedMinutesWatched`, `estimatedRedMinutesWatched`, `averageViewDuration`, `averageViewPercentage`, `cardClickRate`, `cardTeaserClickRate`) | `DOUBLE` |

`channel_id`, `video` and `day` are non-nullable. All metric columns are nullable. Column names for metrics match the YouTube Analytics metric names.

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Optionally set table-specific options per table:

```json
{
  "pipeline_spec": {
      "connection_name": "...",
      "object": [
        {
            "table": {
                "source_table": "channel_daily_metrics",
                "table_configuration": {
                    "start_date": "2024-01-01",
                    "lookback_days": "3"
                }
            }
        },
        {
            "table": {
                "source_table": "video_daily_metrics",
                "table_configuration": {
                    "window_days": "30",
                    "max_records_per_batch": "50000"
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

- **Start Small**: Begin with `channel_daily_metrics` and a recent `start_date`, then add `video_daily_metrics`.
- **Use Incremental Sync**: Runs after the first only read from the saved cursor minus `lookback_days`.
- **Set Appropriate Schedules**: Metrics are published daily, so a daily schedule is sufficient.
- **Mind API quotas**: `video_daily_metrics` issues one query per 500 videos per window, so large channels with long histories use more quota. Use a later `start_date` or a smaller `window_days` to spread the initial load.

#### Troubleshooting

**Common Issues:**
- **Authentication errors (`invalid_grant`, HTTP 401/403)**: Check that the client ID, secret and refresh token match, that the refresh token has not been revoked or expired (for example for an OAuth app left in testing mode), and that both scopes were granted. The connector refreshes an expired access token once per request; if that fails the run stops.
- **Rate limiting or temporary server errors (HTTP 429, 5xx)**: The connector retries these up to 5 times with exponential backoff, then fails the run. Re-run later or reduce load.
- **No channel found**: Verify `channel_id`, or use `MINE` with a refresh token issued for the channel owner.
- **Empty or missing recent days**: YouTube publishes metrics with a delay. Recent days appear on a later run, and restated values are updated through the lookback.
- **Multi-video query rejected**: `video_daily_metrics` first queries up to 500 videos per request (`dimensions=video,day`). If the API answers HTTP 400 "query is not supported", the connector logs a warning and queries each video separately (`dimensions=day`) for the rest of the run.
- **Option not applied**: Make sure the option name is included in `externalOptionsAllowList` on the connection.

## References

- [YouTube Analytics API: reports.query](https://developers.google.com/youtube/analytics/reference/reports/query)
- [YouTube Analytics API: channel reports](https://developers.google.com/youtube/analytics/channel_reports)
- [YouTube Analytics API: metrics](https://developers.google.com/youtube/analytics/metrics)
- [YouTube Data API v3](https://developers.google.com/youtube/v3)
- [Using OAuth 2.0 for web server applications](https://developers.google.com/identity/protocols/oauth2/web-server)
