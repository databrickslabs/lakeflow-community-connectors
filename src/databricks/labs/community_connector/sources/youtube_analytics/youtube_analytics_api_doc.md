# **YouTube Analytics API Documentation**

Scope of this document: two tables, `channel_daily_metrics` and `video_daily_metrics`, both read from the YouTube Analytics API v2 `reports.query` method (targeted queries). Read operations only.

## **Authorization**

- **Preferred method: OAuth 2.0 with a stored refresh token.** The connector **stores** `client_id`, `client_secret`, `refresh_token` and exchanges them for a short-lived access token at runtime. It **does not** run user-facing OAuth flows. The channel owner must authorize once, outside the connector, to obtain the refresh token.
- Token exchange: `POST https://oauth2.googleapis.com/token` with form body `grant_type=refresh_token`, `client_id`, `client_secret`, `refresh_token`. The response contains `access_token` and `expires_in`. (Google OAuth standard flow; not restated on the Analytics pages. Confidence: medium. Existing YouTube connectors also use `oauth2.googleapis.com` for this exchange.)
- The access token goes in the header `Authorization: Bearer <access_token>`.
- Scopes (official docs):
  - `https://www.googleapis.com/auth/yt-analytics.readonly`: user-activity metrics (views, likes, ...). Enough for both tables.
  - `https://www.googleapis.com/auth/yt-analytics-monetary.readonly`: adds revenue and ad metrics. Requires the channel to be in the YouTube Partner Program, otherwise the API returns 403. **Not used by this connector's default metric set.**
  - `https://www.googleapis.com/auth/youtube.readonly`: the `reports.query` page states "API requests to this method now require access to the youtube.readonly scope". Request this scope as well. It is also needed for the YouTube Data API calls used to list video IDs (see Object List).
- Example:

```
curl -G "https://youtubeanalytics.googleapis.com/v2/reports" \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  --data-urlencode "ids=channel==MINE" \
  --data-urlencode "startDate=2025-01-01" --data-urlencode "endDate=2025-01-31" \
  --data-urlencode "metrics=views,likes" --data-urlencode "dimensions=day" \
  --data-urlencode "sort=day"
```

- Alternative (not chosen): API key does not work for private analytics data; service accounts cannot own a channel. Content-owner access (`ids=contentOwner==OWNER`) exists for YouTube Partner Program content partners only and is out of scope.

## **Object List**

The object list is **static**. Tables in this batch:

| Table | Source report | Layering |
|---|---|---|
| `channel_daily_metrics` | Channel-level "Basic stats", time-based variant (`dimensions=day`, no video filter) | One channel |
| `video_daily_metrics` | Same report with `video` filter holding a list of video IDs and `video` added to `dimensions` | Layered under the channel: video IDs must be listed first |

Channel selection: `ids=channel==MINE` (authenticated user's channel) or `ids=channel==UC...` (the user authorizing must own the channel). Make this a connector option (default `MINE`).

**Listing video IDs for `video_daily_metrics`** (needed because the Analytics API has no "list videos" call). Use the YouTube Data API v3 (official reference pages checked: `channels.list` accepts the `mine` filter with OAuth; `playlistItems.list` pages with `maxResults`/`pageToken`/`nextPageToken` when `playlistId` is given):
1. `GET https://www.googleapis.com/youtube/v3/channels?part=contentDetails&mine=true` -> `items[0].contentDetails.relatedPlaylists.uploads`.
2. `GET https://www.googleapis.com/youtube/v3/playlistItems?part=contentDetails&playlistId=<uploads>&maxResults=50&pageToken=...` -> `items[].contentDetails.videoId`, `nextPageToken`.

Alternative that avoids the Data API: the "Top videos" report (`dimensions=video`, `sort=-views`, `maxResults<=200`) returns only the top 200 videos for a period, so it can miss videos. Rejected as the primary strategy for completeness; usable as a fallback.

## **Object Schema**

Schemas are static; the Analytics API has no schema-discovery endpoint. Each response carries `columnHeaders` (name, columnType DIMENSION|METRIC, dataType) that can be used to verify at runtime.

Metrics chosen (all from the official "Basic stats / Time-based" report table; all non-monetary; all available with `dimensions=day`). Definitions from the Metrics page.

`channel_daily_metrics` columns:

| Column | Type | Description |
|---|---|---|
| `day` | string `YYYY-MM-DD` (dimension) | Date of activity |
| `views` | integer | Views (includes co-views) |
| `engagedViews` | integer | Views past the first frame / click-to-play |
| `redViews` | integer | Views by YouTube Premium members |
| `estimatedMinutesWatched` | integer (API may return float) | Minutes watched |
| `estimatedRedMinutesWatched` | integer | Minutes watched by Premium members |
| `averageViewDuration` | float | Average playback seconds (excludes looping clips) |
| `averageViewPercentage` | float | Average % of video watched |
| `comments` | integer | Comments |
| `likes` | integer | Likes |
| `dislikes` | integer | Dislikes |
| `shares` | integer | Shares |
| `subscribersGained` | integer | Subscribers gained |
| `subscribersLost` | integer | Subscribers lost |
| `videosAddedToPlaylists` | integer | Videos added to playlists |
| `videosRemovedFromPlaylists` | integer | Videos removed from playlists |
| `cardImpressions`, `cardClicks`, `cardClickRate`, `cardTeaserImpressions`, `cardTeaserClicks`, `cardTeaserClickRate` | integer / float (rates) | Card metrics |
| `annotationImpressions`, `annotationClickableImpressions`, `annotationClosableImpressions`, `annotationClicks`, `annotationCloses`, `annotationClickThroughRate`, `annotationCloseRate` | integer / float (rates) | Annotation metrics (legacy; may be zero) |

The time-based report also lists `uniques` (channel-level only; listed in the report table, but see Known Quirks).

`video_daily_metrics`: the same columns plus `video` (string, 11-char video ID, dimension). Column order in rows: dimensions first (in the order requested), then metrics (in the order requested).

Monetary metrics (`estimatedRevenue`, `estimatedAdRevenue`, `grossRevenue`, ...) are supported by the report but excluded by default: they need the monetary scope and Partner Program membership (else 403). Treat as an optional future extension (`TBD:` not designed here).

Example response:

```json
{"kind":"youtubeAnalytics#resultTable",
 "columnHeaders":[{"name":"day","columnType":"DIMENSION","dataType":"STRING"},
                  {"name":"views","columnType":"METRIC","dataType":"INTEGER"}],
 "rows":[["2025-01-01",12],["2025-01-02",16]]}
```

## **Get Object Primary Keys**

Static; no API.
- `channel_daily_metrics`: (`channel_id`, `day`). `channel_id` is not returned by the API; the connector must add it from the configured value (for `MINE`, resolve once via Data API `channels.list?part=id&mine=true`).
- `video_daily_metrics`: (`channel_id`, `video`, `day`), same note.

## **Object's ingestion type**

Both: **`append`** is not accurate because past days are restated; use **`cdc`** (upsert by primary key) with a cursor on `day` and a lookback window. No delete feed exists, so not `cdc_with_deletes`.
Reason: YouTube revises recent daily values (late-arriving views, spam removal). The docs do not state a restatement window, so the connector uses a configurable `lookback_days` option (default 3) as a design choice, not a documented API fact.

## **Read API for Data Retrieval**

- Endpoint: `GET https://youtubeanalytics.googleapis.com/v2/reports`
- Required params: `ids`, `startDate` (YYYY-MM-DD), `endDate` (YYYY-MM-DD), `metrics` (comma-separated).
- Optional params used: `dimensions`, `filters`, `sort`, `maxResults`, `startIndex` (1-based), `currency` (ignored without monetary metrics).
- `includeHistoricalChannelData` applies only to content-owner reports: do not send.
- Data availability: "the API response contains data up until the last day for which all metrics in the query are available". So `endDate` beyond available data is safe; the last returned day is the effective high-water mark. Rows are omitted (no `rows` key) when no data.

### channel_daily_metrics
```
ids=channel==MINE
startDate=<cursor - lookback>  endDate=<today UTC>
dimensions=day
metrics=views,engagedViews,redViews,estimatedMinutesWatched,estimatedRedMinutesWatched,averageViewDuration,averageViewPercentage,comments,likes,dislikes,shares,subscribersGained,subscribersLost,videosAddedToPlaylists,videosRemovedFromPlaylists,cardImpressions,cardClicks,cardClickRate,cardTeaserImpressions,cardTeaserClicks,cardTeaserClickRate
sort=day
```
One row per day, so a year is ~366 rows; one request per window is enough. The docs do not state a default `maxResults`, so always send `maxResults` explicitly and follow `startIndex` paging until fewer rows than `maxResults` return.

### video_daily_metrics
```
ids=channel==MINE
dimensions=video,day
filters=video==ID1,ID2,...,IDn      (up to 500 IDs per request)
metrics=<same metrics>
sort=day   (or video,day)
```
Mechanism (official `filters` doc): with multiple video IDs in the `video` filter you may add `video` to `dimensions`, and results are then grouped per video, even though `video,day` is not a listed dimension combination. Batch video IDs in chunks (<=500). If a channel has many videos, also split the date range to keep row counts manageable (rows = videos x days). No per-response row cap is documented for this combination; paginate with `maxResults`/`startIndex`. Single-video requests (`filters=video==ID`, `dimensions=day`) are the fallback if the multi-ID form returns 400 "The query is not supported".
Note `subscribersGained/Lost` in video-scoped queries count only the video's watch page.

### Incremental strategy
- Cursor: max `day` seen per table. Next run starts at `cursor - lookback_days`, ends today. Rows are upserted on the primary key.
- Initial: `startDate` option (default e.g. 90 days back; channel data exists since channel creation). Metric data for `creatorContentType` begins 2019-01-01 (not used).
- Ordering: ascending `day`.
- Deletes: none; deleted videos simply stop appearing (historical rows may persist or disappear; `TBD:` unverified).

### Errors / rate limits
- Unsupported combination -> HTTP 400 `badRequest` "The query is not supported". Monetary metrics without eligibility -> 403. Expired token -> 401 (refresh and retry once).
- Quota: the Analytics API quota numbers were not on the pages read (`TBD:` check the Google Cloud console quota page for the project; the default is a per-project daily query allowance and per-minute limit). Back off on 429/403 `rateLimitExceeded` with exponential retry.

## **Field Type Mapping**

| API type | Spark type |
|---|---|
| `day` (STRING, date) | DateType (parse `YYYY-MM-DD`) |
| `video` (STRING) | StringType |
| INTEGER metrics (views, likes, ...) | LongType |
| FLOAT metrics (averageViewDuration, averageViewPercentage, *Rate, estimatedMinutesWatched when float) | DoubleType |

Notes: JSON numbers may arrive as `12.0` for integer-valued metrics (the official example shows `12.0`), so cast by schema, not by JSON type. Rate metrics are ratios (0-1) for card/annotation rates; `averageViewPercentage` is 0-100. `dislikes` are still returned by the API although hidden on the public YouTube UI. Metrics flagged "core" are covered by Google's deprecation policy.

## **Known Quirks**
- Some existing connectors for this source use the **YouTube Reporting API** (`youtubereporting.googleapis.com`, bulk report jobs, CSV downloads), not `reports.query`. That is a different mechanism (job creation, reports available ~24-48h later, historical backfill not provided). This doc follows the Analytics API `reports.query` because it supports direct, parameterized day-level queries. The two approaches can differ in values and available dimensions.
- Both APIs must be enabled in the Google Cloud project (YouTube Analytics API; YouTube Data API v3 for video listing).
- OAuth apps in "Testing" status issue refresh tokens that expire after 7 days; publish the consent screen for long-lived tokens (general Google OAuth behavior, medium confidence).
- Channel owner must be the authorizing user; brand-account channels need the token granted for that brand channel.

## Sources and References

| Source | URL | Accessed (UTC) | Confidence | What it confirmed |
|---|---|---|---|---|
| Official docs | https://developers.google.com/youtube/analytics/reference/reports/query | 2026-12-08 | High | Endpoint, params, scopes, filters (500 IDs, multi-value video in dimensions), startIndex, response format |
| Official docs | https://developers.google.com/youtube/analytics/channel_reports | 2026-12-08 | High | Basic stats time-based report: dimensions/metrics/filters; 400 on unsupported queries; monetary 403 |
| Official docs | https://developers.google.com/youtube/analytics/metrics | 2026-12-08 | High | Metric definitions |
| Official docs | https://developers.google.com/youtube/analytics/dimensions | 2026-12-08 | High | `day`, `video` dimensions, filters |
| Other connectors (reference only) | https://developers.google.com/youtube/reporting | 2026-12-08 | Medium | Reporting API is an alternative bulk mechanism; uses oauth2.googleapis.com |
| Official docs | https://developers.google.com/youtube/data/reference/rest/v3/channels/list | 2026-12-08 | High | `mine` filter requires OAuth; `contentDetails` part |
| Official docs | https://developers.google.com/youtube/data/reference/rest/v3/playlistItems/list | 2026-12-08 | High | `playlistId` filter, `maxResults`, `pageToken`, `nextPageToken` |

Conflicts: official docs prioritized over other connectors; the Reporting API approach noted but not adopted.
