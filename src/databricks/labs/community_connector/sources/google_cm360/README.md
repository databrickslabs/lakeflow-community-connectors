# Lakeflow Google Campaign Manager 360 Community Connector

This connector ingests Campaign Manager 360 (CM360) performance and reach reports into Databricks. It exposes five fixed report tables through the CM360 Reporting API v5. It does not ingest individual ad events or provide complete coverage of the CM360 API.

> Development status: all five tables were loaded by a managed ingestion pipeline against a live CM360 account (wheel at commit 0a5622b); period reach matched the same account's production pipeline. Offset fields and the old-report cleanup added after that run are covered by simulator tests only. There are no record-mode cassettes. See [contribution instructions](../../../../../../CONTRIBUTING.md).

## Prerequisites

- A Databricks workspace with Unity Catalog and support for Lakeflow community connectors.
- Permission to create or use a Unity Catalog connection and write to the destination catalog and schema. Custom installation also requires access to the volume containing the connector packages.
- A CM360 user with access to the reporting profile and advertisers to ingest, including permission to create, run, download and delete reports.
- A Google Cloud project with the Campaign Manager 360 API enabled.
- A Google OAuth Web application client, with the reporting scope `https://www.googleapis.com/auth/dfareporting`.
- Network access to `dfareporting.googleapis.com`, `accounts.google.com` and `oauth2.googleapis.com`.
- A reporting profile that exports the English CSV field names expected by the connector. Additional date-format restrictions for reach reports are listed under Troubleshooting.

The connector creates and deletes temporary reporting definitions. It does not change campaigns, ads, placements or advertiser settings.

## Setup

### Required Connection Parameters

| Parameter | Type | Required | Description |
|---|---|---|---|
| `client_id` | String | Yes | Google OAuth Web application client ID. |
| `client_secret` | Secret string | Yes | Secret for that OAuth application. Enter it in the connection form. |
| `profile_id` | String | Yes | Numeric CM360 user-profile ID accessible to the Google user who authorizes the connection. |
| `externalOptionsAllowList` | String | Yes | Complete source-specific allowlist shown below. The connector specification supplies it when the setup tool uses that specification. |

The complete source-specific value for `externalOptionsAllowList` is:

```text
sync_start_date,sync_end_date,initial_lookback_months,lookback_window_days,reporting_timezone,advertiser_ids,delivery_country_codes,daily_row_warning_threshold,refresh_ended_within_days,abandon_unfinished_cutoff,emit_request_telemetry
```

Creating the connection opens a browser for Google sign-in and consent. Databricks stores and refreshes the credentials. Users supply the OAuth application identity and profile ID; they do not paste access or refresh tokens.

### Register the Google OAuth Application

1. In [Google Cloud Console](https://console.cloud.google.com/apis/library/dfareporting.googleapis.com), enable the Campaign Manager 360 API for the project.
2. Configure the Google Auth Platform consent screen and add `https://www.googleapis.com/auth/dfareporting` under Data Access. Add the authorizing user as a test user when using an External application in Testing.
3. Create an OAuth client with application type **Web application**.
4. For connection creation through Databricks, register the workspace callback `https://<workspace-host>/login/oauth/http.html` as an authorized redirect URI. Confirm that it matches the exact `redirect_uri` sent by the workspace. For CLI setup, register the exact loopback callback used by that CLI version as well; it is a different callback.
5. Enter the client ID and secret in the Databricks connection form.

Use an Internal application where appropriate, or a properly configured External application in Production for scheduled ingestion. Google's External Testing configuration can expire refresh tokens after seven days. See [Google's expiration rules](https://developers.google.com/identity/protocols/oauth2#expiration).

A Google Ads developer token is not required. Service-account authentication is not implemented by this connector.

### Find the Profile ID

Use [`userProfiles.list`](https://developers.google.com/doubleclick-advertisers/rest/v5/userProfiles/list) with the same Google identity that will authorize the connection. Select the appropriate profile and copy `profileId`. The profile ID is different from the CM360 account ID, advertiser ID and Google Ads customer ID.

### Create a Unity Catalog Connection

1. Open the Databricks Add Data experience and select the CM360 community connector when available. Until upstream acceptance and availability, install it as a custom community connector from the vetted release packages and `connector_spec.yaml`.
2. Create a connection, enter the three required parameters and complete Google sign-in and consent.
3. Ensure the connection permits the source-specific table options listed above.
4. Create a separate connection for each CM360 profile to ingest.

For custom installation, build and provide both the framework wheel and CM360 source wheel. A GitHub repository URL by itself is not a built connector package. The [community connector CLI documentation](https://github.com/databrickslabs/lakeflow-community-connectors/tree/master/tools/community_connector) describes building, publishing and creating pipelines.

The official [custom connector guide](https://docs.databricks.com/aws/en/ingestion/custom-connectors#deploy-in-the-databricks-ui) describes registering a Custom tile with the source name `google_cm360`, wheel paths in a Unity Catalog volume and the connection specification. Publishing that tile makes the connector available in your workspace; it does not contribute the connector to the shared upstream repository.

## Supported Objects

| Source table | Report and grain | Ingestion | Primary key |
|---|---|---|---|
| `ad_report_daily` | STANDARD performance report; one row per day, campaign and delivery country. | CDC upserts | `profile_id`, `report_date`, `delivery_country`, `advertiser_id`, `campaign_id` |
| `reach_report_daily` | REACH report; daily campaign reach by delivery country. | CDC upserts | `profile_id`, `report_date`, `delivery_country`, `advertiser_id`, `campaign_id` |
| `ad_report_placement_daily` | STANDARD performance report; one row per day, campaign and placement, across all delivery countries. | CDC upserts | `profile_id`, `report_date`, `advertiser_id`, `campaign_id`, `placement_id` |
| `reach_report_period` | Native cumulative campaign reach for a campaign's completed flight or the supplied cutoff, by delivery country. | Complete snapshot | `profile_id`, `delivery_country`, `advertiser_id`, `campaign_id` |
| `reach_report_period_incremental` | The same native cumulative campaign reach, checkpointed so one cutoff can load across several pipeline updates. | CDC upserts | `profile_id`, `delivery_country`, `advertiser_id`, `campaign_id`, `source_cutoff_date` |

Despite its name, `ad_report_daily` aggregates across ads at campaign grain. Separate ad, creative, device, hourly, conversion and placement-reach tables are not exposed.

### Performance Fields

Both performance tables contain profile, account, optional subaccount, advertiser and campaign IDs and names, a `report_date`, and these metrics:

| Output | CM360 field | Databricks type |
|---|---|---|
| `impressions` | `impressions` | BIGINT |
| `clicks` | `clicks` | BIGINT |
| `media_cost` | `mediaCost` | DECIMAL(38,9) |
| `video_starts` | `richMediaVideoPlays` | BIGINT |
| `qualified_video_views` | `richMediaVideoViews` | BIGINT |
| `video_views_50_percent` | `richMediaVideoMidpoints` | BIGINT |
| `video_views_100_percent` | `richMediaVideoCompletions` | BIGINT |

`ad_report_daily` also contains `delivery_country`. `ad_report_placement_daily` instead adds `placement_id`, `placement_name` and `dv360_cost` (`dv360Cost`, DECIMAL(38,9)). Placement data has no delivery-country column and remains global when read alongside a country-filtered table. Campaign and placement totals describe overlapping data and must not be added together.

Cost values are preserved without conversion. The connector does not emit a currency code for `media_cost`; determine units and currency from the source account before combining costs. The name `qualified_video_views` is an output alias for CM360 Video Views, not a guarantee of a particular qualified-view business definition. Define video rates downstream using the verified source metric and an explicit denominator.

### Reach Fields

All reach tables return `unique_reach_impression_reach`, sourced from `uniqueReachImpressionReach`, as STRING. Numeric strings remain strings and the literal `-` remains `-`. In daily reach, an empty value becomes NULL. Period reach preserves an empty string separately from NULL.

Reach is non-additive. Do not sum it across dates, campaigns, countries or platforms to calculate deduplicated reach.

Both period tables also include:

| Output | Meaning |
|---|---|
| `campaign_start_date`, `campaign_end_date` | Native campaign flight dates; nullable. |
| `period_start`, `period_end` | Effective cumulative report interval. |
| `source_cutoff_date` | Explicit final complete reporting day. |
| `metadata_anchor` | Start of the delivery window used to discover campaigns. |
| `reporting_timezone` | Configured source reporting timezone. |
| `coverage_status` | `COMPLETE`, `UNPROVEN_START`, `WINDOW_LIMIT`, `START_AFTER_CUTOFF`, or `NOT_REFRESHED` (incremental table only). |
| `snapshot_campaign_count` | `reach_report_period_incremental` only: non-null BIGINT expected size of the cutoff's frozen campaign cohort. |

Period snapshots discover campaigns with delivery between the metadata anchor and cutoff. The anchor does not replace the native campaign start. A campaign with no delivery in that discovery window is absent. Campaign spans above 92 inclusive days return `WINDOW_LIMIT` and NULL reach; unknown starts return `UNPROVEN_START` and NULL reach; campaigns starting after the cutoff return `START_AFTER_CUTOFF` and NULL reach. The connector does not construct cumulative reach by adding daily values. It materializes the entire snapshot before returning any rows, so a late campaign failure fails the snapshot.

Campaigns with identical exact period bounds share one native REACH export that keeps the campaign and country dimensions; each campaign's returned reach is copied unchanged. Different periods use separate reports, and exports run one at a time. Duplicate or unexpected campaign rows reject the whole result.

The `reach_report_period` snapshot has a fixed 45-minute cooperative execution deadline. Requests, retry waits and polling use the remaining budget. The deadline cannot interrupt CPU work or a socket that keeps streaming, so the platform run timeout remains the outer bound. Expiry raises `Cm360SnapshotTimeout` and returns no partial snapshot. HTTP 401 raises `Cm360AuthenticationError` without retrying the supplied token. Both are subclasses of `Cm360ApiError`. Period reads log steps, request status, durations and completed group counts, never credentials, request URLs or bodies, or report values.

### Resumable Period Reach

`reach_report_period_incremental` is an opt-in alternative to the snapshot for cutoffs that need several shorter pipeline updates. It uses the same native period bounds and reach values. `report_file_last_modified_at` sequences SCD type 1 upserts. Load it into its own destination; do not migrate an existing snapshot table in place. It works only as a streaming table in a pipeline; one-off batch reads are rejected.

The first batch checkpoints the cutoff's campaign membership and exact-period groups and returns no rows. Each later batch exports one group and commits it, so a failure costs only that group and the next update retries just that group. One pipeline update plans at most ten groups and starts no new group after 30 minutes; the connector then logs `CM360 incremental planning paused` with the position, and the next update continues. Each group has its own 30-minute budget. It starts when Spark creates the group's read partition, just after planning, so a group planned late in an update still gets its full time. If Spark replays a batch after a restart, that batch gets a new 30 minutes. One export is also bounded by 60 file polls (about 28 minutes); a group that CM360 cannot produce in that time fails on each update until CM360 responds faster. If one group keeps failing, there are two ways out: set `abandon_unfinished_cutoff` to `true` together with a later `sync_end_date` (see below), or run a full refresh of the table, which deletes the earlier cutoffs and reruns every group of the new first cutoff. The table needs triggered pipeline updates: a continuous pipeline stops planning after its first ten groups or 30 minutes. A later pipeline update resumes the checkpoint with credentials resolved by Unity Catalog; the connector does not refresh tokens itself.

Supply explicit `sync_start_date`, `sync_end_date`, `reporting_timezone` and one delivery country. Keep `sync_start_date`, `reporting_timezone`, `advertiser_ids` and `delivery_country_codes` unchanged until the cutoff finishes: a change before then fails and names the changed options, and restoring the earlier values resumes the checkpoint. After the cutoff finishes, change them together with a later `sync_end_date`; the new cutoff loads with the new values, and `refresh_ended_within_days` refreshes every campaign once because the earlier cohort had a different scope. A completed cutoff is a no-op; a later `sync_end_date` starts a new cohort. Empty discovery, duplicate keys, incompatible checkpoints and checkpoint manifests over 1 MiB fail without resetting progress. Per campaign the manifest keeps its key, period bounds, status, advertiser and campaign name and scheduled dates (about 300 bytes); values shared by every campaign are stored once.

Rows of an unfinished cutoff can already be in the destination. Expose a cutoff to consumers only after its pipeline update completes and it holds exactly `snapshot_campaign_count` distinct campaign keys. Keep the previous complete cutoff visible while a newer one loads.

`abandon_unfinished_cutoff` (`true` or `false`, default `false`) lets a later `sync_end_date` replace a cutoff that has not finished, for example one whose group keeps failing. The scope options may change at the same time. The connector logs `CM360 period abandoned unfinished cutoff` with the dropped cutoff and how many of its groups finished, then discovers the new cutoff. For the abandoned cutoff:

- **Rows it already loaded stay in the destination** under their own `source_cutoff_date`, because the table emits no deletes. That cutoff never reaches `snapshot_campaign_count` distinct campaign keys, so the completeness rule above keeps it from consumers. Delete those rows if you do not want them.
- **It never counts as the previous cutoff.** The new cutoff refreshes every complete campaign once, as a stream's first cutoff does, so no `NOT_REFRESHED` row of the new cutoff relies on a value from the abandoned one. `NOT_REFRESHED` rows the abandoned cutoff already loaded still rely on the completed cutoff before it.

With the same or an earlier `sync_end_date` the option changes nothing: the unfinished cutoff resumes, or the change fails as described above. Keep the option `true` until the new cutoff's first pipeline update finishes, because a replay of the switching batch needs it; then set it back to `false` so a later date change cannot drop a cutoff by accident.

`refresh_ended_within_days` (whole days, `0`–`3650`) skips the native report for a campaign whose completed period ended more than that many days before both `sync_end_date` and the stream's previous completed cutoff, when that previous cutoff already ran a real report for the same period. Skipped campaigns stay in the cohort and in `snapshot_campaign_count`, but arrive with `coverage_status = NOT_REFRESHED`, NULL reach and no CM360 report. Read their value from the campaign's latest earlier row whose status is not `NOT_REFRESHED`. That value can be NULL. CM360 returns no row for a campaign that delivered nothing in the filtered `delivery_country_codes` during its period, so NULL there means no delivery in that country. Because a campaign is frozen only after one real report of the same whole period, and only once its period ended more than the window before both cutoffs, an empty result is as final as a number, and the same rule applies to both. The freeze cannot depend on the value anyway: the checkpoint is planned before any report runs, and the planning step never sees report results. New campaigns, changed periods, campaigns after a gap and the stream's first cutoff always get a real report. The decision is frozen at discovery, so a changed value applies from the next cutoff. Without the option every complete campaign is refreshed. `reach_report_period` rejects the option, because a snapshot would replace stored reach with NULL.

### Incremental Reads and Deletes

Daily tables initially read 12 calendar months through yesterday by default, then replay the latest 30 inclusive days to capture reporting revisions. The replay runs only when a new day has completed since the last finished read; until then an update reads nothing for that table. After a pause of any length, a finished table resumes `lookback_window_days` before the last day it loaded, so no day is skipped; `initial_lookback_months` applies only to the first load, and only an explicit `sync_start_date` limits a replay. Each batch reads one day, including days with no rows. The connector does not read the framework's `max_records_per_batch`: a CM360 report is one file for one whole day with no paging, so a day is the smallest batch it can return (see `daily_row_warning_threshold` for memory sizing). `report_file_last_modified_at`, converted from the CM360 File resource's epoch-millisecond timestamp, orders upserts. The checkpoint tracks dates separately from that timestamp.

Daily tables do not emit delete records. If a previously reported aggregate row disappears from CM360, an upsert replay does not remove the old destination row. `reach_report_period` uses snapshot ingestion, which lets the framework reconcile rows absent from a subsequent complete snapshot. `reach_report_period_incremental` does not emit deletes.

## Table Configurations

### Source and Destination

| Option | Required | Description |
|---|---|---|
| `source_table` | Yes | One of the five exact table names above. |
| `destination_catalog` | No | Destination catalog; otherwise use the pipeline default. |
| `destination_schema` | No | Destination schema; otherwise use the pipeline default. |
| `destination_table` | No | Destination name; defaults to the source table name. |

### Common `table_configuration` Options

| Option | Description |
|---|---|
| `scd_type` | `SCD_TYPE_1` by default; retain this for ordinary current-value reporting. |
| `primary_keys` | Optional framework override; keep the source grain unless an alternative has been verified. |
| `sequence_by` | For daily tables, keep `report_file_last_modified_at`. |
| `cluster_by` | Optional destination clustering columns. |

### Source-specific Options

Values passed to the connector are strings. JSON lists are encoded as strings.

| Option | Default | Meaning |
|---|---|---|
| `sync_start_date` | 12 calendar months before the upper bound | Inclusive first date, `YYYY-MM-DD`. Required metadata discovery anchor for period reach. |
| `sync_end_date` | Yesterday for daily tables | Inclusive last date, `YYYY-MM-DD`. Required cutoff for period reach. Current and future reporting days are rejected. |
| `initial_lookback_months` | `12` | Initial history when no explicit start date is supplied; positive integer. |
| `lookback_window_days` | `30` | Inclusive revision window replayed by daily tables; positive integer. Each daily table runs one CM360 report per day, so a caught-up table replays this many reports (30 per table by default) once per newly completed day. The checkpoint stores the last day it read up to (`upper_bound`); an update that starts while yesterday is still that day runs no reports, so an hourly schedule costs the same as a daily one. A changed `lookback_window_days` takes effect at the next new day. |
| `reporting_timezone` | `UTC` | IANA timezone used to determine complete days. Set the source account's actual timezone: every export's `Report Time Zone` row must match it. A mismatch fails the read for all tables; a missing row fails period exports and is logged as a warning for daily exports. |
| `advertiser_ids` | `[]` | JSON list of advertiser ID strings. An empty list reads all advertisers accessible through the profile. |
| `delivery_country_codes` | Unfiltered for daily tables | Optional single-item JSON list containing `US`, `DE` or `CH`. Required for period reach. Other filters are currently rejected. Placement validates the option but does not apply it. |
| `daily_row_warning_threshold` | `100000` | Row count above which a daily table logs a warning for that day. It does not limit or split anything: a CM360 report covers one whole day and has no paging, so the connector always reads, parses and holds the whole day in driver memory before returning it as one batch. Plan about 2 KB of memory per row (measured: 100,000 placement rows peaked at 211 MB, so 200,000 rows need about 420 MB). Period snapshots also return all rows together. |
| `emit_request_telemetry` | `false` | Set the string `true` to include sanitized request counters in daily-table checkpoints. Only lowercase strings `true` and `false` are accepted. Period tables do not emit these counters. |
| `refresh_ended_within_days` | Unset | `reach_report_period_incremental` only. Whole days `0`–`3650`; see [Resumable Period Reach](#resumable-period-reach). Rejected by `reach_report_period`. |
| `abandon_unfinished_cutoff` | `false` | `reach_report_period_incremental` only. `true` lets a later `sync_end_date` drop an unfinished cutoff and start the new one; see [Resumable Period Reach](#resumable-period-reach). Only lowercase `true` and `false` are accepted. Other tables ignore it. |

Omitting `delivery_country_codes` allows the daily campaign tables to return other delivery countries. The three-country restriction applies to explicit filters, not to all source data. A different country filter or multiple countries requires an implementation change.

### Request Telemetry

With `emit_request_telemetry` set to `true`, daily offsets include a `request_telemetry` object containing HTTP attempt/retry counts, response/retry counts by status, file-poll calls, transport errors, and daily reports completed with successful cleanup. These are counters only, not report rows, identifiers, credentials or response bodies. The connector does not send them to a separate telemetry service or add columns to destination tables.

Counters accumulate while resuming an in-progress checkpoint and reset when a new read starts from a completed checkpoint. The option can be turned on or off at any time: turning it off drops the counters from the next checkpoint and keeps the read position, and turning it on starts counting from zero. Both period tables ignore this option and return no telemetry.

## Data Type Mapping

| Source value | Databricks value |
|---|---|
| IDs and names | STRING; IDs retain their exact digits. |
| Daily request date | DATE; daily reach additionally validates its returned Date field. |
| Count | BIGINT, nullable for empty values. |
| Cost decimal | DECIMAL(38,9), without currency conversion. |
| Reach | STRING, preserving source suppression markers. |
| Campaign and reporting bounds | DATE. |
| File revision milliseconds | TIMESTAMP, converted to UTC. |

## How to Run

### Step 1: Obtain the Connector

Use the upstream CM360 tile when the contribution has been accepted and made available. For a custom release, install the vetted framework/source packages and connector specification using the community connector tooling or the custom-connector setup in the workspace.

### Step 2: Configure Your Pipeline

Start with one daily source table, one advertiser and a short completed date range. This is a repository pipeline-spec example; managed Pipelines API definitions use a different shape.

```json
{
  "connection_name": "cm360_connection",
  "objects": [
    {
      "table": {
        "source_table": "ad_report_daily",
        "destination_catalog": "marketing",
        "destination_schema": "cm360",
        "destination_table": "campaign_performance",
        "table_configuration": {
          "scd_type": "SCD_TYPE_1",
          "sync_start_date": "2026-07-01",
          "sync_end_date": "2026-07-07",
          "reporting_timezone": "UTC",
          "advertiser_ids": "[\"123456\"]",
          "daily_row_warning_threshold": "100000"
        }
      }
    }
  ]
}
```

Replace the example connection, destinations, dates, timezone and advertiser ID with your values. Remove the fixed `sync_end_date` for daily ingestion that should advance with new completed days. Period reach always needs an explicit cutoff; update it for each new snapshot.

For managed ingestion, use the installed tooling to construct the ingestion definition, or configure the source options in the UI. Use each source table once per pipeline and keep options consistent within a managed pipeline. Separate pipelines are appropriate for different country filters or incompatible options.

### Step 3: Run and Schedule the Pipeline

Run the bounded sample and compare its rows and totals with a report from the same CM360 profile, filters and dates. Then expand the history and configure a schedule, commonly daily. Each daily source creates a report per date, plus compatible-field checks, polling, download and cleanup requests. Period reach adds one metadata report and one report per distinct eligible campaign period. Set the schedule and history window with source quotas in mind.

### Troubleshooting

- **OAuth redirect error:** Register the exact callback URI sent to Google for the selected setup path.
- **Expired or revoked authorization:** Reauthorize the connection. Check the OAuth application's publishing status and the authorizing user's continued profile access.
- **HTTP 401 late in a long update:** Unity Catalog hands the connector one access token when the pipeline update starts, and the connector cannot refresh it. Google access tokens usually last about an hour, so a long first load can fail with `Cm360AuthenticationError` after that. Every finished day or group is already committed, so the next update gets a new token and continues from there. To avoid the failure, load a long history in several updates with a short `sync_end_date` range each.
- **403 or rejected fields:** The error names CM360's reason. Rate-limit reasons are retried automatically; other 403s usually mean the authorizing user lost access to `profile_id`. Confirm reporting permissions and access to the profile, then verify that CM360 supports the report's fixed field combination. Metrics are not substituted automatically.
- **CSV locale:** All tables expect English headers. Daily reach currently requires an ISO `Date`; period reach requires English metadata labels and `DD/MM/YYYY - DD/MM/YYYY` range text, with ISO campaign dates. Other export formats fail. Validate the actual profile export before enabling reach tables.
- **Country filter:** Only single `US`, `DE` or `CH` filters are implemented. An accepted country option does not constrain placement rows.
- **Period coverage:** Check `coverage_status`, the metadata discovery window and the source cutoff. NULL reach is different from zero and from the source's `-` marker.
- **Retries and quotas:** HTTP 429, selected 5xx responses and 403 rate-limit reasons (`rateLimitExceeded`, `userRateLimitExceeded`, `quotaExceeded`) use up to five attempts with capped delays. Connection errors and timeouts are retried the same way for GET and DELETE; a POST is not retried after a connection error, because CM360 may already have created the report. File polling is bounded to 60 calls. Other errors fail the current read; a later run retries from the last committed checkpoint.
- **Period timeouts:** For `reach_report_period`, `Cm360SnapshotTimeout` means the snapshot used its 45-minute budget; narrow the advertiser scope or use `reach_report_period_incremental`. For `reach_report_period_incremental`, `Cm360SnapshotTimeout` or `TimeoutError` means one group exceeded its own 30-minute budget; the next update retries that group only. Temporary reports are still deleted after a timeout.
- **Time zone mismatch:** `CM360 report time zone is X but reporting_timezone is Y` means the account reports in X. Set `reporting_timezone` to X; with a zone behind UTC left at the default, the last day would otherwise be read while CM360 is still filling it.
- **Leftover temporary reports:** The connector deletes each temporary report after use. A report can still be left behind when a delete fails (the warning names the `report_id`), when a task is killed before its cleanup runs, or when CM360 created the report but answered with a 5xx. All temporary reports are named `lakeflow-google-cm360-…`. Before the first report in an update (daily tables), and before planning or reading a period table, the connector lists the profile's own reports and deletes those whose name starts with `lakeflow-google-cm360-` and that were last modified more than 24 hours ago, one at a time. A temporary report is never in use for more than 45 minutes, so the sweep can't delete a report that another table in the same pipeline is still using. Reports with other names are never touched. The sweep is best effort: if listing or deleting fails, the connector logs a warning and the read continues. The sweep runs at most once per connector instance.
- **Large exports:** CSV responses and parsed rows are held in driver memory. Nothing splits a large day or a period snapshot into smaller batches; `daily_row_warning_threshold` only logs a warning. If one day needs more memory than the driver has, narrow `advertiser_ids`.

## References

- [CM360 REST API v5](https://developers.google.com/doubleclick-advertisers/rest/v5)
- [Authorize requests](https://developers.google.com/doubleclick-advertisers/authorizing)
- [Create reports](https://developers.google.com/doubleclick-advertisers/guides/create_reports)
- [Run reports](https://developers.google.com/doubleclick-advertisers/guides/run_reports)
- [Download reports](https://developers.google.com/doubleclick-advertisers/guides/download_reports)
- [Lakeflow Community Connectors](https://github.com/databrickslabs/lakeflow-community-connectors)
- [Use community connectors](https://docs.databricks.com/aws/en/ingestion/community-connectors)
- [Install a custom connector](https://docs.databricks.com/aws/en/ingestion/custom-connectors)

Community connectors are maintained by contributors and do not carry official Databricks SLAs, certification or guaranteed compatibility. Distribution retains the upstream LICENSE and NOTICE.
