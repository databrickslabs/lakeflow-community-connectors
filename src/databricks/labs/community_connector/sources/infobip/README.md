# Lakeflow Infobip Community Connector

This documentation provides setup instructions and reference information for the Infobip source connector. The connector ingests SMS and email message logs from the Infobip platform.

## Prerequisites

- An Infobip account with access to the SMS and/or Email channels.
- An Infobip API key that is allowed to read SMS and/or email message logs.
- The account-specific Infobip base URL (shown in the Infobip portal).
- Message logs are only retained by Infobip for 48 hours. Schedule the pipeline often enough that data is ingested before it expires.

## Setup

### Required Connection Parameters

To configure the connector, provide the following parameters in your connector options:

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `api_key` | string | Yes | Infobip API key. It is sent as `Authorization: App <api_key>`. | `<YOUR_API_KEY>` |
| `base_url` | string | Yes | Account-specific Infobip base URL. | `https://api.infobip.com` or `https://<subdomain>.api.infobip.com` |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of table-specific options that can be passed per table. This connector supports table-specific options, so this connection option is required. Set it to exactly: `window_seconds,windows_per_batch,start_timestamp,limit,lookback_seconds` | `window_seconds,windows_per_batch,start_timestamp,limit,lookback_seconds` |

### How to Obtain the Required Parameters

1. Sign in to the [Infobip portal](https://portal.infobip.com/).
2. Open **Developer tools → API keys** and create a new API key. Grant it the scopes needed to read SMS and/or email logs.
3. Copy the API key value into `api_key`.
4. On the portal home page (or the API keys page), find your **base URL**. It looks like `https://api.infobip.com` or `https://<subdomain>.api.infobip.com`. Copy it into `base_url`. If you omit `https://`, the connector adds it.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `window_seconds,windows_per_batch,start_timestamp,limit,lookback_seconds`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

The connector supports a static list of two objects. Use these exact names (lowercase, with underscores) as `source_table`:

| Object | Description | Primary key | Ingestion type | Cursor field |
|---|---|---|---|---|
| `sms_logs` | SMS message logs, including content, price, status and error details. | `messageId` | CDC | `_ingested_at` |
| `email_logs` | Email message logs, including sending IP and attempt counts. | `messageId` | CDC | `_ingested_at` |

Delivery reports (`/sms/3/reports`, `/email/1/reports`) are not included. Infobip removes each report from its queue when it is read, and a failed pipeline run can make the framework read the same offset again, so a report can be lost. The `status`, `error` and `price` fields of the log tables carry the same delivery outcome, and the logs can be re-read for 48 hours.

**Incremental strategy**

- **Logs (`sms_logs`, `email_logs`)**: read in time windows based on `sentAt`. On the first run the connector starts 48 hours back (the Infobip retention limit), or at `start_timestamp` if you set it. Each run advances through `windows_per_batch` windows and stops at the time the run started, so a run never chases newly arriving data. A micro-batch has no record cap: on a busy account, lower `window_seconds` or `windows_per_batch` to keep each micro-batch small. Windows are read in parallel. At the start of each run the connector re-reads the last `lookback_seconds` (default one hour) so that status, `doneAt`, `error` and `price` of recent messages are refreshed. If a response page is full but has no continuation cursor, the window is split and re-read so no records are silently dropped.

Delete synchronization is not supported. Log tables are ingested as `cdc` (upsert by `messageId`), so re-read rows replace older versions. Log tables carry a connector-added `_ingested_at` column that orders the versions of a message, because a re-read message keeps its original `sentAt`. All windows of one trigger share one `_ingested_at` value, the time the trigger's connector started, so the order does not depend on the clock of the executor that reads a window.

If the stored cursor is older than the 48-hour retention (for example after a long pause), the connector logs a warning with the range that is no longer available and continues from the retention limit.

Notable columns: `status` and `error` are nested structs (group, id, name, description). In `sms_logs`, the message text is `content.text` and the account ids are in the `platform` struct (`entityId`, `applicationId`); the phone numbers are `sender` and `destination`. `price` is a struct with `pricePerMessage` and `currency`. Timestamps such as `sentAt` and `doneAt` are kept as strings in the format returned by Infobip.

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

All of these are optional. They must be listed in `externalOptionsAllowList` on the connection.

| Option | Applies to | Default | Description |
|---|---|---|---|
| `limit` | Log tables | `1000` | Page size per API request (1 to 1000). |
| `window_seconds` | Log tables | `3600` | Length of each time window, in seconds. |
| `windows_per_batch` | Log tables | `24` | Number of windows read per pipeline run. This is the only bound on a run: the record count of a run is not capped, because a window's size is not known until it is read. |
| `start_timestamp` | Log tables | 48 hours before the first run | ISO-8601 timestamp to start the initial load from. Infobip only keeps 48 hours of logs, so earlier values return no extra data. |
| `lookback_seconds` | Log tables | `3600` | Overlap re-read at the start of each run to refresh the final status of recent messages (never reaches back past the 48-hour retention). A message is re-read until it is about `lookback_seconds` old, so set this to at least the time a status takes to become final; a message still `PENDING` when it leaves the window keeps that status. A longer lookback re-reads and rewrites each row about `lookback_seconds` divided by the schedule interval times, so it costs more requests and writes. |

## Data Type Mapping

| Infobip type | Databricks type |
|---|---|
| String (IDs, phone numbers, text, timestamps) | `STRING` |
| Integer (counts, IDs, codes) | `BIGINT` |
| Decimal (`pricePerMessage`) | `DOUBLE` |
| Boolean (`error.permanent`) | `BOOLEAN` |
| Object (`status`, `error`, `price`, `content`) | `STRUCT` |

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Add the tables you want to ingest, with optional per-table settings:

```json
{
  "pipeline_spec": {
      "connection_name": "<YOUR_CONNECTION_NAME>",
      "object": [
        {
            "table": {
                "source_table": "sms_logs",
                "table_configuration": {
                    "window_seconds": "3600",
                    "windows_per_batch": "24"
                }
            }
        },
        {
            "table": {
                "source_table": "email_logs"
            }
        }
      ]
  }
}
```
3. (Optional) Customize the source connector code if needed for special use cases.

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start Small**: Begin by syncing one channel (for example `sms_logs`) to test your pipeline.
- **Use Incremental Sync**: Reduces API calls and improves performance.
- **Schedule Frequently**: Infobip keeps logs for only 48 hours, so run the pipeline at least daily. Run more often for fresher data.
- **Mind Rate Limits**: The connector retries on HTTP 429 and 5xx responses with jittered exponential backoff. A `Retry-After` header is honoured up to 60 seconds, and each retry is logged. If you hit limits, reduce `windows_per_batch` or raise `window_seconds`.

#### Troubleshooting

**Common Issues:**
- **401 / 403 errors**: Check that the API key is valid, has the required scopes, and that `base_url` matches your account.
- **Empty log tables**: Logs older than 48 hours are not available. Confirm messages were sent in that period and, if set, that `start_timestamp` is not in the future.
- **Table option ignored or rejected**: Confirm that `externalOptionsAllowList` on the connection includes the option.

## References

- [Infobip API documentation](https://www.infobip.com/docs/api)
- [Infobip SMS: Get outbound SMS message logs](https://www.infobip.com/docs/api/channels/sms/logs-and-status-reports/get-outbound-sms-message-logs)
- [Infobip Email API](https://www.infobip.com/docs/api/channels/email)
