# Lakeflow Infobip Community Connector

This documentation provides setup instructions and reference information for the Infobip source connector. The connector ingests SMS and email message logs and delivery reports from the Infobip platform.

## Prerequisites

- An Infobip account with access to the SMS and/or Email channels.
- An Infobip API key that is allowed to read message logs and delivery reports.
- The account-specific Infobip base URL (shown in the Infobip portal).
- Message logs are only retained by Infobip for 48 hours. Schedule the pipeline often enough that data is ingested before it expires.

## Setup

### Required Connection Parameters

To configure the connector, provide the following parameters in your connector options:

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `api_key` | string | Yes | Infobip API key. It is sent as `Authorization: App <api_key>`. | `<YOUR_API_KEY>` |
| `base_url` | string | Yes | Account-specific Infobip base URL. | `https://api.infobip.com` or `https://<subdomain>.api.infobip.com` |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of table-specific options that can be passed per table. This connector supports table-specific options, so this connection option is required. Set it to exactly: `max_records_per_batch,window_seconds,windows_per_batch,start_timestamp,limit,lookback_seconds` | `max_records_per_batch,window_seconds,windows_per_batch,start_timestamp,limit,lookback_seconds` |

### How to Obtain the Required Parameters

1. Sign in to the [Infobip portal](https://portal.infobip.com/).
2. Open **Developer tools → API keys** and create a new API key. Grant it the scopes needed to read SMS and/or email logs and reports.
3. Copy the API key value into `api_key`.
4. On the portal home page (or the API keys page), find your **base URL**. It looks like `https://api.infobip.com` or `https://<subdomain>.api.infobip.com`. Copy it into `base_url`. If you omit `https://`, the connector adds it.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `max_records_per_batch,window_seconds,windows_per_batch,start_timestamp,limit,lookback_seconds`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

The connector supports a static list of four objects. Use these exact names (lowercase, with underscores) as `source_table`:

| Object | Description | Primary key | Ingestion type | Cursor field |
|---|---|---|---|---|
| `sms_logs` | SMS message logs, including content, price, status and error details. | `messageId` | CDC | `_ingested_at` |
| `sms_delivery_reports` | SMS delivery reports. | `messageId` | Append | None (queue-based) |
| `email_logs` | Email message logs, including sending IP and attempt counts. | `messageId` | CDC | `_ingested_at` |
| `email_delivery_reports` | Email delivery reports. | `messageId` | Append | None (queue-based) |

**Incremental strategy**

- **Logs (`sms_logs`, `email_logs`)**: read in time windows based on `sentAt`. On the first run the connector starts 48 hours back (the Infobip retention limit), or at `start_timestamp` if you set it. Each run advances through a fixed number of windows and stops at the time the run started, so a run never chases newly arriving data. Windows are read in parallel. At the start of each run the connector re-reads the last `lookback_seconds` (default one hour) so that status, `doneAt`, `error` and `price` of recent messages are refreshed. If a response page is full but has no continuation cursor, the window is split and re-read so no records are silently dropped.
- **Delivery reports (`sms_delivery_reports`, `email_delivery_reports`)**: Infobip returns each delivery report only once, and removes it from its queue after it is read. These tables have no time filter and are not read in parallel. Each run drains the queue, up to `max_records_per_batch` records.

Because delivery reports are consumed when they are read, the same Infobip account and channel should not be read by other consumers of the Reports API. Otherwise, either side can miss reports.

**Known limitation:** reports are removed from Infobip when read. The connector keeps the last drained batch in memory so a replay inside the same process returns the same reports, but if the pipeline fails and restarts after reports were consumed and before the batch was committed, those reports are lost. Use `sms_logs` / `email_logs` (which carry the same status, error and price data and can be re-read for 48 hours) when completeness matters.

Delete synchronization is not supported. Log tables are ingested as `cdc` (upsert by `messageId`), so re-read rows replace older versions. Log tables carry a connector-added `_ingested_at` column (UTC read time) that orders the versions of a message, because a re-read message keeps its original `sentAt`. Delivery report tables are append-only.

Notable columns: `status` and `error` are nested structs (group, id, name, description). `price` is a struct with `pricePerMessage` and `currency`. Timestamps such as `sentAt` and `doneAt` are kept as strings in the format returned by Infobip.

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
| `limit` | All tables | `500` | Page size per API request (1 to 1000). |
| `window_seconds` | Log tables | `3600` | Length of each time window, in seconds. |
| `windows_per_batch` | Log tables | `24` | Number of windows read per pipeline run. |
| `start_timestamp` | Log tables | 48 hours before the first run | ISO-8601 timestamp to start the initial load from. Infobip only keeps 48 hours of logs, so earlier values return no extra data. |
| `lookback_seconds` | Log tables | `3600` | Overlap re-read at the start of each run to refresh the final status of recent messages (never reaches back past the 48-hour retention). |
| `max_records_per_batch` | All tables | `5000` | Delivery report tables: maximum number of reports drained from the queue per run. Log tables: limits how many time windows one micro-batch covers (`max_records_per_batch` divided by `limit`, at least 1), and no further windows are read once the cap is reached. This is a best-effort cap: Infobip does not document a result order, so each window is read completely (streamed page by page, not buffered). |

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
                "source_table": "sms_delivery_reports",
                "table_configuration": {
                    "max_records_per_batch": "5000"
                }
            }
        },
        {
            "table": {
                "source_table": "email_logs"
            }
        },
        {
            "table": {
                "source_table": "email_delivery_reports"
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
- **Mind Rate Limits**: The connector retries on HTTP 429 and 5xx responses with backoff. If you hit limits, reduce `windows_per_batch` or raise `window_seconds`.

#### Troubleshooting

**Common Issues:**
- **401 / 403 errors**: Check that the API key is valid, has the required scopes, and that `base_url` matches your account.
- **Empty log tables**: Logs older than 48 hours are not available. Confirm messages were sent in that period and, if set, that `start_timestamp` is not in the future.
- **Missing delivery reports**: Reports are returned only once. If another application reads the same reports queue, this pipeline will not see those reports.
- **Table option ignored or rejected**: Confirm that `externalOptionsAllowList` on the connection includes the option.

## References

- [Infobip API documentation](https://www.infobip.com/docs/api)
- [Infobip SMS: Get outbound SMS message logs](https://www.infobip.com/docs/api/channels/sms/logs-and-status-reports/get-outbound-sms-message-logs)
- [Infobip SMS: Get outbound SMS message delivery reports](https://www.infobip.com/docs/api/channels/sms/sms-messaging/delivery-reports/get-outbound-sms-message-delivery-reports)
- [Infobip Email API](https://www.infobip.com/docs/api/channels/email)
