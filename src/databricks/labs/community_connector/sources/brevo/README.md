# Lakeflow Brevo Community Connector

This documentation provides setup instructions and reference information for the Brevo source connector.

## Prerequisites

- A Brevo (formerly Sendinblue) account.
- A Brevo API key (v3) with access to contacts, lists, email campaigns, senders and transactional email statistics.

## Setup

### Required Connection Parameters

To configure the connector, provide the following parameters in your connector options:

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `api_key` | string | Yes | Brevo API key, sent in the `api-key` request header. | `xkeysib-...` |
| `start_date` | string | No | ISO 8601 UTC timestamp used as the starting point of the first incremental sync of `contacts`, `email_campaigns` and `email_events`. When omitted, `contacts` and `email_campaigns` are read in full and `email_events` starts 30 days back. | `2024-01-01T00:00:00Z` |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of table-specific options that may be passed per table. This connector supports table-specific options, so this connection option is required. Set it to exactly: `window_days,max_records_per_batch,exclude_html_content` | `window_days,max_records_per_batch,exclude_html_content` |

### Obtain the API key

1. Sign in to Brevo and open **Settings → SMTP & API → API Keys** (https://app.brevo.com/settings/keys/api).
2. Click **Generate a new API key**, give it a name, and copy the key. It is shown only once.
3. Use this value as `api_key`.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `window_days,max_records_per_batch,exclude_html_content`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

| Table | Primary key | Ingestion type | Cursor field |
|---|---|---|---|
| `contacts` | `id` | `cdc` | `modifiedAt` |
| `lists` | `id` | `snapshot` | none |
| `email_campaigns` | `id` | `cdc` | `modifiedAt` |
| `senders` | `id` | `snapshot` | none |
| `email_events` | `messageId`, `event`, `date`, `email`, `link` | `append` | `date` |

Notes per table:

- **contacts**: incremental by `modifiedAt` using Brevo's server-side `modifiedSince` filter. Contact `attributes` have an account-specific set of keys, so they are exposed as a map of string to string; non-string values are converted to JSON strings. Deletes are not detected.
- **lists**: full snapshot on every run.
- **email_campaigns**: incremental by `modifiedAt`. Brevo has no modified-since filter for campaigns, so the connector reads all campaigns and keeps those modified after the cursor. Deletes are not detected. `htmlContent` can be large; see `exclude_html_content`.
- **senders**: full snapshot on every run.
- **email_events**: transactional email events (for example delivered, opened, clicked, bounced). Read in day-granular windows. Only fully completed UTC days (before the day the pipeline run started) are read, so today's events arrive on the next day's run and no day is read twice. `link` is an empty string for events without a link, so it can be part of the primary key.

`contacts` and `email_campaigns` do not support limiting the batch size: each run reads the full result set, then advances the cursor to the largest `modifiedAt` seen.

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

Special `table_configuration` options

| Option | Applies to | Required | Description |
|---|---|---|---|
| `window_days` | `email_events` | No | Integer from 1 to 90 (default `30`). Days covered by one request window. Empty windows are skipped within a run; a run stops after the first window that returns events. Brevo limits the events date range to 90 days. |
| `max_records_per_batch` | `contacts`, `email_campaigns`, `email_events` | No | Integer >= 1 (default: not set). `email_events`: stops paging a window once this many events were read, then cuts at the last whole day so a day is never split. `contacts` and `email_campaigns`: Brevo cannot sort them by modification time, so each run still reads everything, then emits at most this many changed rows in `modifiedAt` order, cutting only where `modifiedAt` changes; the rest are delivered by the following runs. A single day or timestamp larger than the cap is returned whole. |
| `exclude_html_content` | `email_campaigns` | No | `true` to skip `htmlContent` in the response and reduce payload size. Default is to include it. |

`lists` and `senders` have no special options.

## Data Type Mapping

| Brevo type | Databricks type |
|---|---|
| Integer (ids, counts) | `LongType` |
| Fractional rate (for example `opensRate`) | `DoubleType` |
| Boolean | `BooleanType` |
| String, including timestamps (UTC strings as returned by the API) | `StringType` |
| Contact `attributes` | `MapType(StringType, StringType)` |
| Array of ids (for example `listIds`) | `ArrayType(LongType)` |
| Nested objects (campaign `sender`, `recipients`, `statistics`; sender `ips`) | `StructType` / `ArrayType(StructType)` |

Timestamp columns such as `createdAt`, `modifiedAt` and `date` are kept as strings.

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Add the tables you want to ingest, with optional table options:

```json
{
  "pipeline_spec": {
    "connection_name": "...",
    "object": [
      {
        "table": {
          "source_table": "contacts",
          "table_configuration": {
            "max_records_per_batch": "1000"
          }
        }
      },
      {
        "table": {
          "source_table": "email_campaigns",
          "table_configuration": {
            "exclude_html_content": "true"
          }
        }
      },
      {
        "table": {
          "source_table": "email_events",
          "table_configuration": {
            "window_days": "7"
          }
        }
      },
      { "table": { "source_table": "lists" } },
      { "table": { "source_table": "senders" } }
    ]
  }
}
```
3. (Optional) Customize the source connector code if needed for special use cases.

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start Small**: Begin by syncing a subset of objects to test your pipeline.
- **Use Incremental Sync**: `contacts`, `email_campaigns` and `email_events` are incremental, which reduces API calls.
- **Set Appropriate Schedules**: `email_events` only ingests completed days, so a daily schedule is sufficient. Each run reads one window of up to `window_days` days that contains events (empty windows are skipped), so a long backlog takes several runs to catch up.
- **Mind rate limits**: the Brevo events endpoint allows 5 requests per minute. On HTTP 429 and 5xx responses, and on connection errors and timeouts, the connector waits (honoring `Retry-After` when sent, otherwise exponential backoff) and retries, making at most 5 attempts per request before failing.

#### Known limitations

- **Late-committed changes to `contacts` and `email_campaigns`**: incremental reads take only rows whose `modifiedAt` is strictly newer than the saved cursor. A row that Brevo commits after a read with a `modifiedAt` equal to or older than that cursor (for example a same-millisecond tie or a delayed commit) is not ingested until the row is modified again. Brevo provides no delete or change feed to recover it; run a full refresh of the table if you need to pick such rows up.
- **Deleted contacts and campaigns** are not detected incrementally.

#### Troubleshooting

**Common Issues:**

- **HTTP 401 / 403**: the API key is invalid, revoked or lacks access. Generate a new key and update the connection. The connector does not refresh credentials.
- **HTTP 429 (rate limit)**: retried automatically up to 5 attempts; reduce schedule frequency or `window_days` if it keeps failing.
- **`Table option ... must be ...` errors**: `window_days` must be 1–90.
- **Recent `email_events` missing**: events from the current UTC day are ingested on the next day's run.
- **Option ignored / rejected**: ensure `externalOptionsAllowList` is set to `window_days,max_records_per_batch,exclude_html_content` on the connection.

## References

- Brevo API reference: https://developers.brevo.com/reference
- Contacts: https://developers.brevo.com/reference/getcontacts-1
- Email campaigns: https://developers.brevo.com/reference/getemailcampaigns-1
- Email events report: https://developers.brevo.com/reference/getemaileventreport-1
