# Lakeflow Jack Henry jXchange Community Connector

This documentation provides setup instructions and reference information for the Jack Henry jXchange source connector. The connector reads general ledger (GL) data from the jXchange SOAP/XML service gateway.

## Prerequisites

- A financial institution core system running Jack Henry jXchange, with the GL search services (`GLAcctSrch`, `GLHistSrch`) enabled for your consumer.
- The jXchange SOAP endpoint URL supplied by Jack Henry or the institution.
- An API client registered by the institution for your RSA public key, with the client id issued for it.
- The matching RSA private key in PEM format, and the OAuth 2.0 token endpoint that accepts a signed-JWT client assertion.
- The institution's 9-digit routing/transit number.

## Setup

### Required Connection Parameters

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `soap_url` | string | Yes | Full URL of the jXchange SOAP endpoint (host `jx.jackhenry.com` plus the path supplied by Jack Henry). | `https://jx.jackhenry.com/<path>` |
| `token_url` | string | Yes | OAuth 2.0 token endpoint that accepts the signed-JWT client assertion. | `https://<token-host>/oauth/token` |
| `client_id` | string | Yes | API client id created by the financial institution for your public key. | `my-client-id` |
| `private_key` | string (secret) | Yes | RSA private key in PEM format, including the `BEGIN`/`END` lines. Its public key must be registered with the institution. | `-----BEGIN PRIVATE KEY-----...` |
| `inst_rt_id` | string | Yes | 9-digit institution routing/transit number sent with every request. | `123456789` |
| `inst_env` | string | No | Institution environment: `PROD` (default) or `TEST`. | `PROD` |
| `consumer_name` | string | No | Consumer name sent in the jXchange request header. | `MyConsumer` |
| `consumer_prod` | string | No | Consumer product sent in the jXchange request header. | `MyProduct` |
| `jwt_audience` | string | No | Audience claim of the JWT assertion. Defaults to `token_url`. | |
| `key_id` | string | No | Optional key id placed in the JWT header. | |
| `scope` | string | No | OAuth scope. Defaults to `https://jackhenry.com/jx/service-gateway.write`. | |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of table-specific options that may be passed per table. Must be set to exactly the value below. | see below |

This connector supports table-specific options, so `externalOptionsAllowList` is a required connection option. Set it to the full list:

`acct_id_prefixes,page_size,start_date,window_days,lookback_days,memo_post_inc,batch_num,max_records_per_batch`

The connection authenticates machine-to-machine: the connector signs a JWT with your private key and exchanges it for an access token automatically. There is no browser login and no redirect URI to register. You never paste a token.

### How to obtain the parameters

1. Ask the financial institution (or Jack Henry) for the jXchange SOAP URL, the token endpoint, and your institution routing/transit number.
2. Generate an RSA key pair and give the public key to the institution. They create an API client for it and return the `client_id`. Keep the private key (PEM) as the `private_key` value.
3. If the institution assigned a key id, a consumer name/product or a custom audience or scope, provide them through the optional parameters.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `acct_id_prefixes,page_size,start_date,window_days,lookback_days,memo_post_inc,batch_num,max_records_per_batch`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

| Table | Ingestion type | Primary keys | Cursor field |
|---|---|---|---|
| `gl_accounts` | Snapshot | `AcctId`, `BrCode`, `GLCostCtr`, `GLProdCode` | None |
| `gl_account_history` | CDC | `AcctId`, `BrCode`, `GLCostCtr`, `GLProdCode`, `BatchNum`, `SeqNum`, `PostDt` | `PostDt` |

- **`gl_accounts`** lists the GL accounts, with title, type, current balance, branch, cost center, product code and consolidation info. The service requires a filter, so the connector enumerates accounts by account id prefix. Every run re-reads the full list.
- **`gl_account_history`** holds GL transaction history, one row per posted entry. The connector reads `PostDt` in date windows and advances the cursor to the end of each window. Each run re-reads the last few days (`lookback_days`) to pick up late postings; rows are deduplicated on the primary key. Reads stop at the current UTC date. Deletes are not detected.
- `TrnDescArray` in `gl_account_history` is an array of structs, each with a single `Rmk` (remark) string.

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

Both tables:

| Option | Required | Default | Description |
|---|---|---|---|
| `acct_id_prefixes` | No | `0,1,2,3,4,5,6,7,8,9` | Comma-separated account id prefixes used to enumerate accounts (matched as "starts with"). |
| `page_size` | No | `100` | Maximum records requested per SOAP call. |

`gl_account_history` only:

| Option | Required | Default | Description |
|---|---|---|---|
| `start_date` | Yes (first run) | None | First posting date to ingest, `YYYY-MM-DD`. |
| `window_days` | No | `31` | Days of `PostDt` read per batch. |
| `lookback_days` | No | `3` | Days re-read at the start of each run to catch late postings. `0` disables it. |
| `memo_post_inc` | No | `Excl` | Memo-post handling: `Excl` (exclude), `Only`, or `True` (include). |
| `batch_num` | No | None | Optional batch number filter, needed by some providers. |
| `max_records_per_batch` | No | None | Optional soft cap on rows per batch; the window is read day by day and cut only at a `PostDt` boundary. |

`max_records_per_batch` (optional, default unset) caps a batch softly: the connector then fetches the `window_days` window one `PostDt` day at a time and stops after the first day whose rows reach the cap, so the batch is cut only where `PostDt` changes and may exceed the cap by the rows of one day. The remaining days are read by the next batch. Without it, the whole `window_days` window is read in one batch, so `window_days` bounds batch size. A capped read issues one search per account per day.

History is fetched for every account returned by the account listing, so `acct_id_prefixes` also limits which accounts have history ingested.

## Data Type Mapping

| jXchange type | Databricks type |
|---|---|
| Text fields (ids, codes, descriptions, `TrnEntryTime`) | `STRING` |
| Amounts (`CurBal`, `Amt`) | `DECIMAL(38,6)` |
| Whole numbers (`GLTotalLvl`, `BatchNum`, `ImgNum`, `SeqNum`) | `BIGINT` |
| Dates (`EffDt`, `PostDt`) | `DATE` |
| Transaction remarks (`TrnDescArray`) | `ARRAY<STRUCT<Rmk: STRING>>` |

Empty values are returned as `NULL`.

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`):

```json
{
  "pipeline_spec": {
    "connection_name": "my_jxchange_connection",
    "object": [
      {
        "table": {
          "source_table": "gl_accounts",
          "table_configuration": {
            "acct_id_prefixes": "1,2,3",
            "page_size": "100"
          }
        }
      },
      {
        "table": {
          "source_table": "gl_account_history",
          "table_configuration": {
            "start_date": "2024-01-01",
            "window_days": "31",
            "lookback_days": "3",
            "memo_post_inc": "Excl"
          }
        }
      }
    ]
  }
}
```

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start Small**: Begin with a narrow `acct_id_prefixes` list and a recent `start_date` to test your pipeline.
- **Use Incremental Sync**: `gl_account_history` only reads new posting dates after the first run.
- **Set Appropriate Schedules**: History requires one search per account per window, so large charts of accounts and long backfills take many calls. A daily schedule is usually enough.
- **Mind Rate Limits**: The connector retries throttled (HTTP 429), server-error (5xx) and network failures up to 5 times with exponential backoff, then fails the run.

#### Troubleshooting

**Common Issues:**
- **Authentication errors**: Check `client_id`, `token_url`, that the `private_key` is a valid PEM whose public key is registered with the institution, and `jwt_audience`/`scope` if you set them. On an HTTP 401 the connector requests a new token and retries once; a second 401 fails the run.
- **`start_date` required**: Set `start_date` for `gl_account_history` before the first run.
- **SOAP fault or error response**: The error code and description from jXchange are included in the failure message. Check `inst_rt_id`, `inst_env`, and `batch_num` (some providers require it).
- **Missing accounts**: Accounts whose id does not start with a listed prefix are skipped. Adjust `acct_id_prefixes`.

## References

- Jack Henry jXchange developer documentation (https://jackhenry.dev)
- Connector API notes: `jack_henry_jxchange_api_doc.md`
