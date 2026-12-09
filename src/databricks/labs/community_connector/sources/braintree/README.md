# Lakeflow Braintree Community Connector

This documentation provides setup instructions and reference information for the Braintree source connector. It ingests payments data from Braintree (the GraphQL API and the gateway REST API) into Databricks.

## Prerequisites

- A Braintree account (Sandbox or Production) with access to the Control Panel.
- A Braintree API key pair (public key and private key) for a user with permission to read transactions, disputes, customers, subscriptions and merchant accounts.
- Your Braintree **merchant ID** (the gateway merchant ID, not a merchant account ID).
- Network access from the Databricks environment to `payments.braintree-api.com` / `api.braintreegateway.com` (Production) or `payments.sandbox.braintree-api.com` / `api.sandbox.braintreegateway.com` (Sandbox).

## Setup

### Required Connection Parameters

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `merchant_id` | string | yes | Braintree gateway merchant ID (not a merchant account ID). | `abc123merchant` |
| `public_key` | string | yes | Public key of the API key pair. | `x1y2z3...` |
| `private_key` | string | yes | Private key of the API key pair. | `p4q5r6...` |
| `environment` | string | yes | `Sandbox` or `Production`. | `Production` |
| `start_date` | string | no | ISO-8601 timestamp from which `transactions`, `refunds` and `disputes` are first read. When omitted, the first read starts 365 days before the connector starts. | `2024-01-01T00:00:00Z` |
| `externalOptionsAllowList` | string | yes | Comma-separated list of table-specific option names allowed to be passed through. This connector supports table-specific options, so this parameter must be set to the full list below. | `window_seconds,lookback_seconds` |

The full list of supported table-specific options for `externalOptionsAllowList` is:
`window_seconds,lookback_seconds`

### Obtaining the Required Parameters

1. Sign in to the Braintree Control Panel (Sandbox or Production).
2. Open **Settings → API** (or the gear icon → **API**).
3. Copy your **Merchant ID** from the API keys page. Use it as `merchant_id`.
4. Under **API Keys**, generate a new key pair (or use an existing one) and copy the **Public Key** and **Private Key**. Use them as `public_key` and `private_key`.
5. Set `environment` to `Sandbox` or `Production` to match the account the keys were created in. Keys are not valid across environments.

Store the private key securely; do not commit it to source control.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:

1. Follow the **Lakeflow Community Connector** UI flow from the **Add Data** page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `window_seconds,lookback_seconds`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

The connector exposes a static list of tables. The table names are lowercase with underscores, exactly as shown.

| Table | Source API | Ingestion Type | Primary Key | Cursor Field |
|---|---|---|---|---|
| `transactions` | GraphQL | `cdc` | `id` | `createdAt` |
| `refunds` | GraphQL | `cdc` | `id` | `createdAt` |
| `disputes` | GraphQL | `cdc` | `id` | `receivedDate` |
| `customers` | GraphQL | `snapshot` | `id` | none |
| `payment_methods` | GraphQL | `snapshot` | `id` | none |
| `subscriptions` | Gateway REST (XML) | `snapshot` | `id` | none |
| `merchant_accounts` | Gateway REST (XML) | `snapshot` | `id` | none |

### Incremental strategy

- `transactions`, `refunds` and `disputes` are read in sliding time windows over the search timestamp (`createdAt` for transactions and refunds, `receivedDate` for disputes, which Braintree searches by date). Each read processes one window, up to the time the connector started, so a trigger never chases newly arriving data.
- Once per trigger, a lookback range before the cursor is re-read to pick up status changes of older records (for example settlement or dispute status). Records are deduplicated within a read by `id`; use the primary key to merge updates downstream.
- The connector does not detect deletions (no `cdc_with_deletes`).
- `customers`, `payment_methods`, `subscriptions` and `merchant_accounts` are full snapshots on every run.

### Notes on specific tables

- `payment_methods` is read through each customer; the `customer_id` column holds the owning customer's ID.
- `subscriptions` does not include nested transactions; use the `transactions` table for those.
- `subscriptions` and `merchant_accounts` columns use snake_case names (as returned by the gateway REST API), while the GraphQL tables use camelCase names.
- Many nested objects (for example `amount`, `paymentMethodSnapshot`, `statusHistory`, `customFields`) are ingested as structs or arrays.
- The connector does not read deprecated GraphQL fields.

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

These apply to `transactions`, `refunds` and `disputes` only, and must be listed in `externalOptionsAllowList`:

| Option | Required | Default | Description |
|---|---|---|---|
| `window_seconds` | No | `86400` | Size in seconds of each search window. Must be a positive integer. |
| `lookback_seconds` | No | `604800` (7 days) for `transactions` and `refunds`; `10368000` (120 days) for `disputes` | Range before the cursor that is re-read once per trigger to pick up status changes of older records. Must be a positive integer. |

## Data Type Mapping

| Braintree type | Databricks type |
|---|---|
| ID, string, enum, decimal amounts (for example `price`, `discountAmount`) | `STRING` |
| Money object (`value`, `currencyCode`) | `STRUCT<value: STRING, currencyCode: STRING>` |
| ISO-8601 timestamp (`createdAt`, `created_at`, ...) | `TIMESTAMP` |
| Date (`next_billing_date`, ...) | `DATE` |
| Integer (`billing_day_of_month`, `failure_count`, ...) | `BIGINT` |
| Boolean | `BOOLEAN` |
| Nested object | `STRUCT` |
| List | `ARRAY` |

Monetary amounts are kept as strings to preserve exact decimal values.

## How to Run

### Step 1: Clone/Copy the Source Connector Code

Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline

1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Optionally set table-specific options for the incremental tables:

```json
{
  "pipeline_spec": {
      "connection_name": "braintree_connection",
      "object": [
        {
            "table": {
                "source_table": "transactions",
                "table_configuration": {
                    "window_seconds": "86400",
                    "lookback_seconds": "604800"
                }
            }
        },
        {
            "table": {
                "source_table": "customers"
            }
        },
        {
            "table": {
                "source_table": "merchant_accounts"
            }
        }
      ]
  }
}
```

3. (Optional) Customize the source connector code if needed for special use cases.

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start Small**: Begin by syncing a subset of tables (for example `merchant_accounts` and `customers`) to validate your credentials.
- **Set `start_date` for large accounts**: A narrower `start_date` limits the first backfill.
- **Tune windows for backfills**: Each read processes one window and streams it page by page, so `window_seconds` sets the size of each micro-batch; raise it to backfill in fewer batches.
- **Schedule appropriately**: Snapshot tables are fully re-read on each run; schedule them less frequently if the account has many customers or payment methods.
- **Respect rate limits**: The connector retries HTTP 429 and 5xx responses and connection errors up to 5 times with exponential backoff (honoring `Retry-After`, capped at 60 seconds), then fails the run.

#### Troubleshooting

**Common Issues:**

- **Authentication errors (401/403)**: Check that `public_key`, `private_key` and `merchant_id` are correct and that `environment` matches where the keys were created. Authentication errors are not retried.
- **`Invalid environment`**: `environment` must be `Sandbox` or `Production`.
- **Table option ignored or rejected**: Ensure `externalOptionsAllowList` on the connection is set to `window_seconds,lookback_seconds`.
- **Rate limiting or 5xx after retries**: The run fails after 5 retries; re-run later or reduce `window_seconds`.
- **Missing recent records**: Reads are capped at the time the connector started; new records appear on the next trigger.

## References

- [Braintree GraphQL API reference](https://graphql.braintreepayments.com/reference/)
- [Braintree developer documentation](https://developer.paypal.com/braintree/docs)
- [Braintree API keys and authentication](https://developer.paypal.com/braintree/articles/control-panel/important-gateway-credentials)
