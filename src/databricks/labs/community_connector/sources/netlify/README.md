# Lakeflow Netlify Community Connector

This documentation provides setup instructions and reference information for the Netlify source connector. It ingests Netlify account, site, deploy, form and form-submission data through the Netlify REST API (`https://api.netlify.com/api/v1`).

## Prerequisites

- A Netlify account.
- A Netlify Personal Access Token. The token can read every account and site the user belongs to.

## Setup

### Required Connection Parameters

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `api_token` | string (secret) | Yes | Netlify Personal Access Token, sent as a bearer token. | `nfp_xxxxxxxxxxxx` |
| `externalOptionsAllowList` | string | Yes | Comma-separated table-specific option names allowed to pass through. Set to `max_records_per_batch`. | `max_records_per_batch` |

### How to obtain the API token

1. Sign in to Netlify and open **User settings > Applications**.
2. Under **Personal access tokens**, choose **New access token**.
3. Name the token, set an expiry, and copy the value. It is shown only once.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.

Provide `api_token` when creating the connection. The connection can also be created using the standard Unity Catalog API.

## Supported Objects

| Table | Ingestion type | Primary key | Cursor | Notes |
|---|---|---|---|---|
| `accounts` | snapshot | `id` | – | |
| `sites` | cdc | `id` | `updated_at` | |
| `deploys` | cdc | `id` | `updated_at` | Read for every site. `site_id` identifies the parent site. |
| `forms` | snapshot | `id` | – | Read for every site. Snapshot because `submission_count` changes without a timestamp change. |
| `submissions` | append | `id` | `created_at` | Verified (non-spam) submissions, read for every site. `site_id` is added from the parent site. |

Special columns and behavior:

- Fields holding free-form objects (`sites.capabilities`, `forms.fields`, `submissions.data`) are stored as JSON strings.
- Sensitive fields are dropped and never ingested: site `password`, `default_hooks_data` and `build_settings.env`, and deploy `skew_protection_token`.
- The list endpoints have no server-side change filter and no documented sort order. Each run pages through the full listing once (100 records per page), keeps it in memory, and filters on the cursor client-side. Rows that share the stored cursor value are tracked by id in the offset, so none are dropped or repeated. A run does not chase data written after it started; the next run picks it up.
- Deleted objects are not reported by the API. Snapshot tables (`accounts`, `forms`) reflect deletions; incremental tables (`sites`, `deploys`, `submissions`) keep stale rows.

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

These are set inside the `table_configuration` map:

| Option | Required | Description |
|---|---|---|
| `scd_type` | No | `SCD_TYPE_1` (default) or `SCD_TYPE_2`. Only applicable to tables with CDC or SNAPSHOT ingestion mode; the append-only `submissions` table does not support this option. |
| `primary_keys` | No | List of columns to override the connector's default primary keys |
| `sequence_by` | No | Column used to order records for SCD Type 2 change tracking |
| `cluster_by` | No | List of columns to cluster the destination Delta table by (Liquid Clustering). Consumed by the pipeline; not forwarded to the source. |

Netlify-specific table option (applies to `sites`, `deploys` and `submissions`; ignored by the snapshot tables):

| Option | Required | Description |
|---|---|---|
| `max_records_per_batch` | No | Positive integer. Caps rows per batch. It does not reduce memory or API requests: the full listing is read once per run (Netlify has no server-side filter or sort) and held in memory, then served in cursor order. Batches are cut only where the cursor value changes, so a batch can exceed the cap and later rows are deferred to the next batch, never dropped. Unset means no cap. |

## Data Type Mapping

| Netlify (JSON) | Databricks type |
|---|---|
| string (ids, names, URLs) | `STRING` |
| ISO-8601 timestamp string (`created_at`, `updated_at`, ...) | `TIMESTAMP` |
| integer | `BIGINT` |
| boolean | `BOOLEAN` |
| array of strings (e.g. `owner_ids`, `roles_allowed`) | `ARRAY<STRING>` |
| nested object with a known shape (e.g. `accounts.capabilities`) | `STRUCT` |
| free-form object (`sites.capabilities`, `forms.fields`, `submissions.data`) | `STRING` (JSON) |

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`):

```json
{
  "pipeline_spec": {
    "connection_name": "<YOUR_CONNECTION_NAME>",
    "object": [
      { "table": { "source_table": "accounts" } },
      { "table": { "source_table": "sites" } },
      { "table": { "source_table": "deploys" } },
      { "table": { "source_table": "forms" } },
      { "table": { "source_table": "submissions" } }
    ]
  }
}
```

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start Small**: Begin with `accounts` and `sites` to validate the connection before syncing the per-site tables.
- **Set Appropriate Schedules**: `deploys`, `forms` and `submissions` cost one or more requests per site on every run, and every run re-reads the full listing. Avoid very frequent schedules on accounts with many sites.
- **Mind the rate limit**: Netlify allows about 500 requests per minute per token.

#### Troubleshooting

**Common Issues:**

- **Authentication failure (HTTP 401)**: the `api_token` is wrong, expired or revoked. Create a new token and update the connection.
- **Rate limiting (429) and server errors (5xx)**: transient failures, including connection errors and timeouts, are retried automatically (up to 5 attempts) with exponential backoff, honoring `Retry-After`. If they persist, the sync fails; rerun later or lower the schedule frequency.
- **Other API errors**: any other non-success status fails the sync with the HTTP status and a short response excerpt.
- **Missing site data**: a site deleted during a run returns 404 on its per-site endpoint; it is skipped with a warning.
- **Stale rows**: deleted sites, deploys or submissions remain in the incremental tables because the API does not report deletions.

## References

- [Netlify API documentation](https://open-api.netlify.com/)
- [Netlify authentication and personal access tokens](https://docs.netlify.com/api/get-started/#authentication)
