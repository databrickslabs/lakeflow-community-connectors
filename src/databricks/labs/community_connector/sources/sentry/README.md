# Lakeflow Sentry Community Connector

This documentation provides setup instructions and reference information for the Sentry source connector. It ingests data from the Sentry Web API into Databricks.

## Prerequisites

- A Sentry organization (sentry.io, a regional instance such as `de.sentry.io`, or a self-hosted Sentry).
- A Sentry auth token (Internal Integration token, or an organization or personal token) with read access to the data you ingest. Scopes: `org:read`, `event:read`, `project:releases`, `member:read`.
- Network access from your Databricks environment to your Sentry host.

## Setup

### Required Connection Parameters

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `auth_token` | string (secret) | Yes | Sentry auth token with the read scopes listed above. | `sntrys_...` |
| `organization` | string | Yes | Organization slug. | `my-org` |
| `hostname` | string | No | Bare Sentry host (no scheme, path or trailing slash; an optional `:port` is allowed) for self-hosted or regional instances. Defaults to `sentry.io`. Other values are rejected. | `de.sentry.io` |
| `projects` | string | No | Comma-separated project slugs that restrict the `issues` and `releases` tables (numeric project ids are also accepted). For `releases` the slugs are resolved to project ids with one extra call to the projects endpoint. Empty means all projects the token can access. | `backend,web` |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of table-specific option names allowed to pass through to the connector. This connector supports a table-specific option, so this must be set to exactly: `start_timestamp,max_records_per_batch,window_seconds` | `start_timestamp,max_records_per_batch,window_seconds` |

### Obtaining the Required Parameters

1. In Sentry, go to **Settings → Developer Settings → Custom Integrations** and create an **Internal Integration** (or use an organization/personal auth token).
2. Grant read permissions: Organization **Read** (`org:read`), Issue & Event **Read** (`event:read`), Release **Admin/Read** (`project:releases`), and Member **Read** (`member:read`).
3. Copy the generated token and use it as `auth_token`.
4. Use the slug shown in your Sentry URL (`https://sentry.io/organizations/<slug>/`) as `organization`.
5. For self-hosted or regional Sentry, set `hostname` (for example `de.sentry.io`).

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `start_timestamp,max_records_per_batch,window_seconds` (required so the table-specific option can be passed through).

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

| Table | Primary key | Ingestion type | Cursor field |
|---|---|---|---|
| `projects` | `id` | snapshot | n/a |
| `teams` | `id` | snapshot | n/a |
| `organization_members` | `id` | snapshot | n/a |
| `issues` | `id` | cdc | `lastSeen` |
| `releases` | `id` | append | `dateCreated` |

- **Snapshot tables** (`projects`, `teams`, `organization_members`) are fully re-read on every run.
- **`issues`** is read incrementally: only issues whose `lastSeen` is after the stored cursor are fetched, and the cursor advances to the newest `lastSeen`. Issues are read per project (all accessible projects, or those listed in `projects`). The first read after a run starts looks back 60 seconds before the stored cursor to catch late-indexed issues; the overlap rows are upserted by `id`, and the stored offset also carries a `seq` counter so that batch is kept even when no newer issue exists. **Limitations:** status, assignee, priority, merge or archive changes that do not bump `lastSeen` are not picked up until the issue has a new event, so such issues can keep a stale status; deleted or merged issues are never removed (no delete synchronization).
- **`releases`** is read incrementally by `dateCreated` and appended. Changes to an existing release after it was ingested are not re-read. Releases are requested without a `status` filter, so Sentry's server default applies and archived releases are likely not ingested. A release created at exactly the stored cursor timestamp but committed after the cursor advanced is not re-read. Releases can be limited with `projects`.
- Releases never go past the time the connector was created for that run (`end` is sent). `issues` has no upper bound: a run may read issues newer than that time, and the next run starts from the newest `lastSeen` seen.
- Without `start_timestamp`, the first run reads all history (for `releases`, all open releases).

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

| Option | Required | Description |
|---|---|---|
| `scd_type` | No | `SCD_TYPE_1` (default) or `SCD_TYPE_2`. Only applicable to tables with CDC or SNAPSHOT ingestion mode; APPEND_ONLY tables do not support this option. |
| `primary_keys` | No | List of columns to override the connector's default primary keys |
| `sequence_by` | No | Column used to order records for SCD Type 2 change tracking |
| `cluster_by` | No | List of columns to cluster the destination Delta table by (Liquid Clustering). Consumed by the pipeline; not forwarded to the source. |

Special `table_configuration` options

| Option | Required | Applies to | Description |
|---|---|---|---|
| `start_timestamp` | No | `issues`, `releases` | ISO-8601 timestamp (for example `2024-01-01T00:00:00Z`) from which the first run starts reading. Ignored once a cursor has been stored. An invalid value causes an error. |
| `max_records_per_batch` | No | `issues`, `releases` | Positive integer. Opt-in cap on rows per batch. Sentry returns newest-first, so each call reads the whole window, sorts it ascending by cursor and returns at most this many rows, extended to the end of the last cursor value so no rows sharing it are split. Remaining rows are returned by the following calls. Unset means one batch with everything. When a cursor exists (stored or from `start_timestamp`) each call reads only `window_seconds` of data at a time and skips empty windows, so API work per call stays bounded; on a first run without a cursor the whole history is still read in one pass, so set `start_timestamp` together with this option. |
| `window_seconds` | No | `issues`, `releases` | Positive integer, default `86400`. Window size used together with `max_records_per_batch`; ignored without it. |

## Data Type Mapping

| Sentry type | Databricks type |
|---|---|
| String / ID | `STRING` |
| Boolean | `BOOLEAN` |
| Integer counts (`count`, `userCount`, `memberCount`, release `id`, etc.) | `LONG` |
| Float (`seerFixabilityScore`) | `DOUBLE` |
| ISO-8601 datetime | `TIMESTAMP` |
| Array | `ARRAY<...>` |
| Nested object (`project`, `assignedTo`, `metadata`, `lifetime`, `user`, `versionInfo`, ...) | `STRUCT<...>` |

Notes: `issues.id` and `projects.id` are strings; `releases.id` is a long. Issue statistics series are not ingested.

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`):

```json
{
  "pipeline_spec": {
    "connection_name": "my_sentry_connection",
    "object": [
      {
        "table": {
          "source_table": "issues",
          "table_configuration": {
            "start_timestamp": "2024-01-01T00:00:00Z"
          }
        }
      },
      {
        "table": {
          "source_table": "releases",
          "table_configuration": {
            "start_timestamp": "2024-01-01T00:00:00Z"
          }
        }
      },
      { "table": { "source_table": "projects" } },
      { "table": { "source_table": "teams" } },
      { "table": { "source_table": "organization_members" } }
    ]
  }
}
```

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start Small**: Begin with `projects` and `teams`, then add `issues` and `releases`.
- **Use `start_timestamp`**: Bound the initial backfill of `issues` and `releases` on large organizations.
- **Use `projects`**: Restrict `issues` and `releases` to the projects you need to reduce API calls.
- **Set Appropriate Schedules**: Balance freshness with Sentry API rate limits.

#### Troubleshooting

**Common Issues:**
- **401/403 errors**: The token is invalid or lacks a required scope. Check the scopes listed under Prerequisites.
- **404 errors**: Check `organization`, `hostname` and any slugs in `projects`.
- **Rate limiting (429) and server errors (5xx)**: Requests are retried up to 5 times with exponential backoff (honoring `Retry-After`, capped at 60 seconds); after that the run fails with the API error. Other 4xx errors are not retried. Re-run later or reduce scope.
- **Invalid timestamp**: `start_timestamp` must be ISO-8601.

## References

- Sentry API documentation: https://docs.sentry.io/api/
- Projects: https://docs.sentry.io/api/organizations/list-an-organizations-projects/
- Teams: https://docs.sentry.io/api/teams/list-an-organizations-teams/
- Issues: https://docs.sentry.io/api/events/list-a-projects-issues/
- Releases: https://docs.sentry.io/api/releases/list-an-organizations-releases/
- Members: https://docs.sentry.io/api/organizations/list-an-organizations-members/
