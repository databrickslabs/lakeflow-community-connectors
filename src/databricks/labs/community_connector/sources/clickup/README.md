# Lakeflow ClickUp Community Connector

This documentation provides setup instructions and reference information for the ClickUp source connector. The connector reads data from the ClickUp API v2 (read only).

## Prerequisites

- A ClickUp account with access to the Workspaces (called "teams" in the ClickUp API) you want to ingest. The connector can only read data that the token's user can see.
- A ClickUp personal API token (starts with `pk_`).
- Network access from your Databricks environment to `https://api.clickup.com`.

## Setup

### Required Connection Parameters

To configure the connector, provide the following parameters in your connector options:

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `api_token` | string (secret) | Yes | ClickUp personal API token, sent in the `Authorization` header. | `pk_12345678_ABCDEF...` |
| `externalOptionsAllowList` | string | Yes | Comma-separated list of table-specific option names that may be passed through to the connector. This connector supports table-specific options, so this connection option is required. | `include_archived,max_records_per_batch,lookback_seconds,window_seconds,start_timestamp` |

The full, definitive list of supported table-specific options for `externalOptionsAllowList` is:

`include_archived,max_records_per_batch,lookback_seconds,window_seconds,start_timestamp`

### Obtaining the Required Parameters

1. Sign in to ClickUp.
2. Click your avatar and open **Settings**.
3. Open **Apps** (in some plans, **ClickUp API**).
4. Under **API Token**, click **Generate** (or **Regenerate**) and copy the token. It starts with `pk_`.
5. Use this value as the `api_token` connection option. Store it as a secret and never commit it to source control.

The token acts as the user who generated it, so use an account (for example, a service account) that has access to all the Workspaces, Spaces and Lists you want to ingest.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:

1. Follow the **Lakeflow Community Connector** UI flow from the **Add Data** page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `include_archived,max_records_per_batch,lookback_seconds,window_seconds,start_timestamp`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

The connector exposes a static list of tables: `teams`, `spaces`, `folders`, `lists`, `tasks` and `time_entries`. Table names are lowercase, exactly as shown.

| Table | Description | Primary key | Ingestion type | Cursor field |
|---|---|---|---|---|
| `teams` | Workspaces the token can access, including their members. | `id` | Snapshot | n/a |
| `spaces` | Spaces in every accessible Workspace. | `id` | Snapshot | n/a |
| `folders` | Folders in every Space. | `id` | Snapshot | n/a |
| `lists` | Lists in every Space, both folderless Lists and Lists inside Folders. | `id` | Snapshot | n/a |
| `tasks` | Tasks (including subtasks and closed tasks) from every List. | `id` | CDC (incremental) | `date_updated` |
| `time_entries` | Time tracking entries for the members of each Workspace. | `id` | CDC (incremental) | `start` |

Notes:

- **Snapshot tables** (`teams`, `spaces`, `folders`, `lists`) are fully re-read on every run.
- **`tasks`** is read incrementally by `date_updated`. Once per pipeline run (not on every batch), the first read re-reads a window before the saved position (see `lookback_seconds`) and emits those rows again, so late updates are not missed; duplicates are removed by `id`. The first run reads all tasks unless `start_timestamp` is set. Both active and archived tasks are always requested for every List that is read, so archiving a task updates its row. Tasks of archived Lists, Folders and Spaces are only read when `include_archived` is `true`.
- **`time_entries`** is read in time windows by entry start time (`start`). The first run starts 30 days before the pipeline run (or at `start_timestamp`), and each batch reads one window forward (30 days by default, see `window_seconds`), never past the time the run started. Once per pipeline run, the first read also re-reads `lookback_seconds` before the saved position (7 days by default); entries edited later than that are not picked up, because the API cannot filter by modification time. Entries are fetched for the members of each Workspace (in batches of 50 ids), plus one request per window without a member filter so the token owner's own entries are always returned. If ClickUp refuses the member filter (HTTP 401 or 403, for tokens that are not Owner or Admin), only the token owner's entries are read for that Workspace and a warning is logged. Results are de-duplicated on `id`.
- The connector does not detect deleted records. Deleted tasks or time entries are not removed from the destination.
- Archived items are skipped unless `include_archived` is set to `true`.

Special columns:

- `spaces.team_id` is the owning Workspace id. `spaces.features` is a JSON string.
- `folders.space_id` and `lists.space_id` / `lists.folder_id` give the parent hierarchy; `lists.folder_id` is null for folderless Lists.
- `tasks.custom_fields[].type_config` and `tasks.custom_fields[].value` are JSON strings because their shape depends on the field type.
- Task and time-entry dates and durations (`date_created`, `date_updated`, `start`, `end`, `duration`, `at` and similar) are epoch milliseconds stored as integers.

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
| `include_archived` | `spaces`, `folders`, `lists`, `tasks` | `false` | `true` or `false`. When `true`, archived Spaces, Folders and Lists are included (and the tasks they contain). |
| `max_records_per_batch` | `tasks`, `time_entries` | none (no cap) | Positive integer. Opt-in cap on new rows per batch. Rows are ordered by `date_updated` (`tasks`) or entry start time (`time_entries`) and the batch ends only where that value changes, so rows sharing a value are never split and a batch can exceed the cap. Deferred rows are read in the next batch. For `tasks`, each List is requested in ascending `date_updated` order and paging stops once enough rows are held, so memory stays bounded; if the API does not return ascending order the List is read in full. Without the option each run reads everything available (`tasks`) or one full window (`time_entries`). |
| `lookback_seconds` | `tasks`, `time_entries` | `300` for `tasks`; `604800` (7 days) for `time_entries` | Non-negative integer. At the start of each pipeline run, re-reads this many seconds before the saved position to catch late changes. |
| `window_seconds` | `time_entries` | `2592000` (30 days) | Positive integer. Length of the time window read per run. |
| `start_timestamp` | `tasks`, `time_entries` | none (`tasks`: all tasks; `time_entries`: 30 days back) | Where the first run starts. Epoch milliseconds or an ISO 8601 timestamp (for example `2024-01-01T00:00:00Z`). Ignored once the pipeline has a saved position. |

## Data Type Mapping

| ClickUp type | Databricks type |
|---|---|
| String ids (`id`, `team_id`, `space_id`, ...) | `STRING` |
| Text, colors, urls | `STRING` |
| Boolean flags | `BOOLEAN` |
| Integer ids and counts | `BIGINT` |
| Timestamps and durations (epoch milliseconds) | `BIGINT` |
| Task `points` | `DOUBLE` |
| Objects (status, creator, priority, list, folder, space, ...) | `STRUCT` |
| Arrays (members, assignees, tags, statuses, custom fields) | `ARRAY` |
| Free-form values (`spaces.features`, custom field `type_config` and `value`) | `STRING` containing JSON |

Empty objects returned by the API are stored as null.

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline
1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Add the tables you want to ingest, with optional table-specific options:

```json
{
  "pipeline_spec": {
    "connection_name": "<YOUR_CLICKUP_CONNECTION>",
    "object": [
      {
        "table": {
          "source_table": "teams"
        }
      },
      {
        "table": {
          "source_table": "lists",
          "table_configuration": {
            "include_archived": "true"
          }
        }
      },
      {
        "table": {
          "source_table": "tasks",
          "table_configuration": {
            "start_timestamp": "2024-01-01T00:00:00Z",
            "lookback_seconds": "600",
            "include_archived": "false"
          }
        }
      },
      {
        "table": {
          "source_table": "time_entries",
          "table_configuration": {
            "start_timestamp": "2024-01-01T00:00:00Z",
            "window_seconds": "604800"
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

- **Start Small**: Begin by syncing `teams`, `spaces` and `lists` to verify access, then add `tasks` and `time_entries`.
- **Use Incremental Sync**: `tasks` and `time_entries` are incremental and reduce API calls compared with a full re-read.
- **Set `start_timestamp`** for large Workspaces so the first `tasks` or `time_entries` run does not read the entire history.
- **Set Appropriate Schedules**: Tasks are fetched List by List, so Workspaces with many Lists make many API calls per run. Balance freshness against ClickUp's API rate limits.
- **Backfilling `time_entries`**: Each run reads at most one window, so schedule the pipeline repeatedly (or use a smaller `window_seconds`) until it catches up.

#### Troubleshooting

**Common Issues:**

- **401 / authentication errors**: The `api_token` is missing, wrong or revoked. Regenerate it in ClickUp settings and update the connection.
- **403 or missing data**: The token's user cannot see the Space, List or Workspace. Grant that user access in ClickUp.
- **Rate limiting (429) and temporary server errors (5xx)**: The connector retries up to 5 attempts in total, waiting between attempts (honoring `Retry-After` when ClickUp sends it), then fails the run. Reduce the schedule frequency or the number of tables per pipeline if this recurs.
- **Option not applied**: Make sure the option name is in `externalOptionsAllowList` on the connection.
- **Invalid option value**: `include_archived` must be `true` or `false`; `lookback_seconds` must be a non-negative integer; `window_seconds` and `max_records_per_batch` must be integers greater than zero; `start_timestamp` must be epoch milliseconds or an ISO 8601 timestamp.
- **Deleted records still present**: Deletes are not synced.

## References

- [ClickUp API v2 documentation](https://developer.clickup.com/reference)
- [ClickUp API authentication](https://developer.clickup.com/docs/authentication)
