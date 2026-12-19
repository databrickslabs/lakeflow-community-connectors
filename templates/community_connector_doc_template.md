# Lakeflow {{ source name }} Community Connector

This documentation provides setup instructions and reference information for the {{ source name }} source connector.

## Prerequisites
<Please list the prerequisites required to use this connector>
<Example: An account with admin permissions, read permissions, etc.>
<Example: API token or username/password credentials for the account>

## Setup

### Required Connection Parameters

To configure the connector, provide the following parameters in your connector options:
<List the parameters with name, type, whether required, description, and example in a table>
<If the connector uses OAuth (the connector_spec.yaml declares a `connection.oauth` block), the parameters are the OAuth app identity — typically `client_id` and `client_secret` — NOT a token. State that the connection obtains the access token automatically; the user never pastes a token. Describe the user experience in plain terms (e.g. "creating the connection opens a browser to sign in and authorize") — do NOT name the internal flow (`u2m` / `m2m` / `u2m_per_user`); users don't configure it. Only present a flow choice if the connector supports more than one and the user must pick.>
<If this connector supports any extra table-specific options (such as options that must be set per table when reading data), list every allowed option name here as a comma-separated string. 
Document these in the `externalOptionsAllowList` connection option. 
If there are such table-specific options, clearly state that `externalOptionsAllowList` is a required connection option, and provide the full, definitive list of all supported options — do not mark this option as optional or provide a sample value.
If no extra table-specific options are supported, make it clear that `externalOptionsAllowList` does not need to be included as a connection parameter.>

### <Add a section describing how to obtain the required parameters>
<For OAuth connectors, describe how to register an OAuth app in the source system: where to create it, which redirect URI to register (the connection flow uses a localhost loopback redirect), the scopes to grant, and where to copy the client_id / client_secret.>

### Create a Unity Catalog Connection 
A Unity Catalog connection for this connector can be created in two ways via the UI:
1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page
2. Select any existing Lakeflow Community Connector connection for this source or create a new one. 
3. <Identify any extra table-specific options that can be configured (especially any that are required). List these option names as a comma-separated string in the `externalOptionsAllowList`. Do this for the specific source.>

The connection can also be created using the standard Unity Catalog API.

<For OAuth connectors with an interactive login, note that creating the connection opens a browser for the user to sign in and authorize; the user supplies only client_id / client_secret.>


## Supported Objects
<Describe which objects are supported by this connector.>
<When listing supported object names, specify them using the exact casing required by the implementation.>
<If only a static list of objects is supported, list all of them. Otherwise, describe the supported objects by category or provide a general description>
<Describe the primary key columns of each object, if available>
<Describe the incremental ingestion strategy and cursor field for objects that support incremental reads>
<If the connector supports delete synchronization (cdc_with_deletes), list which objects support it and explain how deleted records are detected (e.g., archived flag, soft delete endpoint)>
<You don't need to describe the full schema, but highlight any special columns that require attention.>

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
<Describe the source specific required and optional configurations needed for each object>


## Data Type Mapping
<Describe the type mapping between the source system and the ingested table in Databricks using a table format.>


## How to Run

### Step 1: Create the Pipeline
1. In your Databricks workspace, click **+New** > **Add or upload data**, then select <Source Name> under **Community and custom connectors**.
2. Follow the ingestion wizard. It installs the connector, then asks for the connection, the tables to ingest, the destination and the schedule.
3. <If an object can have extra configurable options, describe how to set them in the wizard.>

To run the connector from its source code instead, add this repository to your workspace as a Git folder and point a pipeline at `src/ingest.py`. See [Run a connector from a Git folder](https://github.com/databrickslabs/lakeflow-community-connectors#run-a-connector-from-a-git-folder). In that case, set the tables and their options in the `pipeline_spec` in `ingest.py`, for example:
```json
{
  "pipeline_spec": {
      "connection_name": "...",
      "objects": [
        {
            "table": {
                "source_table": "<YOUR_TABLE_NAME>",
                "table_configuration": {
                    "<option_a>": "...",
                    "<option_b>": "...",
                }
            }
        },
        {
            "table": {...}
        }
      ]
  }
}
```

### Step 2: (Optional) Customize the Connector
Customize the source connector code if needed for special use cases, and run it from a Git folder as described above.

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start Small**: Begin by syncing a subset of objects to test your pipeline
- **Use Incremental Sync**: Reduces API calls and improves performance
- **Set Appropriate Schedules**: Balance data freshness requirements with API usage limits
- <Add other relevant considerations, such as API rate limits, when applicable to the source>

#### Troubleshooting

**Common Issues:**
<List common issues, if any. Examples: authentication errors, rate limiting, missing data>


## References
<List documentation references>