# Lakeflow ArcGIS Feature Service Community Connector

Ingests the layers and tables of an ArcGIS Feature Service into Databricks. Works with
ArcGIS Online and ArcGIS Enterprise.

- **Dynamic discovery**: every layer and table in the service becomes a source table.
- **Incremental reads**: `cdc` on the edit date for layers with editor tracking, `append` on
  `OBJECTID` otherwise.
- **Geometry**: optional, as GeoJSON (default) or Esri JSON.

## Prerequisites

- The URL of a Feature Service, for example
  `https://services.arcgis.com/<org>/arcgis/rest/services/<name>/FeatureServer`.
- For a secured service, an ArcGIS API key or access token that can query its layers.
- Layers whose `advancedQueryCapabilities.supportsOrderBy` is not `false` (true for hosted
  feature layers and for ArcGIS Enterprise 10.3 and later).

## Setup

### Required Connection Parameters

| Parameter | Type | Required | Description | Example |
|---|---|---|---|---|
| `service_url` | string | Yes | Feature Service root URL. Must use `https` when `token` is set. Redirects are not followed, so use the final address | `https://services.arcgis.com/<org>/arcgis/rest/services/<name>/FeatureServer` |
| `token` | string (secret) | No | API key or access token. Sent in the `X-Esri-Authorization` header, never in the URL. Omit for public services | `<ARCGIS_API_KEY>` |
| `timeout` | string | No | HTTP timeout per request, in seconds. Default `30` | `60` |
| `max_retries` | string | No | Retries per request for HTTP 429/500/502/503/504, connection errors, and ArcGIS error bodies with those codes, with exponential backoff that honours `Retry-After`. All kinds count against this one limit. Default `5` | `5` |
| `externalOptionsAllowList` | string | Yes | Table options the pipeline may pass through | `where,out_fields,return_geometry,geometry_format,out_sr,page_size,max_records_per_batch,start_date,start_objectid,lookback_ms` |

`service_url` and `token` are read only from the connection. Table configuration cannot
override them, so a pipeline author who can use the connection cannot point its token at
another host.

### Obtain a Token

For production, create an **API key** in the
[ArcGIS Location Platform dashboard](https://location.arcgis.com/) or in your ArcGIS portal
(**Content → New item → Developer credentials**). Give it access to the Feature Service items
you ingest.

For a short-lived token from a named user:

```bash
curl -X POST "https://www.arcgis.com/sharing/rest/generateToken" \
  -d "username=YOUR_USERNAME" -d "password=YOUR_PASSWORD" \
  -d "client=referer" -d "referer=https://your-app.example.com" \
  -d "expiration=120" -d "f=json"
```

Generated tokens expire (2 hours by default, 2 weeks at most), so prefer an API key for
scheduled pipelines. Store the token in the Unity Catalog connection, not in notebooks or
pipeline specifications.

### Create a Unity Catalog Connection

Follow the Lakeflow Community Connector flow from **Add Data**, select the ArcGIS connector
code, and create or select a connection. Set `service_url`, set `token` if the service is
secured, and set `externalOptionsAllowList` to the value in the table above. One connection
covers one Feature Service.

## Supported Objects

Tables are discovered from the service root:

| Table name | Source | Ingestion type | Primary key | Cursor |
|---|---|---|---|---|
| `layer_<id>_<name>` | Feature layer (with geometry) | `cdc` with editor tracking in UTC, else `append` | `objectIdField` (usually `OBJECTID`) | edit date field (`cdc`) or `OBJECTID` (`append`) |
| `table_<id>_<name>` | Non-spatial table | `cdc` with editor tracking in UTC, else `append` | `objectIdField` | edit date field (`cdc`) or `OBJECTID` (`append`) |

`<name>` is the layer name lower-cased, with runs of non-alphanumeric characters replaced by
`_`. In the simulator's sample service, layer 0 `Park Assets` becomes `layer_0_park_assets`,
layer 1 `Trails` becomes `layer_1_trails` and table 2 `Inspections` becomes `table_2_inspections`.
Group layers are skipped. Columns come
from each layer's `fields`, plus a `geometry` column for layers with geometry. A table is
found by its id, so a pipeline keeps working after the layer is renamed in ArcGIS: `layer_0`,
`layer_0_park_assets` and `layer_0_<old name>` all read layer 0.

**Ingestion type comes from editor tracking.** A layer is read as `cdc` only when it has editor
tracking (`editFieldsInfo.editDateField`) and its dates are in UTC (no `dateFieldsTimeReference`,
or one set to UTC). Other date fields are not used as a cursor, because a field the application
maintains can be empty on insert. Turning editor tracking on or off, or changing the time zone of
the layer's dates, changes a table between `append` and `cdc`; the next read then stops with an
error asking for a full refresh of that table.

**Deletes are not captured.** A feature deleted in ArcGIS stays in the destination table. The
connector reads through the layer's `query` operation, which only returns features that still
exist; ArcGIS reports deletes only on services with change tracking (`extractChanges`) or
archiving (`queryForDeletes`) enabled, which this connector does not use. To drop deleted
features, run a full refresh of the table.

## Table Configurations

### Source & Destination

| Option | Required | Description |
|---|---|---|
| `source_table` | Yes | A table name from the list above |
| `destination_catalog` | No | Target catalog |
| `destination_schema` | No | Target schema |
| `destination_table` | No | Target table name (defaults to `source_table`) |

### ArcGIS Options

Set these in `table_configuration`. Values may be strings or JSON literals (`false`, `500`).

| Option | Default | Description |
|---|---|---|
| `where` | `1=1` | SQL filter applied to every query, e.g. `Status = 'Active'` |
| `out_fields` | `*` | Comma-separated fields to return. The key and cursor fields are always added |
| `return_geometry` | `true` | Include the `geometry` column |
| `geometry_format` | `geojson` | `geojson` or `esri` |
| `out_sr` | native | Output spatial reference WKID, e.g. `4326` for WGS84 lon/lat |
| `page_size` | layer's `maxRecordCount` | Rows per request. Capped at the layer's `maxRecordCount`. When the layer does not declare one, the default is 1000 and a larger `page_size` is sent as is |
| `max_records_per_batch` | `5000` | Rows per micro-batch. Each request asks only for the rows the batch still has room for |
| `start_date` | none | `cdc` only: read only edits at or after this time, on every run. Epoch milliseconds or ISO-8601 (`2024-01-01`, UTC if no offset). Anything else is an error |
| `start_objectid` | `0` | `append` only: first run reads rows with a higher `OBJECTID` |
| `lookback_ms` | `0` | `cdc` only: each run first re-reads this many milliseconds before the checkpoint, in batches of `max_records_per_batch`. With `0`, an edit that a service stamps with a time before the checkpoint (offline sync that keeps client edit times) is not read until a full refresh. Set it to cover the longest offline period on such services |

### Incremental behaviour

- **`cdc`** pages by edit date, then by `OBJECTID` among rows that share an edit time. Each batch
  ends at an exact position, so a bulk edit that gives many rows the same edit date is read in
  full across batches. Dates are compared only with `>=` and `<`, which stays correct where
  ArcGIS stores edit dates more precisely than it reports them (to the millisecond on ArcGIS
  Online, to the second on some ArcGIS Enterprise servers). Each run reads edits made before it
  started; edits made during a run arrive in the next one. A drained run checkpoints a minute
  before its start, so the next run reads the last minute again and picks up an edit stamped just
  before the start (a driver clock ahead of the server, or a late commit). Re-read rows are
  upserted on the primary key. Retries are logged as warnings on the driver.
- On a first `cdc` run without `start_date`, rows with no edit date (loaded before editor tracking
  was enabled) are read first.
- **`append`** pages by `OBJECTID` up to the highest `OBJECTID` when the run started. It picks up
  new rows only; updates to existing rows are not seen.
- Deletes are not captured (see Supported Objects).
- Reads do not use `resultOffset`, so layers without `supportsPagination` are supported.

## Data Type Mapping

| ArcGIS type | Spark type | Notes |
|---|---|---|
| `esriFieldTypeOID`, `esriFieldTypeInteger`, `esriFieldTypeSmallInteger`, `esriFieldTypeBigInteger` | `LongType` | |
| `esriFieldTypeDouble`, `esriFieldTypeSingle` | `DoubleType` | |
| `esriFieldTypeDate` | `TimestampType` | Epoch milliseconds from ArcGIS, emitted as UTC |
| `esriFieldTypeTimestampOffset` | `TimestampType` | Keeps the source offset |
| `esriFieldTypeDateOnly` | `DateType` | |
| `esriFieldTypeTimeOnly` | `StringType` | `HH:MM:SS` |
| `esriFieldTypeString`, `esriFieldTypeGlobalID`, `esriFieldTypeGUID`, `esriFieldTypeXML`, `esriFieldTypeBlob`, `esriFieldTypeRaster` | `StringType` | |
| other types | `StringType` | |
| geometry | `StringType` | GeoJSON or Esri JSON text in the `geometry` column (`_geometry` if the layer already has a field named `geometry`) |

## How to Run

### Step 1: Clone/Copy the Source Connector Code

Use this connector's code and its prebuilt wheel with the Lakeflow Community Connector setup
flow. PySpark is supplied by the Databricks runtime and is not a runtime dependency of the wheel.

### Step 2: Configure Your Pipeline

The connection carries the service URL and token; tables carry only read options:

```json
{
  "pipeline_spec": {
    "connection_name": "arcgis_parks",
    "object": [
      {
        "table": {
          "source_table": "layer_0_park_assets",
          "destination_catalog": "main",
          "destination_schema": "gis",
          "table_configuration": {"where": "Status = 'Active'", "out_sr": "4326"}
        }
      },
      {
        "table": {
          "source_table": "table_2_inspections",
          "table_configuration": {"start_date": "2024-01-01"}
        }
      }
    ]
  }
}
```

For a public service, create the connection with only `service_url`, for example Esri's
sample `https://sampleserver6.arcgisonline.com/arcgis/rest/services/Wildfire/FeatureServer`.

### Step 3: Run and Schedule the Pipeline

Start with one layer and compare row counts with the layer's `returnCountOnly=true` query,
then add the others. Large geometries make rows heavy, so lower `max_records_per_batch` or set
`return_geometry` to `false` for layers where the shape isn't needed.

#### Troubleshooting

- **`the token is invalid or expired`** (ArcGIS code 498): generate a new token or API key and
  update the connection's `token`.
- **`the service requires a token`** (ArcGIS code 499): the service is secured; set `token` on the
  connection.
- **HTTP 429 or 5xx after retries**: the service is throttling or unavailable. Schedule less
  often or raise `max_retries`.
- **`was last read as append and is now cdc`** (or the reverse): editor tracking was turned on or
  off for the layer, or the time zone of its dates (`dateFieldsTimeReference`) changed. Run a full
  refresh of that table.
- **`was redirected (HTTP 30x) to ...`**: the service moved. Set `service_url` to the address in
  the message.
- **`does not support orderByFields`**: the layer cannot be paged in a stable order; upgrade the
  service or publish it as a hosted feature layer.
- **`start_date must be epoch milliseconds or an ISO-8601 date`**: fix the `start_date` value.
- **No rows**: check the `where` filter, and that the token's user can see the layer.

### Limitations

- Feature attachments and relationship classes are not ingested.
- Deletes are not captured (see Supported Objects).
- Date fields are read as UTC. A layer with a non-UTC `dateFieldsTimeReference` is read as
  `append`, because its local edit times cannot be compared with a run's start time.
- A layer whose edit date field is `esriFieldTypeTimestampOffset` is read as `append`. Only
  `esriFieldTypeDate` edit dates are used as a `cdc` cursor.
- `cdc` needs edit dates reported to the second or finer; a layer that reports more coarsely fails
  with a clear error.
- On `append` tables in Enterprise geodatabases, a row committed late with a lower `OBJECTID`
  can be missed. Enable editor tracking to use `cdc`.

## References

- [Feature Service](https://developers.arcgis.com/rest/services-reference/enterprise/feature-service/)
- [Query (Feature Service/Layer)](https://developers.arcgis.com/rest/services-reference/enterprise/query-feature-service-layer/)
- [ArcGIS security and authentication](https://developers.arcgis.com/documentation/security-and-authentication/)
- [Connector API research](arcgis_api_doc.md)
