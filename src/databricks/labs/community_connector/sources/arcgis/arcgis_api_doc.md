# **ArcGIS Feature Service API Documentation**

## **Authorization**

- **Chosen method**: Token-based authentication (OAuth 2.0 or API Key)
- **Base URL**: `https://<server>/arcgis/rest/services` (configurable for ArcGIS Enterprise or ArcGIS Online)
- **ArcGIS Online Base URL**: `https://services.arcgis.com/<org_id>/arcgis/rest/services`

**Auth placement** (what the connector uses):
- Header: `X-Esri-Authorization: Bearer <access_token>`. Keeps the token out of
  URLs, so it does not reach proxy or server access logs or exception text.
  Verified live on ArcGIS Enterprise 10.91 (2026-12-09): a fake token in this
  header is rejected with error 498, so the server reads it.
- ArcGIS also accepts a `token=<access_token>` query parameter; the connector
  does not use it.
- For public services, no token is required

**Token Generation** (for ArcGIS Online):
- Endpoint: `https://www.arcgis.com/sharing/rest/generateToken`
- Method: POST
- Parameters: `username`, `password`, `client=referer`, `referer=<your_app>`, `expiration=<minutes>`, `f=json`

**API Key authentication** (recommended for production):
- Generate API keys from ArcGIS Developer Dashboard
- Pass via `token` parameter or `X-Esri-Authorization` header

Example authenticated request:

```bash
curl -G \
  -H "X-Esri-Authorization: Bearer <ACCESS_TOKEN>" \
  "https://services.arcgis.com/<org_id>/arcgis/rest/services/<service_name>/FeatureServer/0/query" \
  --data-urlencode "where=1=1" --data-urlencode "outFields=*" --data-urlencode "f=json"
```

Notes:
- Rate limiting varies by subscription tier (free tier: 2 million basemap tiles/month, 20,000 geocodes/month)
- ArcGIS Online can throttle hosted services with HTTP 429. The connector retries 429 and
  5xx with exponential backoff and honours `Retry-After`.
- Token errors come back as HTTP 200 with an `error` body: `498` (invalid or expired token)
  and `499` (token required). The connector reports both as a clear authentication error.
- Token expiration depends on settings (default: 2 hours, max: 2 weeks)


## **Object List**

For connector purposes, we treat ArcGIS Feature Service layers and tables as **objects/tables**.
The object list is **dynamic** (discovered from the Feature Service endpoint).

The connector exposes one table per layer and per non-spatial table listed at the
service root (`GET /<service>/FeatureServer?f=json`, keys `layers` and `tables`).
Group layers are skipped because they hold no features of their own.

| Table name | Description | Primary Endpoint | Ingestion Type |
|------------|-------------|------------------|----------------|
| `layer_<id>_<name>` | Feature layer records (with geometry) | `GET /<service>/FeatureServer/<id>/query` | `cdc` if the layer has editor tracking and UTC dates, else `append` |
| `table_<id>_<name>` | Non-spatial table records | `GET /<service>/FeatureServer/<id>/query` | `cdc` if the table has editor tracking and UTC dates, else `append` |

`<name>` is the layer name lower-cased, with runs of non-alphanumeric characters
replaced by `_`. The simulator's sample service has `layer_0_park_assets` (`Park Assets`),
`layer_1_trails` (`Trails`) and `table_2_inspections` (`Inspections`).

**Out of scope for this version**: feature attachments
(`/<id>/<feature_id>/attachments`) and related-table relationships.


## **Object Schema**

### General notes

- ArcGIS Feature Services expose schemas dynamically via the layer metadata endpoint
- Schemas are retrieved from `/<service>/FeatureServer/<layer_id>?f=json`
- Fields are typed with Esri field types that map to Spark types

### Layer and table records

**Source endpoint**:
`GET /<service>/FeatureServer/<layer_id>/query`

**Key behavior**:
- Returns features with attributes and optional geometry
- Supports filtering via SQL `where` clause
- Supports pagination via `resultOffset` and `resultRecordCount`

**Dynamic schema** - retrieved from layer metadata:

| Field Property | Description |
|----------------|-------------|
| `name` | Field name |
| `type` | Esri field type (esriFieldTypeOID, esriFieldTypeString, etc.) |
| `alias` | Human-readable field name |
| `length` | Max length for string fields |
| `nullable` | Whether field allows nulls |

**Esri Field Type Mapping**:

| Esri Type | Spark Type | Notes |
|-----------|------------|-------|
| `esriFieldTypeOID` | LongType | Object ID (primary key) |
| `esriFieldTypeBigInteger` | LongType | 64-bit integers |
| `esriFieldTypeInteger` | LongType | 32-bit integers |
| `esriFieldTypeSmallInteger` | LongType | 16-bit integers |
| `esriFieldTypeDouble` | DoubleType | Double precision |
| `esriFieldTypeSingle` | DoubleType | Single precision |
| `esriFieldTypeDate` | TimestampType | Returned as epoch ms; the connector emits ISO-8601 UTC |
| `esriFieldTypeTimestampOffset` | TimestampType | ISO-8601 string with UTC offset |
| `esriFieldTypeDateOnly` | DateType | `YYYY-MM-DD` |
| `esriFieldTypeTimeOnly` | StringType | `HH:MM:SS` |
| `esriFieldTypeString` | StringType | Text fields |
| `esriFieldTypeGlobalID` | StringType | GUID format |
| `esriFieldTypeGUID` | StringType | GUID format |
| `esriFieldTypeXML` | StringType | XML data |
| `esriFieldTypeBlob` | StringType | Binary data |
| `esriFieldTypeRaster` | StringType | Raster data |
| `esriFieldTypeGeometry` | StringType | Not in `fields`; see the `geometry` column |
| anything else | StringType | Fallback |

**Standard fields typically present**:

| Column Name | Type | Description |
|------------|------|-------------|
| `OBJECTID` | LongType | Unique identifier for the feature (primary key) |
| `GlobalID` | StringType (optional) | GUID-based unique identifier |
| `geometry` | StringType (JSON) | Added by the connector when the layer has geometry and `return_geometry` is true: GeoJSON (default) or Esri JSON, per `geometry_format` |
| `created_date` | TimestampType (optional) | Creation timestamp |
| `created_user` | StringType (optional) | User who created the feature |
| `last_edited_date` | TimestampType (optional) | Last edit timestamp - cdc cursor field (`EditDate` on ArcGIS Online) |
| `last_edited_user` | StringType (optional) | User who last edited the feature |

**Example request**:

```bash
curl -X GET \
  "https://services.arcgis.com/<org_id>/arcgis/rest/services/MyService/FeatureServer/0/query?where=1=1&outFields=*&returnGeometry=true&f=json&resultOffset=0&resultRecordCount=1000"
```

**Example response**:

```json
{
  "objectIdFieldName": "OBJECTID",
  "globalIdFieldName": "GlobalID",
  "geometryType": "esriGeometryPoint",
  "spatialReference": {"wkid": 4326},
  "fields": [
    {"name": "OBJECTID", "type": "esriFieldTypeOID", "alias": "OBJECTID"},
    {"name": "Name", "type": "esriFieldTypeString", "alias": "Name", "length": 255},
    {"name": "Value", "type": "esriFieldTypeDouble", "alias": "Value"}
  ],
  "features": [
    {
      "attributes": {
        "OBJECTID": 1,
        "Name": "Feature 1",
        "Value": 42.5
      },
      "geometry": {
        "x": -122.4194,
        "y": 37.7749,
        "spatialReference": {"wkid": 4326}
      }
    }
  ],
  "exceededTransferLimit": false
}
```


## **Get Object Primary Key**

Primary key information is retrieved from the layer metadata endpoint:

- **Endpoint**: `GET /<service>/FeatureServer/<layer_id>?f=json`
- **Field**: `objectIdField` (falls back to the field typed `esriFieldTypeOID`)

**Primary key for every table**: the `objectIdField`, usually `OBJECTID` (`ObjectId` on some
ArcGIS Online hosted layers)
- Type: Long integer
- Property: Unique within the layer

`globalIdField` is not part of the key: it is not present on every layer, and `OBJECTID` alone
is unique.

Example from layer metadata:

```json
{
  "id": 0,
  "name": "Points",
  "objectIdField": "OBJECTID",
  "globalIdField": "GlobalID",
  "maxRecordCount": 1000,
  "advancedQueryCapabilities": {"supportsPagination": true, "supportsOrderBy": true},
  "editFieldsInfo": {"editDateField": "last_edited_date"},
  "fields": [...]
}
```


## **Object's ingestion type**

| Table | Ingestion Type | Primary key | Cursor field | Rationale |
|-------|----------------|-------------|--------------|-----------|
| layer or table **with** editor tracking, dates in UTC | `cdc` | `objectIdField` | `editFieldsInfo.editDateField` | Edits update the edit date, so updated rows are re-read and upserted |
| layer or table **without** editor tracking, or with non-UTC dates | `append` | `objectIdField` | `objectIdField` | Only new rows (higher `OBJECTID`) can be detected |

- Only editor tracking's edit date is used as the cursor: the server sets it on every insert and
  update. A layer without it, or whose `dateFieldsTimeReference` is not UTC, is read as `append`.
- The offset records its mode (`"mode": "cdc"` or `"append"`). If editor tracking is turned on or
  off, the stored offset no longer fits, and the read stops asking for a full refresh.
- **Deletes** are not captured. ArcGIS exposes deletes only through `extractChanges` /
  `queryForDeletes` on services with change tracking or archiving, which this version does not use.


## **Read API for Data Retrieval**

### Primary read endpoint for features

- **HTTP method**: GET
- **Endpoint**: `/<service>/FeatureServer/<layer_id>/query`

**Key query parameters**:

| Parameter | Type | Required | Default | Description |
|-----------|------|----------|---------|-------------|
| `where` | string | yes | `1=1` | SQL where clause for filtering |
| `outFields` | string | no | `*` | Comma-separated list of fields to return |
| `returnGeometry` | boolean | no | `true` | Whether to include geometry |
| `resultRecordCount` | integer | no | `maxRecordCount` | Rows per page. Honoured only when the layer advertises `supportsPagination`; never more than `maxRecordCount` |
| `resultOffset` | integer | no | 0 | Offset paging (needs `supportsPagination`). Not used by the connector |
| `orderByFields` | string | no | none | Fields to sort by (e.g., "OBJECTID ASC"). Needs `supportsOrderBy` |
| `f` | string | yes | `json` | Output format (json, geojson, pjson) |
| `outSR` | integer | no | none | Output spatial reference WKID |
| `returnIdsOnly` | boolean | no | `false` | Return only OBJECTIDs |
| `returnCountOnly` | boolean | no | `false` | Return only count of matching features |

**More rows available**: `exceededTransferLimit: true`. Esri JSON puts it at the top level;
GeoJSON puts it under `properties` (live services also repeat it at the top level). The
connector checks both, and also treats a full page as "maybe more".

**Pagination strategy used by the connector: keyset, not offset.** Each page asks for rows past
the last row read, in a stable order:

- `append`: `where=(<where>) AND OBJECTID > <last_oid> AND OBJECTID <= <ceiling>`,
  `orderByFields=OBJECTID ASC`. `<ceiling>` is the highest `OBJECTID` when the run started
  (one `orderByFields=OBJECTID DESC` query).
- `cdc` pages by edit date, then by `OBJECTID` among rows that share a reported edit time, and
  never compares dates with `=` (see *Edit date precision* below). Two query shapes alternate:
  - scan: `where=(<where>) AND EditDate >= TIMESTAMP '<c>' AND EditDate < TIMESTAMP '<run start>'`,
    `orderByFields=EditDate ASC, OBJECTID ASC`. If the page is cut off, the rows reported at its
    last edit time `r` are dropped, because that time may continue on the next page. Every
    earlier reported time on the page is complete.
  - bucket: `where=(<where>) AND EditDate >= TIMESTAMP '<r>' AND EditDate < TIMESTAMP '<r + 1 s>'
    AND OBJECTID > <oid>`, `orderByFields=OBJECTID ASC`. This pages through one second of edits,
    so a bulk edit that gives thousands of rows the same edit time still reads in full.
  The offset is `{"mode": "cdc", "phase": "edits", "cursor": <ms>, "oid": <id or null>}`: every
  row edited before `cursor` is done, plus rows in `[cursor, cursor + 1 s)` up to `oid` when it is
  set. Each run queries edits before its own start time, and a drained run checkpoints a minute
  before that start, so consecutive runs overlap by a minute and leave no gap.
- A first `cdc` run with no `start_date` first reads rows whose edit date is null (rows loaded
  before editor tracking was enabled), by `OBJECTID`.

Because no page depends on `resultOffset`, layers without `supportsPagination` read correctly,
and a page that the server caps below `resultRecordCount` cannot skip or repeat rows.

**Date literals.** Services with `useStandardizedQueries: true` (all of ArcGIS Online and most
of ArcGIS Enterprise) reject a bare integer compared with a date field. Verified live
(2026-12-09) on ArcGIS Enterprise 10.91: `last_edited_date >= 1500000000000` returns error
`400 Unable to perform query operation`. Use `TIMESTAMP 'YYYY-MM-DD HH:MM:SS.mmm'` (UTC); the
same server accepted it for `>`, `>=` and millisecond-exact `=`.

**Edit date precision.** ArcGIS stores edit dates more precisely than its JSON reports them,
and the reported value is the stored value rounded down to a granularity that varies by server.
Verified live (2026-12-09):
- ArcGIS Online hosted layer (server version 12, `EditDate` with `"precision": 1`): reported to
  the millisecond. For rows reported as `...30.994`, `EditDate = TIMESTAMP '...30.994'` returned no
  rows, and for all 11 distinct milliseconds `[c, c + 1 ms)` returned exactly the rows reported as `c`.
- ArcGIS Enterprise 10.91 (Wildfire lines): reported to the whole second. All 82 rows report
  `...000` milliseconds; the 12 rows reported as `...43.000` are stored in `(43.001, 44.000)`, so
  `[c, c + 1 ms)` matches nothing, and for all 54 distinct seconds `[c, c + 1 s)` returned exactly
  the rows reported as `c`.

So the connector compares only with `>=` / `<`, groups rows by one-second windows (correct for any
granularity of a second or finer), and orders rows inside a window by `OBJECTID` alone, because
their hidden sub-second order need not follow `OBJECTID`. A layer that reports more coarsely than
a second raises a clear error instead of paging incorrectly.

Example incremental read:

```bash
curl -G "https://services.arcgis.com/<org_id>/arcgis/rest/services/MyService/FeatureServer/0/query" \
  --data-urlencode "where=(1=1) AND EditDate >= TIMESTAMP '2024-01-01 00:00:00.000' AND EditDate < TIMESTAMP '2024-01-01 00:00:01.000' AND OBJECTID > 41" \
  --data-urlencode "orderByFields=OBJECTID ASC" \
  --data-urlencode "outFields=*" --data-urlencode "resultRecordCount=1000" --data-urlencode "f=json"
```


## **Alternative REST APIs**

Beyond Feature Service, other ArcGIS REST APIs that may be useful for data ingestion:

### 1. Map Service API
- **Use case**: Read-only access to map layers, typically for visualization
- **Endpoint**: `/<service>/MapServer/<layer_id>/query`
- **Note**: Similar query interface but read-only; no editing capabilities

### 2. Table Service (within Feature Service)
- **Use case**: Non-spatial tables within a Feature Service
- **Endpoint**: Same as Feature Service but for layers that are tables (no geometry)
- **Note**: Accessed the same way as features but without geometry

### 3. Geocode Service API
- **Use case**: Convert addresses to coordinates (geocoding) or vice versa
- **Endpoint**: `/findAddressCandidates`, `/reverseGeocode`
- **Note**: Useful for enriching data with location information

### 4. Geometry Service API
- **Use case**: Geometric operations (buffer, intersect, project)
- **Endpoint**: `/buffer`, `/project`, `/simplify`
- **Note**: Useful for post-processing spatial data

### 5. Portal REST API (ArcGIS Online/Enterprise)
- **Use case**: List items, services, users, groups
- **Endpoint**: `https://www.arcgis.com/sharing/rest/content/users/<username>/items`
- **Note**: Useful for discovering available Feature Services

### 6. Query for IDs and Extract
- **Use case**: Large dataset extraction
- **Pattern**: 
  1. Query with `returnIdsOnly=true` to get all OBJECTIDs
  2. Batch fetch features by `objectIds` parameter in chunks


## **Field Type Mapping**

| Esri Field Type | Example Fields | Connector Logical Type | Notes |
|-----------------|----------------|------------------------|-------|
| `esriFieldTypeOID` | `OBJECTID` | LongType | Auto-incrementing ID |
| `esriFieldTypeGlobalID` | `GlobalID` | StringType | GUID format |
| `esriFieldTypeString` | `Name`, `Description` | StringType | Max length defined in schema |
| `esriFieldTypeInteger` | `Count`, `Code` | LongType | Use LongType for safety |
| `esriFieldTypeSmallInteger` | `Priority` | LongType | 16-bit but use LongType |
| `esriFieldTypeDouble` | `Latitude`, `Value` | DoubleType | Double precision |
| `esriFieldTypeSingle` | `Measurement` | DoubleType | Single precision |
| `esriFieldTypeDate` | `created_date`, `last_edited_date` | TimestampType | Epoch ms on the wire, emitted as ISO-8601 UTC |
| `esriFieldTypeGeometry` | `Shape` | StringType | JSON geometry |


## **Known Quirks & Edge Cases**

- **Pagination limits**: `maxRecordCount` varies by server configuration (typically 1000-2000)
- **Date format**: Dates are returned as epoch milliseconds, not ISO strings; where clauses need `TIMESTAMP '...'` literals
- **Time zones**: date fields are UTC unless the layer sets `dateFieldsTimeReference`. A layer with a non-UTC `dateFieldsTimeReference` is read as `append`
- **Geometry formats**: Can be Esri JSON or GeoJSON depending on `f` parameter
- **Null geometry**: Some features may have null geometry (valid for tables or incomplete data)
- **Editor tracking**: `last_edited_date` only available if editor tracking is enabled on the layer
- **Service security**: Some services require tokens even for public data
- **CORS**: Browser-based access may require proxy; direct API calls work fine
- **Spatial reference**: Geometry may be in different coordinate systems; use `outSR` to transform
- **Feature attachments**: Must be queried separately per feature
- **Token errors as HTTP 200**: `498`/`499` arrive in an `error` body with status 200
- **OBJECTID order**: on hosted services new rows get higher OBJECTIDs. Enterprise geodatabases can allocate OBJECTIDs in blocks per session, so on `append` tables a row committed late with a lower OBJECTID can be missed; enable editor tracking to use `cdc`


## **Research Log**

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|------------|-----|----------------|------------|-------------------|
| Official Docs | https://developers.arcgis.com/rest/services-reference/enterprise/feature-service/ | 2024-12-10 | High | Feature Service endpoint structure and capabilities |
| Official Docs | https://developers.arcgis.com/rest/services-reference/enterprise/query-feature-service-layer/ | 2024-12-10 | High | Query operation parameters and pagination |
| Official Docs | https://developers.arcgis.com/documentation/mapping-apis-and-services/security/ | 2024-12-10 | High | Authentication methods and token management |
| OSS Reference | https://github.com/Esri/arcgis-python-api | 2024-12-10 | High | Python API patterns for querying features |
| Live probe | https://sampleserver6.arcgisonline.com/arcgis/rest/services/Wildfire/FeatureServer/0 | 2026-12-09 | High | Integer vs date comparison rejected under standardized queries; `TIMESTAMP` literals work for `>`, `>=`, ms-exact `=`; GeoJSON carries `exceededTransferLimit` under `properties`; `X-Esri-Authorization` header is read (fake token -> 498) |
| Live probe | https://services2.arcgis.com/NQC8oBejgXkIxQpu/arcgis/rest/services/Zoning_Glendora/FeatureServer/0 | 2026-12-09 | High | ArcGIS Online hosted layer: dates stored below the reported millisecond (`=` on the reported ms matches nothing, `>` includes it); reported ms is the floor (`[c, c + 1 ms)` = reported rows for all 11 milliseconds); 860 of 873 rows share one millisecond |
| Live probe | https://sampleserver6.arcgisonline.com/arcgis/rest/services/Wildfire/FeatureServer/1 | 2026-12-09 | High | ArcGIS Enterprise reports edit dates to the whole second while storing fractions: `[c, c + 1 ms)` matches nothing, `[c, c + 1 s)` = reported rows for all 54 seconds |


## **Sources and References**

- **Official ArcGIS REST API documentation**
  - https://developers.arcgis.com/rest/services-reference/enterprise/feature-service/
  - https://developers.arcgis.com/rest/services-reference/enterprise/query-feature-service-layer/
  - https://developers.arcgis.com/documentation/mapping-apis-and-services/security/
- **ArcGIS Python API** (reference implementation)
  - https://github.com/Esri/arcgis-python-api
  - https://developers.arcgis.com/python/

