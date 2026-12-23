# Lakeflow Elasticsearch Community Connector

This documentation provides setup instructions and reference information for the Elasticsearch source connector. It ingests Elasticsearch indices, aliases and data streams into Databricks, incrementally when the documents carry a timestamp and as a full snapshot otherwise.

## Prerequisites

- An Elasticsearch 8.x or 9.x cluster (self-managed or Elastic Cloud) reachable over HTTPS from your Databricks compute.
- Credentials for one of these methods:
  - an **API key** (recommended),
  - a **bearer token** (service account token or OAuth / OIDC access token), or
  - a **user name and password** (HTTP Basic).
- These privileges on every index, alias and data stream to ingest: `read` and `view_index_metadata`. For a data stream, grant them on the stream name and its backing indices (`.ds-<stream>-*`).

## Setup

### Required Connection Parameters

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `endpoint` | string | yes | HTTPS base URL of the cluster, including port. Plain `http://` endpoints are rejected so credentials are never sent unencrypted. | `https://my-deployment.es.us-east-1.aws.elastic.cloud:443` |
| `api_key` | string | one auth method | Encoded API key (base64 of `id:api_key`), sent as `Authorization: ApiKey`. | `<encoded API key>` |
| `token` | string | one auth method | Bearer token, sent as `Authorization: Bearer`. | `<bearer token>` |
| `username` | string | one auth method | User name for HTTP Basic authentication; requires `password`. | `lakeflow_reader` |
| `password` | string | one auth method | Password for `username`. | |
| `authentication` | string | no | `API_KEY`, `BEARER` or `BASIC`. When omitted, the connector uses the first method whose credentials are set, in the order `api_key`, `token`, `username`/`password`. | `API_KEY` |
| `verify_ssl` | boolean | no | `true` or `false` (other values are an error). `false` disables TLS certificate verification, which exposes credentials and data to interception (see **TLS** below). Default `true`. | `true` |

**`externalOptionsAllowList`**: the Unity Catalog connection also needs this property, because the connector supports per-table options (see [Table Configurations](#table-configurations)). It lists the table options the pipeline may pass to the connector. Set it to exactly:

```
array_fields,cursor_field,ingestion_type,lookback_seconds,max_records_per_batch,page_size,pit_keep_alive
```

### Obtain the Connection Parameters

- **Endpoint**: in Elastic Cloud, open the deployment and copy the Elasticsearch endpoint (*Manage* → *Copy endpoint*). For a self-managed cluster use the HTTPS address of a coordinating node or the load balancer in front of the cluster.
- **API key** (recommended): in Kibana go to *Stack Management* → *API keys* → *Create API key*, or call the API as a user with `manage_api_key`:

  ```http
  POST /_security/api_key
  {
    "name": "lakeflow-connector",
    "role_descriptors": {
      "lakeflow_reader": {
        "indices": [
          { "names": ["orders", "logs-app-*", ".ds-logs-app-*"], "privileges": ["read", "view_index_metadata"] }
        ]
      }
    }
  }
  ```

  Use the `encoded` value of the response as `api_key`.
- **Bearer token**: create a service account token (`POST /_security/service/<namespace>/<service>/credential/token/<name>`) or obtain an access token from your identity provider, then use it as `token`. The connector does not refresh tokens; use a long-lived token or an API key for scheduled pipelines.
- **User name and password**: create a user with a role that has the privileges listed in [Prerequisites](#prerequisites).
- **TLS**: keep `verify_ssl=true`. Elastic Cloud and clusters with a certificate from a public CA work without changes.
  - **Risk of `verify_ssl=false`**: the connector then accepts any certificate, so it can't tell the real cluster from an impostor. Anyone who can intercept or redirect traffic between Databricks and the cluster (for example through DNS spoofing or a compromised proxy) can capture the API key, token or password, and read or alter the ingested data without either side noticing.
  - Use `verify_ssl=false` only for testing, or for a cluster with a self-signed certificate on a private network you control. For production, give the cluster a certificate from a public CA.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:

1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `array_fields,cursor_field,ingestion_type,lookback_seconds,max_records_per_batch,page_size,pit_keep_alive`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

Tables are discovered at run time: every **open index, alias and data stream** visible to the credentials is a table, under its exact Elasticsearch name (for example `orders`, `orders_current`, `logs-app-default`). Hidden indices (including data stream backing indices) and names starting with `.` are not listed. Each table is one name; wildcards (`logs-*`) and comma-separated lists are rejected.

The connector has no fixed table list. Typical tables, with the defaults the connector picks for them:

| Example table | Kind | Default ingestion | Cursor |
|---|---|---|---|
| `orders` | index with an `updated_at` date field | `cdc` | `updated_at` |
| `orders_current` | alias over one or more order indices | `cdc` | `updated_at` |
| `logs-app-default` | data stream | `cdc` (`append` via `ingestion_type`) | `@timestamp` |
| `product_catalog` | index without a date field named `@timestamp`, `timestamp` or `updated_at` | `snapshot` | none |
| `metrics` | index with a numeric sequence field | `snapshot` (`cdc` via `cursor_field: seq`) | `seq` when configured |

| Aspect | Behavior |
|---|---|
| Primary key | `_id` (document id). The connector adds `_id` and `_index` (the backing index of each document) as non-null string columns. `_id` is unique within one index only; see the next row for aliases. |
| Default ingestion type | `cdc` when the mapping has a `date` / `date_nanos` field named `@timestamp`, `timestamp` or `updated_at` (first match wins); `snapshot` otherwise. |
| Cursor | The detected field, or `cursor_field` from the table options. Must be a `date`, `date_nanos`, numeric or `keyword` field outside a `nested` field and outside `array_fields`; multi-fields (`title.keyword`) and metadata fields (`_seq_no`, `_version`, ...) are not allowed. A cursor inside an object (`event.ingested`) or with a dotted name (`metrics.cpu` under `subobjects: false`) is copied to a top-level `_cursor` column, which the pipeline then sequences by, because the pipeline accepts only top-level columns; the original field is ingested unchanged. Documents without a value in the cursor field are not ingested by incremental tables. |
| Deletes | Not synchronized: Elasticsearch has no change feed for deleted documents. Run a full refresh, or use `ingestion_type=snapshot`, to remove deleted documents. |
| Aliases and data streams | Read across all backing indices. Their mappings are merged. A field mapped with different types in two backing indices (for example after a data stream rollover) is widened when the types belong to one family: integer types to `long`, integer and floating-point types to `double`, `date` and `date_nanos` to `date_nanos`. Other differences, such as `keyword` and `long`, are an error. Indices that don't map the cursor field at all are fine; their documents are skipped like any document without a cursor value. If two backing indices can hold different documents with the same `_id` (for example yearly indices that each number their documents from 1), set `primary_keys` to `["_index", "_id"]` in the table configuration; otherwise such documents overwrite each other in `cdc` tables. Keep the default `_id` key when an alias is moved to a reindexed copy of the same data, because `["_index", "_id"]` would add every document again under the new index name. Data streams generate unique ids, so the default key fits them. |

### How incremental reads work

Each micro-batch opens a point in time (PIT), pages with `search_after` sorted by the cursor field (with `_shard_doc` as tie-breaker), and closes the PIT. A batch stops after `max_records_per_batch` documents, but never between two documents with the same cursor value, so the next batch resumes strictly after the last cursor value without skipping or repeating documents. A run of documents sharing one cursor value that is longer than `max_records_per_batch` is read in one batch. A run longer than 10 × `max_records_per_batch` fails the read with an error naming the value, rather than holding it all in memory; choose a more selective cursor or raise `max_records_per_batch`.

Searches run with `allow_partial_search_results=false`: if a shard fails, the read fails instead of moving the cursor past the documents on that shard. Requests that fail with HTTP 429, 500, 502, 503 or 504, or with a connection or read error, are retried up to 5 times with exponential backoff (about 60 seconds in total), waiting at most 60 seconds for a `Retry-After` header. Each retry is logged as a warning; after the last one the read fails.

For `cdc` tables with a `date` / `date_nanos` cursor, a pipeline update first re-reads the `lookback_seconds` (default 60) before the stored cursor, in batches of `max_records_per_batch`. When an update finds no document newer than the stored cursor and the window was already re-read, it reads nothing: the offset would stay the same, and an offset that doesn't change can't carry records. A late document in that window is then picked up by the next update that finds a newer document, because that update re-reads the window again. An update that stops inside the window (a failed request, a stopped pipeline) leaves the window owed: the next updates finish it, and the next window re-read starts no later than where the unfinished window started, so documents that became searchable late in the part already read are not skipped. This picks up documents that were written with an older cursor value or became searchable late (Elasticsearch makes new documents searchable after its refresh interval, 1 second by default). Re-read documents are upserted by `_id`, so this adds no duplicates. `append` tables have no lookback, because re-read documents would be inserted twice.

A pipeline update reads documents up to the moment it started: `date` / `date_nanos` cursors stop at the start time, numeric and `keyword` cursors at the largest value present when the table is first read. Later documents are picked up by the next update.

**Restarts and `append` tables**: when an update fails after a micro-batch was planned but before it was committed, Spark replays that micro-batch on restart. The replay runs with the read limit of the restarted update, not the original one. If the micro-batch ended at the read limit (fewer than `max_records_per_batch` documents were left), the replay also reads documents that arrived between the original start and the restart, and the next micro-batch reads them again. In a `cdc` table they are upserted by key, so nothing changes. In an `append` table they are inserted twice. The pipeline log then shows the warning `Replay of table '<table>' ... without landing on the logged end offset`. To remove the duplicates, deduplicate by `_index` and `_id`, or run a full refresh. Micro-batches that ended at `max_records_per_batch` replay exactly, unless `max_records_per_batch` changed before the restart, or a new backing index changed the cursor from `date` to `date_nanos` in between. Then the replay can't land on the logged end either, and an `append` table can get the same duplicates. Change `max_records_per_batch` only after an update finished cleanly.

When an alias or data stream gets a backing index that maps the `date` cursor as `date_nanos`, the stored cursor is converted to nanoseconds and the table continues where it stopped. The reverse change (`date_nanos` to `date`) fails the read with an error asking for a full refresh, because the cursor can't be shortened to milliseconds without skipping or repeating documents.

The cursor must only grow: a document that is indexed or updated with a cursor value lower than the last ingested one (minus the lookback for `cdc`) is not picked up until the next full refresh. An edit to a document that doesn't change its cursor value, for example `@timestamp`, isn't picked up either. `updated_at`-style fields that the writer sets on every change work well.

Numeric and `keyword` cursors have no lookback. Each shard makes new documents searchable on its own refresh schedule, so `seq` 100 can become searchable before `seq` 99, and an update that reads 100 then skips 99 for good. If documents can become searchable out of cursor order, use a `date` / `date_nanos` cursor with `ingestion_type` `cdc` and `lookback_seconds`.

`append` has no lookback. With an `@timestamp` cursor, a document whose `@timestamp` is older than the time an update started, but that becomes searchable only after that update (late-arriving events, refresh delay), is never read. For such data use `cdc` with `lookback_seconds` sized to the expected delay; re-read documents are upserted by key, so this adds no duplicates. Use `append` only when documents become searchable in `@timestamp` order.

## Table Configurations

### Source & Destination

These are set directly under each `table` object in the pipeline spec:

| Option | Required | Description |
|---|---|---|
| `source_table` | Yes | Index, alias or data stream name |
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

### Elasticsearch `table_configuration` options

All are optional and apply to any table:

| Option | Default | Description |
|---|---|---|
| `cursor_field` | auto-detected | Field used as incremental cursor, for example `seq` or `event.ingested`. Dotted paths address object fields; names kept whole by `subobjects: false` (`metrics.cpu`) work too. Both are copied to a top-level `_cursor` column, which becomes the table's cursor column (see Cursor under [Supported Objects](#supported-objects)). |
| `ingestion_type` | `cdc` with a cursor, else `snapshot` | `cdc` (upsert by `_id`), `append` (insert only, for immutable documents such as logs) or `snapshot` (full reload every run). `cdc` and `append` need a cursor field. |
| `max_records_per_batch` | `10000` | Documents per micro-batch for incremental tables. |
| `page_size` | `1000` | Documents per search request, at most `10000` (larger values are rejected). |
| `lookback_seconds` | `60` for `cdc` with a date cursor | Seconds before the stored cursor that the first batch of each update re-reads (see [How incremental reads work](#how-incremental-reads-work)). `0` disables it. Only for `cdc` tables with a `date` / `date_nanos` cursor; setting it for `append`, `snapshot` or a numeric or `keyword` cursor is an error. |
| `array_fields` | none | Comma-separated field paths (for example `tags,comments,items.codes`) that hold several values per document. Each becomes an `ARRAY` of its type, so no value is lost. The mapping doesn't say which fields are multi-valued, so list them here. For a repeating object, list the object itself (`comments`); listing only `comments.author` makes `author` an array inside one `comments` object. |
| `pit_keep_alive` | `1m` | How long Elasticsearch keeps the point in time open between two page requests, as a positive Elasticsearch time value (`30s`, `5m`; units `d`, `h`, `m`, `s`, `ms`, `micros`, `nanos`). Other values are an error. Raise it if pages time out with `search_context_missing_exception`. |

## Data Type Mapping

The schema comes from the index mapping. Elasticsearch has no array type: any field can hold one value or several, and the mapping doesn't say which. By default, string columns keep every value (as a JSON array string), while numeric, boolean, date, object and `geo_point` columns keep only the **first** value. List multi-valued fields in the `array_fields` table option to get an `ARRAY` column with every value.

Values are converted to the column type the way Elasticsearch coerces them (for example `"42"` to `42` in a `long` field). Values Elasticsearch would reject, which it keeps in `_source` when the field uses `ignore_malformed`, become `NULL` instead of failing the read. This includes integers outside the 64-bit range of a `long` column.

| Elasticsearch type | Databricks type | Notes |
|---|---|---|
| `keyword`, `text`, `match_only_text`, `wildcard`, `constant_keyword`, `ip`, `version`, `search_as_you_type`, `completion`, `token_count` | `STRING` | A field holding several values is stored as a JSON array string, for example `["a","b"]`. |
| `long`, `integer`, `short`, `byte` | `BIGINT` | First value if the field holds several (see `array_fields`). |
| `unsigned_long` | `DECIMAL(20,0)` | Values up to 2^64 - 1. |
| `double`, `float`, `half_float`, `scaled_float`, `rank_feature` | `DOUBLE` | First value if the field holds several (see `array_fields`). |
| `boolean` | `BOOLEAN` | |
| `date`, `date_nanos` with ISO-8601 or epoch formats | `TIMESTAMP` | Parsed like Elasticsearch does, trying the mapping's formats in order: `strict_date_optional_time`, `strict_date_optional_time_nanos`, `date_optional_time`, `strict_date_time`, `date_time`, `strict_date_time_no_millis`, `date_time_no_millis`, `strict_date`, `date`, `strict_year_month_day`, `year_month_day`, `strict_year_month`, `year_month`, `strict_year`, `year`, `(strict_)date_hour_minute_second`, `(strict_)date_hour_minute_second_millis`, `(strict_)date_hour_minute_second_fraction` and epoch numbers (`epoch_millis`, `epoch_second`; the default format is `strict_date_optional_time\|\|epoch_millis`). Values without an offset are UTC. Precision is microseconds. Values that match no format, or lie outside years 1–9999 in UTC, become `NULL`. |
| `date`, `date_nanos` with any other format: a custom one (`dd/MM/yyyy`) or another built-in one (`basic_date_time`, `ordinal_date`, `week_date`, time-only formats) | `STRING` | The raw value; convert it with `to_timestamp(col, '<pattern>')`. |
| `binary` | `BINARY` | Decoded from base64. |
| `object` | `STRUCT` | Sub-fields follow the same rules; the first object if the field holds several (see `array_fields`). |
| `nested` | `ARRAY<STRUCT>` | |
| `geo_point` | `STRUCT<lat: DOUBLE, lon: DOUBLE>` | Accepts object, `[lon, lat]`, `"lat,lon"`, WKT `POINT` and geohash input (decoded to the cell center). |
| `dense_vector` | `ARRAY<DOUBLE>` | |
| `flattened`, `object` with `enabled: false`, `geo_shape`, range types, `join` and other types | `STRING` | Objects and lists are JSON-encoded. |
| `alias` (field alias) | not ingested | Field aliases never appear in `_source`. |
| — | `_index STRING NOT NULL` | Backing index of the document, added by the connector. |
| — | `_id STRING NOT NULL` | Document id added by the connector. |

Fields present in `_source` but missing from the mapping (`dynamic: false`, runtime fields) are not ingested. Dotted keys in `_source` (`"host.name": "a"`) map to object fields as in Elasticsearch; with `subobjects: false`, names such as `metrics.cpu` stay one column. Indices with `_source` disabled ingest only `_index` and `_id`.

## How to Run

### Step 1: Clone/Copy the Source Connector Code

Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline

1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. List the indices, aliases and data streams to ingest, with table options where the defaults don't fit:

```json
{
  "pipeline_spec": {
    "connection_name": "elasticsearch_connection",
    "object": [
      {
        "table": {
          "source_table": "orders",
          "table_configuration": {
            "array_fields": "tags,line_items"
          }
        }
      },
      {
        "table": {
          "source_table": "logs-app-default",
          "table_configuration": {
            "ingestion_type": "append",
            "max_records_per_batch": "50000",
            "page_size": "5000"
          }
        }
      },
      {
        "table": {
          "source_table": "inventory",
          "table_configuration": {
            "cursor_field": "audit.modified_at"
          }
        }
      },
      {
        "table": {
          "source_table": "product_catalog",
          "table_configuration": {
            "ingestion_type": "snapshot"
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

- **Start small**: validate access, schema and cursor on one index before adding more.
- **Choose the cursor deliberately**: use a field that the writer sets on every insert and update (for example `updated_at`). `@timestamp` on a data stream works for `append` only when events arrive in time order; otherwise use `cdc` with `lookback_seconds`.
- **Use a least-privilege API key** with `read` and `view_index_metadata` on the ingested names only.
- **Size batches for the cluster**: larger `page_size` means fewer requests but more heap per request on the cluster; keep it at or below `10000`.
- **Prefer an alias or data stream** over a dated index name so the pipeline keeps working across rollovers, as long as the backing indices keep compatible mappings.

#### Troubleshooting

**Common Issues:**

- **`HTTP 401` / `HTTP 403`**: the credentials are invalid or lack `read` / `view_index_metadata` on the index (for a data stream, also on its `.ds-` backing indices).
- **`Unsupported table '<name>'`**: the name is not an open index, alias or data stream visible to the credentials, or it contains a wildcard or comma.
- **`cursor_field ... has type 'text'`** or **`... is not mapped`**: the cursor must be a `date`, `date_nanos`, numeric or `keyword` field that is part of `_source`. Multi-fields such as `title.keyword` are indexed but not in `_source`, so they can't be used.
- **`Field '<x>' is mapped as 'long' and 'keyword' in different backing indices`**: an alias or data stream spans indices with mappings that can't be widened to one type. Read a single index, or reindex so the field types match.
- **`search_context_missing_exception`**: the point in time expired between two pages; raise `pit_keep_alive`.
- **`endpoint must be an https:// URL`**: enable TLS on the HTTP layer of the cluster (`xpack.security.http.ssl`); Elastic Cloud endpoints are always HTTPS.
- **A numeric or object column has only one value per row**: the field holds several values in `_source`; add it to `array_fields`.
- **`cursor_field ... uses the custom date format`**: cursors need ISO-8601 or epoch formats so the destination can order by them; use another field.
- **Missing documents in an incremental table**: documents without a value in the cursor field, or written with a cursor value older than the last ingested one minus `lookback_seconds`, are skipped. Raise `lookback_seconds` (cdc), switch an `append` table with late-arriving events to `cdc`, run a full refresh, or use `snapshot`.
- **`Search on '<table>' failed on N of M shards`**: a shard was unavailable; the read stops rather than skip its documents. Retry once the cluster is green.
- **`More than N documents in '<table>' share <field> = <value>`**: the cursor has too few distinct values; use a more selective `cursor_field` or raise `max_records_per_batch`.
- **`'<table>' was read with cursor_field 'x' and now resolves to 'y'`**: the default cursor changed (for example a newly mapped `@timestamp`). Set `cursor_field` to the old field, or run a full refresh.
- **`The cursor_field '<field>' of '<table>' was read as 'date_nanos' and is now mapped as 'date'`**: the backing indices that mapped the cursor as `date_nanos` are gone. Run a full refresh.
- **Duplicate rows in an `append` table after a failed update**: see **Restarts and `append` tables** in [How incremental reads work](#how-incremental-reads-work).

## References

- [Point in time API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-open-point-in-time)
- [Paginate search results (`search_after`)](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/paginate-search-results)
- [Resolve index API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-resolve-index)
- [Get mapping API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-get-mapping)
- [Field data types](https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/field-data-types)
- [Create API key](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-security-create-api-key)
- [Security privileges](https://www.elastic.co/docs/reference/elasticsearch/security-privileges)
