# **Elasticsearch API Documentation**

Scope: Elasticsearch 8.x and 9.x REST API (self-managed and Elastic Cloud), read-only access for ingestion. Verified against Elasticsearch 8.19.0.

## **Authorization**

- **Base URL:** `https://<host>:<port>` (the connector requires HTTPS) (Elastic Cloud: the deployment's Elasticsearch endpoint, port 443; self-managed: usually 9200). Self-managed clusters may use self-signed certificates, so TLS verification must be configurable.
- **Methods supported by the connector** (one per connection; all are HTTP headers):
  - **API key:** `Authorization: ApiKey <encoded>`, where `<encoded>` is base64 of `id:api_key`, returned as `encoded` by [Create API key](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-security-create-api-key).
  - **Bearer token:** `Authorization: Bearer <token>` — service account tokens ([Create service account token](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-security-create-service-token)) or OAuth / OIDC / token-service access tokens ([Get token](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-security-get-token)). Access tokens expire (default 20 minutes); the connector does not refresh them.
  - **Basic:** `Authorization: Basic base64(username:password)` for native or realm users.
- **Required privileges** ([Security privileges](https://www.elastic.co/docs/reference/elasticsearch/security-privileges)): index privileges `read` (search, point in time) and `view_index_metadata` (resolve index, get mapping) on every ingested name. For a data stream, on the stream and its backing indices (`.ds-<stream>-*`). No cluster privileges are needed.
- **Example:**

  ```bash
  curl "https://<host>:9200/_resolve/index/*?expand_wildcards=open" \
    -H "Authorization: ApiKey <encoded>"
  ```

## **Object List**

Objects are dynamic: every open index, alias and data stream the credentials can see.

- `GET /_resolve/index/*?expand_wildcards=open` ([Resolve index](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-resolve-index)) returns, in one call:

  ```json
  {
    "indices": [{"name": "orders", "aliases": ["orders_current"], "attributes": ["open"]}],
    "aliases": [{"name": "orders_current", "indices": ["orders"]}],
    "data_streams": [{"name": "logs-app-default", "backing_indices": [".ds-logs-app-default-2026.11.20-000001"], "timestamp_field": "@timestamp"}]
  }
  ```

- `expand_wildcards=open` excludes closed and hidden indices (data stream backing indices and most system indices are hidden). The connector also drops names starting with `.`.
- Only names the caller has privileges on are returned, so no per-index access probe is needed.
- The resolve API exists since 7.9. The connector previously used `GET /_cat/indices` plus `GET /_aliases` plus one `_search` probe per index; the resolve API replaces all of them and adds data streams.

Example objects in the simulator corpus (`source_simulator/specs/elasticsearch/corpus/`), seeded to cover every ingestion mode: `lcc_orders` (cdc on `updated_at`), `lcc-events` (data stream, append on `@timestamp` / `date_nanos`), `lcc_catalog` and its alias `lcc_catalog_alias` (snapshot), `lcc_metrics` (cdc on numeric `seq`).

## **Object Schema**

- `GET /{target}/_mapping` ([Get mapping](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-get-mapping)) returns one entry per concrete index: `{"<index>": {"mappings": {"properties": {...}}}}`. For an alias or data stream there is one entry per backing index; the connector merges their properties. A field mapped with two types of one family is widened (integer types to `long`, integer and floating-point types to `double`, `date` and `date_nanos` to `date_nanos`); other type differences, such as `keyword` and `long`, fail.
- Mappings are typeless since 7.x (`mappings.properties`). Each field has a `type`; objects omit it and have `properties`; `nested` fields have `type: nested` and `properties`; multi-fields live under `fields` (for example `title.raw`).
- Fields with `type: alias` and runtime fields are never in `_source`. With `dynamic: false`, unmapped `_source` keys exist but are not in the mapping.

## **Get Object Primary Keys**

Every document is identified by `_id`, unique within one index only. It is returned on every hit next to `_index` (both outside `_source`). There is no other primary key concept. Across an alias, two backing indices can hold different documents with the same `_id`; `(_index, _id)` is unique. Data streams generate ids, so collisions don't arise in practice. The connector keys tables by `_id` (so an alias moved to a reindexed copy keeps its rows) and adds `_index` as a column, so the key can be overridden with `primary_keys: ["_index", "_id"]`.

## **Object's ingestion type**

- There is no change feed or delete log: search returns the current documents only, so `cdc_with_deletes` is not possible.
- `cdc`: needs a sortable cursor (date, date_nanos, numeric or keyword with doc values) that grows on every insert and update, such as `updated_at`.
- `append`: for immutable documents (logs, metrics, data streams) with an `@timestamp`-like cursor.
- `snapshot`: no usable cursor; full read every run.

## **Read API for Data Retrieval**

- **Point in time** ([Open PIT](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-open-point-in-time)): `POST /{target}/_pit?keep_alive=1m` → `{"id": "<pit id>", "_shards": {...}}`. Close with `DELETE /_pit` and body `{"id": "<pit id>"}` → `{"succeeded": true, "num_freed": 1}`. An unclosed PIT expires after `keep_alive`.
- **Search within a PIT** ([Paginate search results](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/paginate-search-results)): `POST /_search` without index in the path:

  ```json
  {
    "pit": {"id": "<pit id>", "keep_alive": "1m"},
    "size": 1000,
    "sort": [{"updated_at": {"order": "asc"}}, {"_shard_doc": "asc"}],
    "query": {"exists": {"field": "updated_at"}},
    "search_after": [1793527200000, 9223372036854775807],
    "track_total_hits": false
  }
  ```

  Each hit has `_index`, `_id`, `_score` (null when sorting), `_source` and `sort` (the sort values; pass the last hit's `sort` as `search_after` for the next page).
- **Sort values:** `date` sorts as epoch milliseconds, `date_nanos` as epoch nanoseconds, numbers and keywords as their value — independent of how `_source` stores the date. `_shard_doc` (PIT only) is a non-negative long that orders documents uniquely within the PIT, so `[<cursor>, 2^63 - 1]` as `search_after` starts strictly after every document with that cursor value.
- **Late visibility:** a newly indexed document becomes searchable after the next refresh (`index.refresh_interval`, default 1s), and clients may write event timestamps out of order. Cursor reads therefore re-read a lookback window on the first batch of each run for `cdc`.
- **Highest cursor value** (for non-date cursors): `POST /{target}/_search` with `{"size": 1, "_source": false, "sort": [{"<cursor>": {"order": "desc"}}], "query": {"exists": {"field": "<cursor>"}}}`.
- **Partial results:** by default a search returns HTTP 200 with hits from the healthy shards when some shards fail (`_shards.failed > 0`). The URL parameter `allow_partial_search_results=false` makes it fail instead; it is not accepted in the request body (`parsing_exception`, verified on 8.19).
- **Limits:** `size` at most 10,000 per request (`index.max_result_window` does not apply to `search_after`). Sorting on `text` fails (no doc values); sorting on `_id` is disabled by default in 8.x.
- **Rate limits:** none at the API level; overloaded clusters answer `429` (`es_rejected_execution_exception`) or `503`. The connector retries 429, 500, 502, 503 and 504 responses and connection or read errors up to 5 times with exponential backoff (`backoff_factor` 2: about 60 s in total), honoring `Retry-After` up to 60 s, and logs each retry as a warning.

## **Field Type Mapping**

Reference: [Field data types](https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/field-data-types).

| Elasticsearch | Spark | Notes |
|---|---|---|
| `keyword`, `text`, `match_only_text`, `wildcard`, `constant_keyword`, `ip`, `version`, `token_count`, ... | `StringType` | Multi-valued: JSON array string. `token_count` keeps its `_source` value, the analyzed text; the count itself is only in doc values. |
| `long`, `integer`, `short`, `byte` | `LongType` | |
| `unsigned_long` | `DecimalType(20, 0)` | Exceeds signed long. |
| `double`, `float`, `half_float`, `scaled_float`, `rank_feature` | `DoubleType` | |
| `boolean` | `BooleanType` | |
| `date`, `date_nanos` | `TimestampType` | `_source` holds the client's input, parsed with the mapping's `\|\|`-separated formats in order (default `strict_date_optional_time\|\|epoch_millis`). No offset means UTC. Only ISO-8601-style built-in formats and `epoch_millis` / `epoch_second` are parsed (list in the README); custom formats (`dd/MM/yyyy`) and other built-in formats (`basic_date_time`, `ordinal_date`, ...) → `StringType` with the raw value. |
| `binary` | `BinaryType` | Base64 in `_source`. |
| object | `StructType` | |
| `nested` | `ArrayType(StructType)` | |
| `geo_point` | `StructType(lat, lon)` | Inputs: object, `[lon, lat]`, `"lat,lon"`, WKT `POINT`, geohash (decoded). |
| `dense_vector` | `ArrayType(DoubleType)` | |
| `flattened`, disabled object, `geo_shape`, ranges, `join`, others | `StringType` | JSON-encoded. |

Any field can hold an array of values without a mapping change; the mapping doesn't tell. By default scalars and objects keep the first value and strings keep all values as a JSON array; the `array_fields` table option turns listed fields into `ArrayType` columns.

## **Sources and References**

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|---|---|---|---|---|
| Official Docs | https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-resolve-index | 2026-12-09 | High | Discovery of indices, aliases, data streams in one call; `expand_wildcards` |
| Official Docs | https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-get-mapping | 2026-12-09 | High | Mapping response keyed by concrete index |
| Official Docs | https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-open-point-in-time | 2026-12-09 | High | PIT open/close, keep_alive |
| Official Docs | https://www.elastic.co/docs/reference/elasticsearch/rest-apis/paginate-search-results | 2026-12-09 | High | `search_after` with PIT and `_shard_doc` tie-breaker |
| Official Docs | https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/field-data-types | 2026-12-09 | High | Field types |
| Official Docs | https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-security-create-api-key | 2026-12-09 | High | API key header and `encoded` value |
| Official Docs | https://www.elastic.co/docs/reference/elasticsearch/security-privileges | 2026-12-09 | High | `read`, `view_index_metadata` |
| Live test | Local Elasticsearch 8.19.0 (Docker, security on, API key with `read` + `view_index_metadata`) | 2026-12-09 | High | Response shapes of all six endpoints (simulator validation report: 0 mismatches), sort value units, PIT behavior |
