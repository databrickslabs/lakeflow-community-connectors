# **OpenAPI / Swagger Connector API Documentation**

This document describes the *document formats* this connector reads, not one
service. The connector takes any REST API described by an OpenAPI 3.0, OpenAPI
3.1 or Swagger 2.0 document, so the tables it exposes depend on the document
the user supplies.

**Research basis.** This was written from the published specifications listed
under "Sources and References". The connector's behaviour was verified against
the fixture documents in `tests/unit/sources/openapi/_openapi_fixtures.py`. No
live web fetch was made during this write-up. Anything the spec leaves open is
marked as an implementation choice.

## **Authorization**

The document describes security (`components.securitySchemes` in OpenAPI 3,
`securityDefinitions` in Swagger 2). The connector does not read it to choose
credentials. Authentication is configured by the user through the `auth_type`
connection option:

| Scheme in the document | Connector option |
|---|---|
| HTTP bearer | `auth_type=bearer`, `token` |
| HTTP basic | `auth_type=basic`, `username`, `password` |
| API key in header | `auth_type=api_key`, `api_key_in=header`, `api_key_name`, `api_key` |
| API key in query (use only when the API accepts no header) | `auth_type=api_key`, `api_key_in=query`, `api_key_name`, `api_key` |
| OAuth 2.0 | Not handled by the connector. Use `auth_type=bearer` with a token obtained out of band. |

The document itself is downloaded without credentials (`spec_url`). Credentials
go only to the API's own origin (scheme, host and port). A redirect to another
host is refused.

## **Object List**

A table is one **GET operation** whose success response is a JSON collection.

- *Success response.* The `200` response is used. Otherwise the first `2xx`
  response is used, then `default`. The response must be JSON: an OpenAPI
  `application/json` (or `+json`) media type, or a Swagger response whose
  `produces` includes JSON or is absent.
- *Collection.* The response schema is either an array, or an object that
  holds the records in one array property. See "Records location" below.
- *Not listed:* non-GET operations, operations without a JSON collection
  response, responses whose items are not objects with declared properties
  (for example arrays of strings), and objects with no array (single entities).
- *Table name.* The sanitized `operationId` (non-alphanumeric characters become
  `_`), for example `list-orders` becomes `list_orders`. An operation without an
  `operationId` gets `get_<path>`, for example `get_stores_storeId_toys`. Names
  are unique case-insensitively. Collisions fall back to the method and path,
  then get a numeric suffix. Operations are visited in path order, so the result
  is deterministic for a given document.

The bundled example document (a Petstore-style API used by the tests) lists three
tables: `listPets`, `list_orders` and `get_stores_storeId_toys`.

### Records location

The records are found in this order:

1. The response is a top-level array.
2. The response object has one array property. That property is the records
   array if it is named `data`, `items`, `results`, `records` or `value`, or if
   no sibling property is an object. A sibling object suggests an entity (for
   example a pet with a `category` object), so such an operation is not listed.
3. The response object has several array properties. The first of `data`,
   `items`, `results`, `records` and `value` present is used. Otherwise the
   operation is not listed.
4. The response object has no array property. If exactly one of its object
   properties holds exactly one array (by rules 2 and 3), that array is used,
   addressed as `<object>.<array>`.

The table option `records_path` (dotted path) overrides the choice for a table that
is already listed. Use it when the document has several candidate arrays and the
wanted one is not the preferred one. It does not make an operation appear: an
operation with no clear records array is not listed, and is not reachable with
this option.

### Path parameters

A path template such as `/stores/{storeId}/toys` is listed. Its placeholders
must be supplied by the table option `path_params`, a JSON object such as
`{"storeId": "s1"}`. Values are URL-encoded. Without them the table fails with
a message naming the missing placeholders.

## **Object Schema**

The schema of a table is the item schema of its records, mapped as described in
"Field Type Mapping". The schema comes from the document only. Listing and
schema calls make no request to the API.

**Base URL.** OpenAPI 3: the first `servers` entry, with server variables
replaced by their defaults. A relative URL is resolved against `spec_url`.
Swagger 2: `schemes` (https preferred), `host` and `basePath`. The `base_url`
option overrides both, and it is required when credentials or `extra_headers` are set: credentials never go to a host named by `servers`. Operation-level and path-level `servers` are not used.

## **Get Object Primary Keys**

- The table option `primary_keys` (comma-separated list). It must name top-level
  columns.
- Otherwise `id`, when the record has a top-level `id` column.
- Otherwise none.

## **Object's ingestion type**

| Condition | Ingestion type |
|---|---|
| No cursor options | `snapshot` |
| `cursor_field` and `cursor_param` set, and a primary key | `cdc` |
| `cursor_field` and `cursor_param` set, no primary key | `snapshot` (with a warning) |
| `ingestion_type=append` (explicit) with `cursor_field` and `cursor_param` | `append` |
| `ingestion_type=cdc` (explicit) with a primary key | `cdc` |

`cursor_param` is the query parameter that the server uses to filter by the
cursor (for example `updated_since`). The server must filter with it. Without a
server-side filter, each run re-reads the table.

Incremental reads require the server to return records in **ascending cursor
order**. The connector checks this on every read and fails if it is not met.
It is the only way to cut a batch safely.

## **Read API for Data Retrieval**

### Pagination

Styles are set per table with the `pagination` option, or detected from the
operation:

| Style | Detected when | Request | Stops when |
|---|---|---|---|
| `offset` | Query parameters `offset` (or `skip`) are declared | `offset=N` plus `limit` if declared | An empty page. The offset advances by the number of records returned. |
| `page` | Query parameter `page` (or `page_number`) is declared | `page=N` plus `per_page` if declared. Start page is the parameter's declared default, else 1. | An empty page |
| `cursor` | Request parameter `cursor` (or `page_token`, and similar) and a body property `next_cursor` (or `next_page_token`, and similar) | Previous body value in the same parameter | The body value is missing, null or empty |
| `link_header` | The response declares a `Link` header | Follows `rel="next"` | No `rel="next"` |
| `next_url` | A body property named `next`, `next_url`, `nextLink` (or similar) with string type | Follows the URL | The URL is missing, null or empty |
| `none` | None of the above | One request | Always |

Detection refuses an ambiguous match, for example `offset` together with `page`,
or a cursor parameter with no known next-cursor property. It then asks for the
`pagination` option. Detection reads the document only. The server may behave
differently from its document, and an explicit option is the way to fix that.

Every next link must stay on the origin of `base_url`. A link to another host
raises an error. The connector never sends credentials to another host.

A server that returns the same page again (for example, one that ignores the
`offset` parameter) raises an error rather than looping.

### Query parameters

- `query_params` (JSON object) adds static query parameters to every request.
  It cannot set a parameter the connector manages.
- A required query parameter of the operation must be provided through
  `query_params`, or it is covered by pagination or the cursor filter.
  Otherwise the table fails before any request.

### Incremental reads

The offset for an incremental table is `{"cursor": <raw value of the greatest
cursor seen>, "seen": [digests of the records already read at that cursor]}`.
Records at the cursor value are compared by digest, so a batch can be cut at
any record. Records are neither lost nor duplicated, even when many share one
cursor value. Timestamps are compared as timezone-aware instants, so an offset
such as `+05:30` orders correctly.

- `cursor_lookback_seconds` widens the next request by that many seconds. The
  lookback is applied to the request only, never to the stored offset.
- `start_cursor` is the first cursor used when no offset exists yet. A naive
  value is read as UTC, keeping its time of day. A timestamp is sent to the server
  in ISO 8601 with an explicit offset, for example `2024-01-01T00:00:00+00:00`, so
  a date-only value is sent with `T00:00:00+00:00` added.
- When the stored cursor is at or after the time the read started, the read
  returns at once, so a trigger never chases data that keeps arriving.

## **Field Type Mapping**

| Document schema | Spark type | Notes |
|---|---|---|
| `integer` (any format) | `LongType` | Never `IntegerType`, which can overflow |
| `number` | `DoubleType` | |
| `boolean` | `BooleanType` | |
| `string` | `StringType` | |
| `string`, `format: date-time` | `TimestampType` | The framework parses ISO 8601. A value it cannot parse is handled by the framework's coercion. |
| `string`, `format: date` | `DateType` | |
| `object` with `properties` | `StructType` | Nothing is flattened |
| `array` | `ArrayType` of the item type | |
| Free-form object (`additionalProperties` only, no properties) | `StringType` holding JSON text | `MapType` is avoided: it would store nested values as Python repr |
| Recursive reference | `StringType` holding JSON text | Detected by a cycle in the reference chain. The depth limit is 12. |
| `allOf` | Properties of all members merged into one `StructType` | Conflicting definitions of a property fall back to JSON text |
| `oneOf` / `anyOf` of objects | Properties of the alternatives merged | |
| `oneOf` / `anyOf` of one non-null type | That type | `null` alternatives are ignored |
| `const` string, or `enum` of strings | `StringType` | |
| OpenAPI 3.1 type array (`["string", "null"]`) | The non-null type | |
| OpenAPI 3.1 type array with several non-null types | `StringType` holding JSON text | |
| Anything else | `StringType` holding JSON text | |

All columns are nullable. A value that is an object in the response is kept
raw, and the framework maps it to the struct. An empty object `{}` becomes
`NULL`, because the framework rejects an empty dict in a struct field. JSON-text
columns hold `json.dumps` of the value, with sorted keys. A JSON string value is
stored unquoted.

## **Errors and retries**

- Retried: HTTP 408, 429, 500, 502, 503 and 504, and connection errors and
  timeouts. Backoff is exponential (1s, 2s, 4s, ...), capped at 30s. A
  `Retry-After` header (seconds or HTTP-date) is honoured up to 60s. A longer one
  raises at once, with the requested wait in the message.
- Not retried: other 4xx and 3xx responses. They raise immediately.
- Exhausted retries raise. They never return empty data.
- Error messages show the URL without its query string, so an `api_key` in the
  query never appears in logs or errors. The key is also kept out of retry logs, next-page
  error messages and stored offsets. A query key still sits in the request URL, which
  proxies and server logs can record.
- An empty response on a snapshot table fails the read, because the snapshot apply would
  delete every row. `allow_empty_snapshot=true` writes the empty table instead.

## **Known limits of this research**

- Only GET operations are listed. Write operations are out of scope.
- `securitySchemes` are not used to configure credentials.
- Callbacks, webhooks and operation-level `servers` are not used.
- `oneOf` and `anyOf` only merge object properties and collapse identical
  scalars. Other combinations are kept as JSON text.
- A GET whose response is a bare array of scalars (for example `["a", "b"]`) is
  not listed, because there are no object rows to make a table of.
- Cursor pagination reads one token from the body. Cursors carried in headers
  are not supported.

## **Sources and References**

- OpenAPI Specification 3.0.3, https://spec.openapis.org/oas/v3.0.3
- OpenAPI Specification 3.1.0, https://spec.openapis.org/oas/v3.1.0 (JSON Schema
  2020-12 dialect)
- Swagger (OpenAPI) Specification 2.0, https://swagger.io/specification/v2/
- JSON Pointer, RFC 6901, https://www.rfc-editor.org/rfc/rfc6901
- Web Linking, RFC 8288 (`Link` header; obsoletes RFC 5988),
  https://www.rfc-editor.org/rfc/rfc8288
- HTTP semantics, `Retry-After`, RFC 9110 section 10.2.3,
  https://www.rfc-editor.org/rfc/rfc9110
- Connector tests: `tests/unit/sources/openapi/test_openapi_lakeflow_connect.py`
