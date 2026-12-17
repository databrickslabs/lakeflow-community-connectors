# Lakeflow OpenAPI Community Connector

This connector reads any REST API that is described by an OpenAPI 3.0, OpenAPI 3.1
or Swagger 2.0 document. You do not write a connector for each API. You point the
connector at the API's document, and each GET operation that returns a collection
becomes a table.

## Prerequisites

- The API's OpenAPI or Swagger document, as a URL to a JSON or YAML file, or as
  text you can paste into the connection.
- Credentials for the API, if it requires them: a bearer token, a username and
  password, or an API key.
- The API must return JSON.

## Setup

### Required Connection Parameters

Provide the following parameters in your connector options. Set `spec_url` or
`spec_json` (at least one). Set `base_url` on the connection too whenever the connection has credentials or `extra_headers`; the connector refuses to start without it, as described under [Credentials](#credentials). All other parameters are optional unless marked as required for a particular `auth_type`.

| Name | Type | Required | Description |
|---|---|---|---|
| `spec_url` | string | Yes, unless `spec_json` is set | URL of the document (JSON or YAML). Downloaded without credentials. Set it on the connection: the document decides which endpoints the credentials are used against. Example: `https://api.example.com/openapi.json` |
| `spec_json` | string | Yes, unless `spec_url` is set | The document inline, as JSON or YAML text. Use it for a private document. When both are set, `spec_json` is used. `spec_url` then serves the document's `$ref` links to other files, and its origin is the one that the server check below compares against. Set it on the connection, for the same reason as `spec_url`. |
| `base_url` | string | Yes with `bearer`, `basic` or `api_key`, and with `extra_headers`; otherwise No | Overrides the API base URL. Without credentials, the default comes from the document (`servers`, or `host`, `schemes` and `basePath`). With credentials it is required, and it is the only host that receives them: the document's servers are never used for that. Set it on the connection with the credentials. Example: `https://api.example.com/v2` |
| `auth_type` | string | No | `none` (default), `bearer`, `basic` or `api_key` |
| `token` | string | When `auth_type` is `bearer` | Bearer token. Sent as `Authorization: Bearer <token>`. |
| `username` | string | When `auth_type` is `basic` | Username for HTTP basic authentication |
| `password` | string | When `auth_type` is `basic` | Password for HTTP basic authentication |
| `api_key` | string | When `auth_type` is `api_key` | The API key |
| `api_key_name` | string | No | Header or query parameter name for the key. Default `X-API-Key`. Set it on the connection: a table option of the same name would change where the key is sent. |
| `api_key_in` | string | No | `header` (default) or `query`. Use `header` wherever the API accepts it. A `query` key is part of the request URL; see the security note below. Set it on the connection: a table option of the same name would move the key. |
| `extra_headers` | string | Yes, with `base_url` on the connection | JSON object of extra headers, for example `{"X-Tenant": "acme"}`. Sent only to `base_url`'s host, so `base_url` is required with it. |
| `timeout_seconds` | string | No | Per-request timeout in seconds. Default `60`. |
| `max_retries` | string | No | Retries for transient failures. Default `5`. |
| `max_pages` | string | No | Safety cap on pages in one read. For incremental reads it counts pages that move the cursor, and a snapshot read fails above it. Default `1000`. |

Connection values are validated when the connector starts, and table options when a
table is used. A bad value fails with a message that names the option.

Credentials are sent only to the API's own host. A redirect to another host is
refused, and so is a pagination link that points to another origin (scheme, host or
port).

#### Credentials

Set `base_url` on the connection itself, in the same connection as the credentials. The platform refuses any pipeline option that tries to override a connection option, so a table cannot send the token, password, API key or extra headers to another host. Set `spec_url` or `spec_json`, `api_key_name` and `api_key_in` on the connection too. A table that could choose the document chooses the endpoints the credentials are used against, and a table that could change `api_key_in` moves the key into the request URL. An option that is not set on the connection can be supplied by any pipeline spec, so never rely on a table-level default for a security setting.

`base_url` is required whenever `auth_type` is not `none` or `extra_headers` is set. Without it the connector refuses to start, before it fetches the document. It must also be an `https` URL, so credentials are never sent in plain text. Credentials and `extra_headers` go only to `base_url`'s origin, and the document's `servers` entry is never used as their origin, so a document cannot name the host that receives them, even one that `spec_url` points to. The document is fetched without credentials, from whichever host `spec_url` names, and a `spec_url` on another host than the API is allowed. The document's own `$ref` links are fetched only from the `spec_url` origin.

Without credentials, `base_url` is optional and the document's `servers` entry sets the base URL.

### Where to find the document

Most APIs publish their document at a path such as `/openapi.json`,
`/swagger.json` or `/v3/api-docs`, or on their developer portal. If the API does
not publish one, paste the document into `spec_json`.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:

1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source, or create a new one.

The connection can also be created using the standard Unity Catalog API.

This connector has table-specific options (listed under "Table Configurations"),
so **`externalOptionsAllowList` is a required connection option**. Set it to this
full list of options:

```
path_params,query_params,records_path,pagination,page_param,page_size_param,page_size,start_page,offset_param,limit_param,pagination_cursor_param,next_cursor_path,next_url_path,ingestion_type,primary_keys,cursor_field,cursor_param,cursor_lookback_seconds,start_cursor,max_records_per_batch,digest_exclude,allow_empty_snapshot
```

## Supported Objects

Tables are the GET operations of the document whose success response is a JSON
collection. Their names come from the operation's `operationId`, sanitized to
letters, digits and underscores. An operation without an `operationId` is named
from its method and path, for example `get_stores_storeId_toys`. Use the names
exactly as `list_tables` shows them. The bundled example document (a Petstore-style
API used by the tests) lists three tables: `listPets`, `list_orders` and
`get_stores_storeId_toys`.

Not every GET is listed. Single-entity responses (one object with no array) and
operations whose records are not objects are skipped.

Primary keys come from the `primary_keys` table option, or from a top-level `id`
column when there is one. The ingestion type depends on the options you set:

- **snapshot** (the default): the whole table is read on every run.
- **cdc**: incremental, when `cursor_field` and `cursor_param` are set and the
  table has a primary key. Only records newer than the last run are read, and
  they are merged by primary key.
- **append**: incremental, with or without a primary key. Set `ingestion_type=append`.
  Append never reads late records (see `cursor_lookback_seconds`).

A table with cursor options but no primary key (no `id` column and no
`primary_keys`) is read as a snapshot, and the connector logs a warning. To read it
incrementally, set `ingestion_type=append` as well.

A snapshot with no primary key gets a synthetic `_row_key` string column, and
`_row_key` is its primary key. The value is the SHA-256 of the record's canonical JSON
(sorted keys, integral floats as integers), followed by `:n` for the n-th identical
record in the same read, so exact duplicate rows stay distinct and the keys are stable
while the source returns the same rows. The key identifies the whole row: a change to any
field gives the row a new key, so in SCD type 1 the old row is deleted and the new one
inserted. If the API already has a `_row_key` field, set `primary_keys` to a field that
identifies a row. Setting `primary_keys` yourself also turns the synthetic column off.

For incremental reads, `cursor_param` must be a query parameter the API uses to
return only records at or after a given value (for example `updated_since`). The
API must also return records in ascending order by the cursor field. The
connector checks the order on each read and fails if it is wrong.

Timestamps in a `format: date-time` column are converted whether they carry `Z`, a
`+hhmm` offset or 7 fraction digits. A value with no offset is read as UTC.

## Table Configurations

These options are set on each table. Include them in `externalOptionsAllowList`.

| Option | Default | Description |
|---|---|---|
| `path_params` | none | JSON object for the path placeholders, for example `{"storeId": "s1"}`. Required when the path has placeholders. |
| `query_params` | none | JSON object of query parameters sent on every request, for example `{"status": "sold"}` |
| `records_path` | auto | Dotted path to the records array in the response, for example `data` or `result.elements`. Overrides the automatic choice for a table that is already listed. It cannot add an operation the connector does not list, such as one whose response has several arrays and no clear records array. |
| `pagination` | detected | `none`, `page`, `offset`, `cursor`, `link_header` or `next_url`. Set it when detection is wrong or ambiguous. |
| `page_param` | detected (`page`) | Page number parameter, for `page` pagination |
| `page_size_param` | detected | Page size parameter, for `page` pagination |
| `page_size` | server default | Records per page, sent as the page size or limit parameter. Requires a page size parameter. |
| `start_page` | parameter default, else `1` | First page number, for `page` pagination |
| `offset_param` | detected (`offset`) | Offset parameter, for `offset` pagination |
| `limit_param` | detected | Limit parameter, for `offset` pagination |
| `pagination_cursor_param` | detected (`cursor`) | Request parameter that carries the next cursor, for `cursor` pagination |
| `next_cursor_path` | detected | Body property that holds the next cursor, for example `next_cursor`. Required for `cursor` pagination when it cannot be detected. |
| `next_url_path` | detected | Body property that holds the next page URL, for example `links.next`. Required for `next_url` pagination when it cannot be detected. |
| `ingestion_type` | auto | `snapshot`, `cdc` or `append` |
| `primary_keys` | `id` if present, else `_row_key` for a snapshot | Comma-separated top-level column names, for example `id,line_no` |
| `cursor_field` | none | Top-level column used as the incremental cursor, for example `updated_at` |
| `cursor_param` | none | Query parameter the API uses to filter by the cursor, for example `updated_since`. Required with `cursor_field`. |
| `cursor_lookback_seconds` | `0` | Seconds to step back from the stored cursor on each request, to catch records committed late. Timestamp cursors with `cdc` only; `append` refuses it. |
| `digest_exclude` | none | Comma-separated top-level columns to leave out of the record content of a `cdc` table, or of an `append` table without a primary key, for example `url,fetched_at`. Use it for fields that change on every request. |
| `start_cursor` | none | The first cursor value to read from when no previous run has stored one. A value without a time zone is read as UTC. A timestamp is sent to the server in ISO 8601 with an explicit offset, for example `2024-01-01T00:00:00+00:00`. |
| `max_records_per_batch` | `10000` | Maximum records returned by one read. Must be at least 1. |
| `allow_empty_snapshot` | `false` | Snapshot tables only. Write the table when a read returns no records. By default such a read fails, because the snapshot apply would delete every row. Set `true` only when the source is really empty. |

### How pagination works

When `pagination` is not set, the connector picks a style from the operation's
parameters and response:

- `offset` if the operation has an `offset` (or `skip`) parameter.
- `page` if it has a `page` (or `page_number`) parameter.
- `cursor` if it has a cursor parameter and the body holds a next cursor.
- `link_header` if the response declares a `Link` header.
- `next_url` if the body holds a string next-page URL.
- `none` otherwise.

Detection refuses an ambiguous match and asks for the `pagination` option instead.
Reading stops on an empty page or when there is no next page. A server that keeps
returning the same page raises an error.

A read never returns only the first page of a table it could not finish. If the
response shows another page that the chosen style does not follow, the read fails and
names the property or header. That covers `pagination=none` with a `Link` header that
has `rel="next"`, or a next cursor or URL in the body, and a cursor or next-URL walk
whose next-page property is empty or missing while another next-page property has a
value. Set `pagination` and `next_cursor_path` or `next_url_path` to match the API.

### How incremental reads work

Each run stores the greatest cursor value it read, and which records it has already
read at that value. The next run starts from there, so records are neither lost nor
duplicated, even when several records share a cursor value. Timestamps are compared as
instants, so offsets such as `+05:30` are ordered correctly.

A record is identified at the stored cursor value by its primary key when it has one.
A `cdc` record is also compared by its content: its declared columns, less the
`digest_exclude` columns. A changed version of a `cdc` row at the stored cursor value is
read again. A row that changes on every request, such as one with a signed URL, is read
again at most twice in a row at one cursor value. The count is kept for each row, so one
row's changes do not use up another row's budget. After that the connector stops
re-reading changes to that row at that value, logs a warning that names the table and an
example primary key, and the table converges. List the fields that change on every request
in `digest_exclude` to stop the re-reads altogether. Adding `digest_exclude` to a table that
already has rows re-reads the stored cursor value once, because the stored entries were
built from the older content.

An `append` table without a primary key identifies a record by its declared columns, less
the `digest_exclude` columns. Fields the document does not declare are not stored, so they
do not take part in a record's identity either. Two identical rows in one read are both
kept, and a record that changes only in an excluded column is not read again. Records with a cursor value
later than the moment the read started are not read yet. The cursor stays before them,
and a later run reads them.

When a page moves the cursor, the next page request starts again at the new cursor
value, not at a numeric offset. Rows that move while a read runs therefore cannot make
the read skip a row. Reads stop after `max_records_per_batch` records. The next batch
continues from the stored position.

A snapshot read that hits `max_pages` fails rather than returning part of the
table, because a partial snapshot would delete the rows it did not return.

A snapshot read that returns no records fails too, and the error names the table and
`allow_empty_snapshot`. An empty response cannot be told apart from an emptied source, and
the snapshot apply would delete every row. Set `allow_empty_snapshot=true` on that table to
write an empty table on purpose. The option is refused on `cdc` and `append` tables, which
never delete rows.

### API keys in the query string

`api_key_in=query` is supported for APIs that accept no other form, but it has a cost. The
key is added to every request URL, so a proxy, load balancer or access log on the path can
record it. The connector logs one warning per
connector instance when this placement is set. Use `api_key_in=header` (the default, with
`api_key_name` set to the header the API reads) wherever the API accepts it.

The connector keeps the key out of its own output. It is not in error messages, in the
retry log lines, in the stored offset, or in next-page error messages, and an API that echoes
the key back in an error body has it replaced by `***`. One limit remains: setting the
`urllib3` or `requests` loggers to DEBUG prints every request URL, query string included,
and that logging is configured outside this connector.

### Retries and errors

- Retried: HTTP 408, 429, 500, 502, 503 and 504, and connection errors and timeouts.
  Retries use exponential backoff (1, 2, 4, ... seconds, up to 30). A `Retry-After`
  header is honoured up to 60 seconds. A longer `Retry-After` fails at once without
  retrying, and the error says how long the server asked to wait.
- Not retried: other 4xx responses. They fail with the status, the URL without the
  query string, and the start of the response body with the connection's secrets
  replaced by `***`.
- Exhausted retries fail. A failed request never produces an empty table.
- A response that is not JSON, or that lacks the records array, fails.
- A response that shows another page the connector does not follow fails (see
  "How pagination works").

### Changing-row warning

A `cdc` table logs `changed again on every read ... Add the fields that change on every
read to digest_exclude` when a row keeps changing at one cursor value. The warning gives
an example primary key. Compare two responses for that row, list the fields that differ
in `digest_exclude`, and the warning stops. Until then, changes to that row at that cursor
value are not read. `digest_exclude` takes top-level columns only: for a field inside a nested
object, list its top-level parent column. A `digest_exclude` on a `snapshot` table, or on an
`append` table with a primary key, is refused.

## Data Type Mapping

| Document type | Column type |
|---|---|
| `integer` | `BIGINT` |
| `number` | `DOUBLE` |
| `boolean` | `BOOLEAN` |
| `string` | `STRING` |
| `string` with `format: date-time` | `TIMESTAMP` (naive values are UTC) |
| `string` with `format: date` | `DATE` |
| `object` with declared properties | `STRUCT` (nested fields are kept) |
| `array` | `ARRAY` |
| Free-form object, recursive reference, or a type that varies | `STRING` holding JSON text |

Every column is nullable. An empty object in the response is stored as `NULL`.
`allOf` properties are merged into one struct. `oneOf` and `anyOf` of objects merge
their properties. A JSON text column holds every value as JSON, so a string is stored
quoted (`"abc"`) and `"true"` and `true` stay different. A `string` column that
receives a boolean, number or object stores that value's JSON text (`true`,
`{"a": 1}`), not a Python representation.

## How to Run

### Step 1: Create the connection

Create a connection as described under "Create a Unity Catalog Connection", with the
connection parameters above.

### Step 2: Configure the pipeline

In the pipeline's table configuration, use the table name from `list_tables` as
`source_table`. Set any table options it needs. For example, for a table whose path
has a placeholder:

```json
{
  "source_table": "get_stores_storeId_toys",
  "table_configuration": {
    "path_params": "{\"storeId\": \"s1\"}"
  }
}
```

For an incremental table:

```json
{
  "source_table": "list_orders",
  "table_configuration": {
    "cursor_field": "updated_at",
    "cursor_param": "updated_since",
    "max_records_per_batch": "5000"
  }
}
```

### Step 3: Run and schedule the pipeline

Run the pipeline. Incremental tables pick up where the previous run stopped.

#### Troubleshooting

- **"the path ... needs [...]"**: set `path_params` for the table.
- **"requires the query parameter ..."**: the operation has a required query
  parameter. Set it with `query_params`.
- **"the server returned the same page twice"**: the API ignores the paging
  parameter. Set `pagination` explicitly, or check the parameter name.
- **"refusing to send credentials there"**: a pagination link points to another
  host. The connector does not follow it.
- **"out of ascending ... order"**: an incremental table's API does not sort by the
  cursor. This connector cannot checkpoint such a read safely, so it stops with this error.
- **"the operation has both offset and page parameters"**, or **"looks cursor-paginated
  but its next-page location is not clear"**: set the `pagination` option. For cursor
  pagination also set `next_cursor_path`; for next-URL pagination set `next_url_path`.
- **"cursor pagination needs the next_cursor_path option"** or **"next_url pagination
  needs the next_url_path option"**: set the named option.
- **"cursor options ignored"** in the log: the table has no primary key, so it was read
  as a snapshot. See the ingestion types above.
- **"the snapshot read returned no records"**: the table is empty at the source, or its
  filters or path parameters match nothing. Check the table options. Set
  `allow_empty_snapshot=true` only if the empty table is correct.
- **HTTP 401 or 403**: check the credentials and `auth_type`.

## Limitations

- Only GET operations are listed. The connector does not write to the API.
- `securitySchemes` in the document are not used to pick credentials. Configure
  `auth_type` yourself. OAuth 2.0 flows are not handled. Use a token obtained
  separately with `auth_type=bearer`.
- Records are read from the top level of the response, or one level down under a
  single object. Deeper envelopes need a different document.
- Cursor pagination reads the next cursor from the body. Cursors in headers are not
  supported.
- Operation-level and path-level `servers` are not used. Only the document's first
  server, or `base_url`, sets the base URL.
- Incremental reads need an API that filters by the cursor and returns records in
  ascending cursor order.
- Within one cursor value that spans more than a page, an offset or page walk pages
  through the records by position. If a record with that same cursor value is updated
  or deleted while the walk is on that group, the next record of the group can be
  skipped. Cursor, next-link and next-URL walks follow the API's own position and are
  not affected by the connector.
- `append` tables cannot see a record written with a cursor value earlier than the
  stored cursor. Only `cdc` reads late records, through `cursor_lookback_seconds`.
- An `append` table without a primary key keeps one row per distinct record. If a
  declared field changes on every request (a signed URL, a fetch time), list it in
  `digest_exclude`. Without that, the same record is appended again on each read.
- A `cdc` row that changes again at the same cursor value is read again, but only for two
  reads in a row. If a declared field changes on every request, the connector then stops
  re-reading changes to that row at that cursor value and logs a warning. Until the cursor
  moves, later changes to that row are not read. Put the changing field in
  `digest_exclude`. The guarantee covers a field that changes on every request. A field that
  changes in some reads and is clean in others restarts its count after each clean read, so
  it can be re-read for as long as it keeps changing; list it in `digest_exclude`.
- A restart gives the connector a later read-time limit. A replay that starts from the
  logged offset may read past the logged end offset, and an `append` table then holds the
  rows read past it twice. Keep `append` tables on an API whose rows are not written after
  the read starts, or accept the duplicates.
- A `cdc` read whose offset holds a changing row cannot be replayed to the same end
  offset. The framework's replay then warns that it stopped short of the logged end. The
  next batch starts from the logged end, so the rows that changed are read once more.
- Within one cursor value, an `append` table that uses offset or page pagination can
  read a record twice when a new record with that cursor value is inserted ahead of the
  current position during the walk. Cursor, next-link and next-URL walks are not
  affected.
- A lookback window that spans more pages than the page budget (`max_pages` times 10)
  stops every read with an error before it reaches a new record, so the table does not
  advance until the window or the budget is changed. Keep `cursor_lookback_seconds` small
  relative to the page size and `max_pages`.
- A cursor value shared by more records than one batch is walked again from its start
  on every batch, and its offset holds one entry per record. For a very large tie
  group, the cost grows with its size, and a read fails once the group needs more pages
  than `max_pages` allows.
- A next-page property that the document does not declare is used as written, and a
  warning is logged. If the API omits its next cursor on the last page, the walk ends
  there. A misspelt `next_cursor_path` is caught when the response shows the real
  property, but not when the response shows no next page at all.

## References

- OpenAPI Specification 3.0.3 and 3.1.0: https://spec.openapis.org/
- Swagger (OpenAPI) Specification 2.0: https://swagger.io/specification/v2/
- Research notes for this connector: `openapi_api_doc.md` in this directory.
