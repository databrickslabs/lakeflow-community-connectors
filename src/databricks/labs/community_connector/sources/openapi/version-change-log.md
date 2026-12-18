# `openapi` connector version history

Newest releases first. Versions match `version` in `sources/openapi/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-16 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** any REST API described by an OpenAPI 3.0, OpenAPI 3.1 or Swagger 2.0 document, given by URL or inline.
- **Connection:** auth methods none, bearer token, HTTP basic auth, API key (header or query) and `extra_headers`. Any credential or `extra_headers` requires `base_url`, set on the connection with them, and the connector refuses to start without it, because the platform refuses a pipeline option that overrides it. Credentials and `extra_headers` go only to `base_url`'s origin, never to a host named by the document's `servers`. The document is fetched without credentials. `spec_url`, `spec_json`, `api_key_name` and `api_key_in` also belong on the connection, since a table option of the same name could choose the document or move the key. A query key logs one warning per connector instance and is kept out of errors, retry logs and offsets. Retries on 408, 429, 500, 502, 503 and 504, honouring `Retry-After`.
- **Tables:** one per GET operation whose success response is a JSON collection. Table names come from the sanitized `operationId`, else the method and path.
- **Pagination:** offset, page, cursor, `Link` header and next-URL in the body, detected from the document or set per table. Next links to another host are refused. A response that shows another page the chosen style does not follow fails the read; it is never returned as a complete table.
- **Ingestion types used:** `snapshot`, `cdc` (when a cursor and a primary key are set), `append` (only when requested). `append` refuses `cursor_lookback_seconds`, because late records could not be told apart from appended ones. A snapshot read that returns no records fails unless `allow_empty_snapshot=true` is set on that table.
- **Incremental reads:** a record is identified at the stored cursor value by its primary key (or, for `append` without one, by the whole record less `digest_exclude`). A `cdc` row whose content changes at its cursor value is read again, at most twice in a row for a field that changes on every request, then a warning names the table and an example primary key. Identical rows in one read are kept. A page that moves the cursor restarts at the new cursor value. Identity and row keys cover only the declared columns, so an undeclared field that varies does not duplicate or re-key rows. Records later than the read's start time are read by a later run, so a future-dated cursor value does not stop later updates.
- **Values:** `date-time` values with `+0000` offsets or 7-digit fractions convert, and naive values are UTC. A JSON column holds every value as JSON. A string column holds the JSON text of a non-string value.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.2.0`.
- New dependencies: `requests` and `pyyaml`, both already in the locked requirements.

### Upgrade instructions
- No action required.

### Rollback
- Not applicable: first version.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/392
