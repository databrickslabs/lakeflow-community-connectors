# `openapi` connector version history

Newest releases first. Versions match `version` in `sources/openapi/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-16 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** any REST API described by an OpenAPI 3.0, OpenAPI 3.1 or Swagger 2.0 document, given by URL or inline.
- **Connection:** none, bearer token, HTTP basic auth or API key (header or query). Retries on 408, 429, 500, 502, 503 and 504, honouring `Retry-After`.
- **Tables:** one per GET operation whose success response is a JSON collection. Table names come from the sanitized `operationId`, else the method and path.
- **Pagination:** offset, page, cursor, `Link` header and next-URL in the body, detected from the document or set per table. Next links to another host are refused.
- **Ingestion types used:** `snapshot`, `cdc` (when a cursor and a primary key are set), `append` (only when requested).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.
- New dependencies: `requests` and `pyyaml`, both already in the locked requirements.

### Upgrade instructions
- No action required.

### Rollback
- Not applicable: first version.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/392
