# `rss` connector version history

Newest releases first. Versions match `version` in `sources/rss/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-16 - INITIAL

### Changes
- First version of the generic RSS / Atom feed connector.
- **Source:** any RSS 2.0, RSS 1.0 (RDF) or Atom 1.0 feed, addressed by the `feed_url` table option.
- **Connection:** optional `auth_type` (none, basic, bearer), `username`, `password`, `token`, `base_url` (required with `auth_type` or `extra_headers`), `user_agent`, `timeout_seconds`, `max_retries`, `extra_headers`.
- **Tables:** `items` (one row per entry, cdc keyed on feed_key and item_id, cursor `fetched_at`) and `feeds` (one row per feed, snapshot, keyed on feed_key).
- **Feed identity:** `feed_key` hashes the full feed URL, so two URLs that differ only in a query value are separate feeds. `feed_url` in rows is redacted: userinfo and fragment dropped, query values masked as `***`.
- **Change detection:** an entry is emitted when its content changes, whatever its dates. An unchanged feed returns no rows.
- **Ingestion types used:** `cdc`, `snapshot`.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.
- No new dependency: HTTP uses `requests`, which the framework already declares.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/390
