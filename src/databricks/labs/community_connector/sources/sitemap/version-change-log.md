# `sitemap` connector version history

Newest releases first. Versions match `version` in `sources/sitemap/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-16 - INITIAL

### Changes
- Requires framework `lakeflow-community-connectors>=0.2.0`: the snapshot reads follow the offset across batches (`batch_read_follows_offsets`), which the 0.1.0 framework does not do.
- First version. Reads a website's sitemaps (sitemaps.org protocol, sitemap indexes, gzip, robots.txt `Sitemap:` discovery) and fetches the listed pages.
- **Connection:** auth methods none, HTTP basic (username and password), bearer (token) and `extra_headers`; every method except `none` requires `base_url` (https), set on the connection with the credentials, because the platform refuses a pipeline option that overrides it. Secrets are sent only to `base_url`'s host; user agent; retries; robots.txt (RFC 9309 matching: longest rule wins, `*` and `$`); request pacing; a destination check that refuses non-public addresses; redirects followed hop by hop.
- **Tables:** `urls` (one row per sitemap URL, with image, news, video and alternate extensions) and `pages` (fetched HTML: title, description, canonical URL, language, headings, visible text, links, content hash; permanent failures recorded with `skipped_reason`).
- **Ingestion types used:** `snapshot` for both tables. Each run returns the complete listing; no state is kept between runs.
- **Fail-closed runs:** a run fails, rather than write a snapshot that deletes or blanks rows, when a sitemap or robots.txt cannot be read, when robots.txt is a markup page, when a listed sitemap returns 404/410 or has no URLs, when a page fails transiently or is refused (5xx, 429, 408, 401, 403, network error, redirect off the host, blocked address), or when the listing is empty or robots.txt disallows every page. Options: `max_failed_page_ratio`, `max_unfetched_page_ratio` (a run where most pages answer with a permanent 404/410 or other non-2xx status fails), `skip_missing_child_sitemaps` and `allow_empty_snapshot` relax these per table. A redirect into a path that robots.txt disallows is a failure, and so is a robots.txt `Sitemap:` line that is not http(s) after resolving relative paths.
- **Deterministic listings:** `max_urls` keeps the lowest URLs in URL order; a URL listed twice is one row, taken from the sitemap whose URL sorts first; host case is normalised.
- **Pages:** gzip page bodies served without `Content-Encoding` are decoded; a byte-order mark in HTML or robots.txt is honoured.

### Compatibility
- New connector; no existing tables.
- Requires framework `lakeflow-community-connectors>=0.2.0`.
- Dependencies: `requests` (already a framework dependency).

### Upgrade instructions
- No action required.

### Rollback
- Not applicable (initial version).

### References
- Connector API research: `sources/sitemap/sitemap_api_doc.md`
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/393
