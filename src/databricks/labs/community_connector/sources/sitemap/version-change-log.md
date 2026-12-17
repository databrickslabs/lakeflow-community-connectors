# `sitemap` connector version history

Newest releases first. Versions match `version` in `sources/sitemap/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-16 - INITIAL

### Changes
- First version. Reads a website's sitemaps (sitemaps.org protocol, sitemap indexes, gzip, robots.txt `Sitemap:` discovery) and fetches the listed pages.
- **Connection:** optional none, HTTP basic, or bearer auth (secrets sent only to `base_url`'s host); user agent; retries; robots.txt; request pacing; a destination check that refuses non-public addresses; redirects followed hop by hop.
- **Tables:** `urls` (one row per sitemap URL, with image, news, video and alternate extensions) and `pages` (fetched HTML: title, description, canonical URL, language, headings, visible text, links, content hash; failed fetches recorded with `skipped_reason`).
- **Ingestion types used:** `snapshot` for both tables. Each run returns the complete listing; no state is kept between runs.

### Compatibility
- New connector; no existing tables.
- Requires framework `lakeflow-community-connectors>=0.1.0`.
- Dependencies: `requests` (already a framework dependency).

### Upgrade instructions
- No action required.

### Rollback
- Not applicable (initial version).

### References
- Connector API research: `sources/sitemap/sitemap_api_doc.md`
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/393
