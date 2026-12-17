# **Sitemap (sitemaps.org protocol) API Documentation**

This document describes the public, unauthenticated XML formats a website publishes to list its URLs, plus the robots.txt rules that point crawlers to those lists. The connector reads these files and then fetches the HTML of the listed pages.

## **Authorization**
- No authentication is defined by the sitemap protocol. Sitemaps and pages are normally public.
- The connector supports optional HTTP Basic (`auth_type=basic`) or Bearer (`auth_type=bearer`) for sites behind access control. Credentials and `extra_headers` are sent only to the connection's `base_url` host (which must be https), never to a host reached through a redirect, an index entry or a page link. A table whose `sitemap_url` or `site_url` is on another host is rejected.
- Example request (no auth):
  ```
  GET https://www.example.com/robots.txt
  User-Agent: lakeflow-sitemap-connector/0.1 (+https://github.com/databrickslabs/lakeflow-community-connectors)
  ```

## **Object List**
The connector exposes two tables. Their list is static and is not discovered from the site:

| Table | Source | Granularity |
|-------|--------|-------------|
| `urls` | Every `<url>` entry in every leaf sitemap reachable from the configured root | One row per listed URL |
| `pages` | HTTP GET of each URL listed in `urls` | One row per fetched URL |

Discovery of the leaf sitemaps (what the `urls` table walks):
1. If `sitemap_url` is set, that URL is the root. It may be a `<urlset>` (leaf) or a `<sitemapindex>` (index).
2. If `site_url` is set, the root sitemaps are the `Sitemap:` lines in `<scheme>://<host>/robots.txt`. If there are none, the fallback is `<scheme>://<host>/sitemap.xml`.
3. An index's `<sitemap><loc>` children are fetched recursively.

Example request to discover sitemaps:
```
GET https://www.example.com/robots.txt
...
Sitemap: https://www.example.com/sitemap_index.xml
```

## **Object Schema**
The schemas are fixed in code; there is no API that returns them.

Sitemap XML elements (namespace `http://www.sitemaps.org/schemas/sitemap/0.9`):

- `<urlset>` / `<url>`: `loc` (required, absolute URL, max 2048 chars), `lastmod` (optional, W3C datetime: `YYYY-MM-DD` or a full datetime with an optional timezone), `changefreq` (optional enum: always, hourly, daily, weekly, monthly, yearly, never), `priority` (optional decimal 0.0 to 1.0, default 0.5).
- `<sitemapindex>` / `<sitemap>`: `loc` (required), `lastmod` (optional).

Extension namespaces the connector reads (all optional, found under `<url>`):

- Images (`http://www.google.com/schemas/sitemap-image/1.1`): `image:image` with `image:loc`, `image:caption`, `image:title`. Up to 1,000 images per URL.
- News (`http://www.google.com/schemas/sitemap-news/0.9`): `news:news` with `news:publication/news:name`, `news:publication/news:language`, `news:publication_date`, `news:title`.
- Video (`http://www.google.com/schemas/sitemap-video/1.1`): `video:video` with `video:thumbnail_loc`, `video:title`, `video:description`, `video:content_loc`, `video:player_loc`, `video:duration`, `video:publication_date`.
- Alternates (`http://www.w3.org/1999/xhtml`): `xhtml:link rel="alternate" hreflang=... href=...` for multilingual variants.

Pages are read as HTML. Metadata is taken from `<title>`, `<meta name="description">` (or `og:description`), `<link rel="canonical">`, and `<html lang>`.

## **Get Object Primary Keys**
- `urls`: `sitemap_root` + `url`. `sitemap_root` is the configured `sitemap_url` or `site_url`, so the same URL listed under two configured sites produces two rows. `url` is the `loc` with its fragment removed.
- `pages`: `sitemap_root` + `url`, same reasoning.
- No API returns keys; they are static.

## **Object's ingestion type**
- `urls`: `snapshot`. Each run returns the complete listing; rows absent from the run are deleted by the snapshot apply.
- `pages`: `snapshot`. Each run fetches every listed URL; rows absent from the run (removed from the sitemap, or disallowed by robots.txt) are deleted.
- The connector keeps no state between runs, so no lastmod, ETag or content hash is used to skip work. `lastmod` is recorded in the output, not used to select rows.
- Primary key for both tables: `sitemap_root` + `url`.

## **Read API for Data Retrieval**

### Sitemap files
- `GET <sitemap url>`. Plain XML or gzip (`.xml.gz`). The gzip magic `1f 8b` is detected and decompressed with a size cap, and `Content-Encoding: gzip` is decoded by the HTTP client.
- Limits from sitemaps.org: at most 50,000 URLs and 50 MB uncompressed per file. An index may list up to 50,000 sitemaps.
- Connector limits: 50 MB per fetched file (compressed and decompressed), index depth 5, at most 1,000 sitemap files (indexes included) per table. A sitemap that exceeds a limit fails the run. Gzip input may hold several concatenated members.
- Entities: sitemap XML must use entity escaping (`&amp;`, `&lt;`, and so on). Documents containing a `<!DOCTYPE` or `<!ENTITY` declaration are rejected, in UTF-8, UTF-16 or UTF-32 (XXE and entity-expansion defence).
- A child sitemap that returns 404 or 410 is dropped from the run. Any other failure to read or parse a sitemap, a child whose address is non-public, and a listing with no readable leaf sitemap at all fail the run; the connector never writes a partial listing.

### robots.txt
- `GET <scheme>://<host>/robots.txt`, fetched once per origin per run. A failed fetch is cached for the run, so it is not retried for every URL.
- The `Sitemap:` directive is independent of user-agent groups and may point to another host.
- Rule matching: `urllib.robotparser` with the user-agent token from `user_agent`.
- HTTP status: 200 is parsed; other 4xx (except 429) means no restrictions; 429, 5xx, a network failure, or a file larger than 512 KiB fails the run rather than crawling without knowing the rules.
- `Crawl-delay` is honored when it is larger than `request_delay_seconds`, up to 60 s; a larger value is capped and logged.

### Page fetch
- `GET <page url>` with `Accept: text/html,application/xhtml+xml`. Redirects are followed one hop at a time: each hop is checked against robots.txt and the destination check below. A redirect to another host is not followed when `same_host_only=true`; the page is recorded as `redirected_off_host`.
- Destination check: only http(s) URLs whose host resolves only to public addresses are requested. Loopback, private, link-local (including the cloud metadata address 169.254.169.254) and other non-public addresses are refused and the page is recorded as `blocked_url`.
- Retries: 429, 500, 502, 503, 504 and network errors, up to `max_retries`, with exponential backoff (1 s base, capped at 30 s) and `Retry-After` honored (seconds or HTTP-date, capped at 60 s).
- Responses larger than `max_page_bytes` (default 5 MiB) are recorded as `too_large` and their bodies are not kept.
- Every fetch failure after retries, and every non-2xx status, is recorded as a page row with `skipped_reason` set (`http_<status>` or `fetch_error`), so the row exists and the next run fetches it again. Pages that robots.txt disallows are not in the table.
- When at least 20 pages are fetched in a run and more than 25% fail transiently (`fetch_error`, 429 or 5xx), the run fails instead of writing those failures over the table.

### Pagination and snapshot reads
- The sitemap format has no server-side pagination. Each run walks all sitemaps, builds the run's listing sorted by URL, and pages through it with a keyset offset `{"url": <last URL>}`. The offset only moves through the run.
- Per-batch size: `max_records_per_batch`. Pages are fetched batch by batch, each page once per run.

### Rate limits
- sitemaps.org defines no rate limit. The connector sends one request at a time per origin, waits `request_delay_seconds` (default 0.5 s) between requests, and honors `Crawl-delay`. Sites can still throttle; 429 responses are retried as above.

## **Field Type Mapping**
- `loc`, `url`, `title`, text fields: string.
- `lastmod`, `publication_date`, `fetched_at`, `last_modified` header: W3C datetime, converted to UTC timestamp. A date-only value becomes midnight UTC. Unparseable values become null.
- `priority`: double. `changefreq`: string enum as written.
- `http_status`, `content_length`, `duration`: long.
- `headings`, `links`: array of string. `images`, `videos`, `alternates`: array of struct. `news`: struct.
- Special behaviour: `sitemap_lastmod` is null when the sitemap entry has no `lastmod`. `fetched_at` is the time of this run's fetch.

## Sources and References
- sitemaps.org protocol (https://www.sitemaps.org/protocol.html). High confidence. The fetch failed (connection reset) during research. The protocol facts above (namespace `http://www.sitemaps.org/schemas/sitemap/0.9`, element list, 50,000 URL and 50 MB limits, `priority` range, `changefreq` enum, index format, gzip support, robots `Sitemap:` directive) are from the protocol as published. These should be re-verified against the live page before release.
- Google, Image sitemaps (https://developers.google.com/search/docs/crawling-indexing/sitemaps/image-sitemaps). High confidence. Fetched. Confirms the image namespace, `image:loc`, and up to 1,000 images per URL. Google documents `caption`, `title`, `geo_location` and `license` as deprecated/removed, so the connector reads only `loc`, `caption` and `title`, and the connector keeps `caption` and `title` as optional fields.
- Google, robots.txt specification (https://developers.google.com/search/docs/crawling-indexing/robots/robots_txt). High confidence. Fetched. Source of the rule-matching, `Sitemap:` placement and HTTP-status behaviour above.
- Video and news extension namespaces and tags: from the Google video and news sitemap documentation. Not fetched during research (fetch failed); tag names above are from knowledge and should be verified against the published schemas. Medium confidence.
- Python `urllib.robotparser` (standard library): used for robots matching; `Crawl-delay` and `site_maps()` exist from Python 3.8.
- Conflict note: sitemaps.org says `priority` defaults to 0.5; the connector stores null when `priority` is absent rather than inventing 0.5.
