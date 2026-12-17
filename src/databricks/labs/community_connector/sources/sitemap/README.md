# Lakeflow Sitemap Community Connector

This connector ingests the URLs listed in a website's sitemaps (sitemaps.org protocol) and the content of those pages. Typical uses are building a document corpus for RAG or Vector Search, or keeping a current copy of a site's pages.

## Prerequisites

- A website that publishes a sitemap, either at an explicit URL or referenced from `robots.txt` or at `/sitemap.xml`.
- Network access from Databricks to the site.
- No credentials for public sites. Basic or bearer authentication is available for sites behind access control.

## Setup

### Required Connection Parameters

`base_url` is required when `auth_type` or `extra_headers` is set, because those secrets are sent only to `base_url`'s host. Every other connection parameter is optional:

| Parameter | Description | Default |
|-----------|-------------|---------|
| `base_url` | Https URL of the site the credentials belong to, for example `https://www.example.com`. Required with `auth_type` or `extra_headers`. Table URLs for that site must be on this host. | |
| `auth_type` | `none`, `basic` or `bearer` | `none` |
| `username`, `password` | Basic authentication (`auth_type=basic`) | |
| `token` | Bearer token (`auth_type=bearer`) | |
| `user_agent` | User-Agent sent with every request | Identifies the connector |
| `timeout_seconds` | Per-request timeout | `30` |
| `max_retries` | Retries for 429, 5xx and network errors | `3` |
| `extra_headers` | JSON object of extra request headers | none |
| `respect_robots_txt` | Skip URLs disallowed by `robots.txt` | `true` |
| `request_delay_seconds` | Pause between requests to a site (a larger `Crawl-delay` in `robots.txt` wins) | `0.5` |

### Create a Unity Catalog Connection

A Unity Catalog connection of type Community Connector is created with the parameters above. Add the table options listed below to the connection's external options allowlist (`external_options_allowlist` in `connector_spec.yaml`).

## Supported Objects

| Table | Ingestion type | Primary key | Cursor | Content |
|-------|----------------|-------------|--------|---------|
| `urls` | `snapshot` | `sitemap_root`, `url` | none | One row per URL in the sitemaps, with image, news, video and alternate-language extensions |
| `pages` | `snapshot` | `sitemap_root`, `url` | none | One row per listed page: title, description, canonical URL, language, headings, visible text, outgoing links, content hash, HTTP details |

Both tables are snapshots. Every run returns the complete current listing (and, for `pages`, fetches every listed URL). Rows that are absent from a run are deleted from the destination, so a removed URL disappears from the table. A run never writes a partial listing: a sitemap that cannot be read fails the run instead.

Sitemap discovery follows the protocol: a `<sitemapindex>` is expanded recursively (depth limit 5, cycles ignored), gzip files are read, and `Sitemap:` lines in `robots.txt` are used when `site_url` is given.

## Table Configurations

### Source & Destination

Each table reads one site. To ingest several sites, add the same table several times with different `sitemap_url` or `site_url` values. Each configuration writes its own rows, keyed by `sitemap_root`.

### Common `table_configuration` options

| Option | Description | Default |
|--------|-------------|---------|
| `sitemap_url` | Sitemap or sitemap index URL. Use this or `site_url`, not both. | |
| `site_url` | Site root. Sitemaps come from `robots.txt`, falling back to `/sitemap.xml`. | |
| `include_patterns` | Regex, or JSON list of regexes. Only URLs matching one are kept. | all |
| `exclude_patterns` | Regex, or JSON list of regexes. URLs matching one are dropped. | none |
| `max_urls` | Stop after this many URLs are listed in a run (the first found in sitemap discovery order). `0` means no limit. | `0` |
| `max_page_bytes` | Pages larger than this are recorded with `skipped_reason = too_large` and their body is not read further. | `5242880` (5 MiB) |
| `same_host_only` | Drop sitemap entries and index children on other hosts, and redirects off the host. | `true` |
| `max_records_per_batch` | Rows per batch. For `pages`, also the number of URLs fetched per batch. | `1000` for `urls`, `100` for `pages` |

Example `table_configuration` for `pages`:

```json
{
  "site_url": "https://www.example.com",
  "include_patterns": "[\"^https://www\\\\.example\\\\.com/blog/\"]",
  "exclude_patterns": "[\"/tag/\", \"\\\\.pdf$\"]",
  "max_page_bytes": "2097152"
}
```

### What each run does

- `urls` lists every sitemap and returns every URL that passes the filters.
- `pages` lists the same URLs, then fetches each one. The table is rebuilt from that run, so a page that changed is simply fetched again. The connector keeps no state between runs, so there is no change detection to get wrong: a new, changed or removed URL is reflected by the next run, whatever its `lastmod`.
- A page that cannot be fetched is kept as a row with `skipped_reason` set and retried on the next run:
  - `http_<status>`: the server returned a non-2xx status after retries (for example `http_404`, `http_503`).
  - `fetch_error`: a network failure after retries.
  - `blocked_url`: the URL is not http(s), or its host resolves to a non-public address.
  - `redirected_off_host`: a redirect left the site's host (with `same_host_only=true`).
  - `too_large`, `non_html`: the page was fetched but its body is not kept.
- Pages that robots.txt disallows are left out of the table.
- If at least 20 pages are fetched in a run and more than 25% fail transiently (`fetch_error`, 429 or 5xx), the run fails instead of writing those failures into the table. Retry later.
- `sitemap_lastmod` records the sitemap's `lastmod`. It is not used to decide what to fetch.

Cost: every run fetches every listed page, with the request delay between requests. For large sites, narrow the table with `include_patterns` and `max_urls`, and schedule the pipeline accordingly.

## Data Type Mapping

| Source | Spark type |
|--------|-----------|
| URL, text and attribute values | `STRING` |
| `lastmod`, `publication_date`, `fetched_at`, `last_modified` | `TIMESTAMP` (UTC; date-only values become midnight UTC; unparseable values become null) |
| `priority` | `DOUBLE` |
| `http_status`, `content_length`, video `duration` | `BIGINT` |
| `headings`, `links` | `ARRAY<STRING>` |
| `images`, `videos`, `alternates` | `ARRAY<STRUCT>` (null when the URL has none) |
| `news` | `STRUCT` (null when the URL has none) |

## How to Run

### Step 1: Clone/Copy the Source Connector Code

Use the connector code from this repository's `sources/sitemap` directory.

### Step 2: Configure Your Pipeline

Create the pipeline with a `urls` table and a `pages` table, both with the same `sitemap_url` or `site_url`. Choose a schedule that suits the site.

### Step 3: Run and Schedule the Pipeline

Schedule the pipeline periodically. Each run reads the whole listing, so its duration grows with the size of the site.

#### Best Practices

- Start with `include_patterns` on the section of the site you need. Fetching a whole large site is slow and load-heavy for the site.
- Keep `request_delay_seconds` at its default or higher. Honor the site's terms of use.
- Use `urls` alone to get a link inventory without fetching pages.

#### Troubleshooting

- **`robots.txt returned HTTP 5xx`**: the run fails because the crawl rules are unknown. Retry later.
- **`sitemap ... returned HTTP 5xx`, `unreadable sitemap`, `non-public address` or `no readable sitemap`**: a sitemap failed to download or parse, or resolves to a non-public address. The run fails rather than write a partial listing, which would delete rows. Retry later. Only a child sitemap that returns 404 or 410 is dropped from the run; if every leaf sitemap is gone, the run fails.
- **Missing pages**: check `respect_robots_txt`, `same_host_only` and the include/exclude patterns. Rows with `skipped_reason` set are retried on each run (see above). Robots-disallowed pages are not in the table.
- **`robots.txt returned HTTP 429`**: throttled robots.txt fails the run; crawling without the rules is not allowed. Retry later.

## Known Limitations

- The connector keeps no state between runs, so every run fetches every page. Use `include_patterns` and `max_urls` to bound the work.
- `max_urls` takes the first URLs in discovery order, so the set can change when the sitemap changes. Rows that drop out are deleted by the snapshot.
- Credentials and `extra_headers` are sent only to `base_url`'s host, and `base_url` must be https. A table on a different host is rejected.
- Hosts that resolve to non-public addresses are not fetched. A site served only from a private network cannot be crawled.
- `DOCTYPE` and `ENTITY` declarations are rejected in sitemaps (in UTF-8, UTF-16 or UTF-32), as a defence against XML entity attacks. Valid sitemaps do not use them.
- HTML text extraction is simple: it skips `script`, `style`, `noscript`, `template`, `svg` and `head`, but keeps navigation and footer text.
- The sitemap listing is held in memory for the run. Very large sites (millions of URLs) need `max_urls` or narrow patterns.
- The snapshot apply cannot tell a page that was removed from one that failed to fetch. A failed page is recorded with `skipped_reason` (above) rather than dropped, so the table reflects the failure until the next run succeeds.

## References

- [sitemaps.org protocol](https://www.sitemaps.org/protocol.html)
- [Google: robots.txt specification](https://developers.google.com/search/docs/crawling-indexing/robots/robots_txt)
- [Google: image sitemaps](https://developers.google.com/search/docs/crawling-indexing/sitemaps/image-sitemaps)
- Connector API research: `sitemap_api_doc.md` in this directory.
