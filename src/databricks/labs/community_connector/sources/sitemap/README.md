# Lakeflow Sitemap Community Connector

This connector ingests the URLs listed in a website's sitemaps (sitemaps.org protocol) and the content of those pages. Typical uses are building a document corpus for RAG or Vector Search, or keeping a current copy of a site's pages.

## Prerequisites

- A website that publishes a sitemap, either at an explicit URL or referenced from `robots.txt` or at `/sitemap.xml`.
- Network access from Databricks to the site.
- No credentials for public sites. Basic or bearer authentication is available for sites behind access control.

## Setup

### Required Connection Parameters

A public site needs no credentials. A site that needs credentials, or that receives `extra_headers`, needs `base_url` on the same connection as those secrets, because they are sent only to `base_url`'s host. The table lists every connection option:

| Parameter | Description | Default |
|-----------|-------------|---------|
| `base_url` | Https URL of the site that receives the credentials and `extra_headers`, for example `https://www.example.com`. Required with `auth_type` `basic` or `bearer`, and with `extra_headers`. Table URLs for that site must be on this host. | |
| `auth_type` | `none`, `basic` or `bearer` | `none` |
| `username`, `password` | Basic authentication (`auth_type=basic`) | |
| `token` | Bearer token (`auth_type=bearer`) | |
| `user_agent` | User-Agent sent with every request | Identifies the connector |
| `timeout_seconds` | Per-request timeout, greater than 0 | `30` |
| `max_retries` | Retries for 408, 425, 429, 5xx, network errors and body reads that fail mid-stream | `3` |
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

Both tables are snapshots. Every run returns the complete current listing (and, for `pages`, fetches every listed URL). Rows that are absent from a run are deleted from the destination, and a row that is returned replaces the stored values. So a run fails, rather than writing a listing or page content that may be incomplete, whenever a transient or ambiguous condition is hit. The conditions are listed under "What each run does" below.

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
| `max_urls` | Keep this many URLs: the lowest in URL order, taken from the whole listing. `0` means no limit. Adding a URL that sorts before the cut moves the cut. Use `include_patterns` for a stable bound. | `0` |
| `max_page_bytes` | Pages larger than this are recorded with `skipped_reason = too_large` and their body is not read further. | `5242880` (5 MiB) |
| `same_host_only` | Drop sitemap entries and index children on other hosts. A listed sitemap on another host is skipped with a warning, and any same-host URLs it holds leave the table. A page redirected off the host fails the run (see above). | `true` |
| `max_records_per_batch` | Rows per batch. For `pages`, also the number of URLs fetched per batch. | `1000` for `urls`, `100` for `pages` |
| `max_failed_page_ratio` | Share of a run's pages (from 0 to 1) that may fail transiently or be refused before the run fails. The default fails the run on the first such page. See "What each run does". | `0` |
| `max_unfetched_page_ratio` | Share of a run's pages (from 0 to 1) that may answer with a permanent HTTP error (404, 410 or another non-2xx status) before the run fails. A run in which most pages are 404 usually means a broken deploy. | `0.5` |
| `skip_missing_child_sitemaps` | Treat a sitemap that an index or robots.txt lists and that returns 404 or 410 as removed, instead of failing the run. Its URLs leave the table. | `false` |
| `allow_empty_snapshot` | Write the table even when the run lists no URL, a listed sitemap has no URLs, or robots.txt disallows every page. By default such a run fails. It does not cover a run where no sitemap can be read. | `false` |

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
- A page whose fetch fails for a reason that may pass on a later run fails the run. These pages count toward `max_failed_page_ratio` (default `0`, so any such page fails the run):
  - `fetch_error`: a network failure, a timeout or an unreadable body after retries.
  - `http_5NN` (for example `http_503`), `http_408`, `http_425`, `http_429`: the server failed or throttled the request after retries.
  - `http_401`, `http_403`, `http_407`: the request was refused. An expired token or a WAF block would otherwise replace every page with an empty row.
  - `redirected_off_host`: a redirect left the site's host (with `same_host_only=true`).
  - `redirected_robots_disallowed`: a redirect led to a URL that robots.txt disallows, often a login page. The listed URL itself was allowed.
  - `blocked_url`: the URL is not http(s), or its host resolves to a non-public address.
- A failed page that is allowed by `max_failed_page_ratio` is written as a row with `skipped_reason` set and its content null. The snapshot cannot keep the previous content of a page it did not fetch, so that row replaces it until a later run fetches the page again. The ratio is judged over all the pages the run fetches, not batch by batch.
- A page that is kept as a row because its outcome is permanent has `skipped_reason` set:
  - `http_404`, `http_410`, or another non-2xx status such as `http_400`. When more than `max_unfetched_page_ratio` of the run's pages are like this, the run fails instead. A site-wide 404 storm is more likely a misdeploy than removed pages.
  - `too_large`, `non_html`: the page was fetched but its body is not kept.
- Pages that robots.txt disallows are left out of the table. A run fails when robots.txt disallows every listed page, unless `allow_empty_snapshot` is set.
- A run fails when the listing is empty: an empty sitemap, or include and exclude patterns that match nothing. `allow_empty_snapshot` writes the empty table instead.
- A sitemap that an index or robots.txt lists and that returns 404 or 410 fails the run, because its URLs would be deleted. `skip_missing_child_sitemaps=true` treats it as removed. A sitemap that is not listed (the `sitemap_url` you gave) fails the run too, because nothing else is left to read.
- robots.txt must return 200, 404 or 410. Any other status (403, 5xx, 429) fails the run, and so does a 200 whose body is markup. With `site_url` set this holds even with `respect_robots_txt=false`, because robots.txt is also where the shard list comes from. With `sitemap_url` set robots.txt is not read for discovery. The connector never falls back to `/sitemap.xml` after an unreadable robots.txt.
- `sitemap_lastmod` records the sitemap's `lastmod`. It is not used to decide what to fetch.
- The connector cannot tell that a listing has shrunk, because it keeps no previous count. The empty-listing and disallow-all checks above are the only size guards.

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

- **`robots.txt for <origin> returned HTTP 403, 429 or 5xx`**: the run fails because the crawl rules and the shard list are unknown. Retry later, or check whether a WAF is blocking the connector's User-Agent.
- **`sitemap ... returned HTTP 404 (or 410), but an index or robots.txt lists it`**: a shard is missing. The run fails rather than delete its URLs. Fix the sitemap, or set `skip_missing_child_sitemaps` if the shard was removed on purpose.
- **`sitemap ... returned HTTP 5xx`, `unreadable sitemap` or `non-public address`**: a sitemap failed to download or parse, or resolves to a non-public address. Retry later. A run never writes a partial listing.
- **`no readable sitemap` (the message names sitemaps on other hosts)**: robots.txt or a sitemap index names sitemaps on another host only. Set `same_host_only=false` to read them, or name the sitemap with `sitemap_url`.
- **`list no URL that this table reads` or `robots.txt disallows every one of the listed URLs`**: the run would write an empty table and delete every row. Check the sitemap, the patterns and robots.txt. Set `allow_empty_snapshot` to write an empty table on purpose.
- **`is listed by an index or robots.txt but has no URLs`**: a shard that answers with no URLs would delete its rows. Check whether the shard was emptied on purpose; set `allow_empty_snapshot=true` if so.
- **`no readable sitemap`**: `allow_empty_snapshot` does not apply. The root sitemap, or every sitemap it lists, could not be read; the message gives the cause.
- **`N of M pages answered with a permanent HTTP error`**: most pages returned 404, 410 or another non-2xx status. Check the deploy and the URLs in the sitemap. Raise `max_unfetched_page_ratio` only if the site really removed that many pages.
- **`robots.txt names a sitemap that is not an http(s) URL`**: a `Sitemap:` line in robots.txt is not an http(s) address after resolving relative paths. Fix robots.txt; the connector does not skip a listed sitemap.
- **`N of M pages failed transiently or were refused`**: too many pages failed in this run. Retry later. If the site throttles or blocks the connector on purpose, slow it down with `request_delay_seconds` or narrow the table. Raise `max_failed_page_ratio` only if you accept that the failed pages will be empty until the next run fetches them.
- **Missing pages**: check `respect_robots_txt`, `same_host_only` and the include/exclude patterns. Robots-disallowed pages are not in the table. Rows with `skipped_reason` set (for example `http_404`) are the pages the site reports as gone.

## Known Limitations

- The connector keeps no state between runs, so every run fetches every page and cannot tell a page that shrank out of the listing from one it failed to fetch. Use `include_patterns` and `max_urls` to bound the work.
- No state also means no shrink guard: a listing that loses a large share of its URLs, without being empty or disallowed, is written as it is. Check the table's row count after the run.
- `max_urls` keeps the lowest URLs in URL order. Adding a URL that sorts before the cut moves it, and the moved URL's row is deleted. `include_patterns` is the stable bound.
- A URL listed by two sitemaps is one row. The row comes from the sitemap whose URL sorts first, so the choice does not depend on sitemap order.
- `urls` and `pages` list the sitemaps separately within one run. If the site changes between the two reads, the tables can disagree for that run.
- `fetched_at` changes on every row on every run. With SCD type 2 that adds a history version for every page each run, so use SCD type 1 (the default) for `pages`.
- `content_sha256` hashes the response body bytes. Markup that changes on every request (such as a CSRF token) changes the hash on every run.
- Credentials and `extra_headers` are sent only to `base_url`'s host, and `base_url` must be https. A table on a different host is rejected.
- Set `base_url` on the connection itself, in the same connection as the credentials. The platform refuses any pipeline option that tries to override a connection option, so a table cannot send the password or token to another host. An option that is not set on the connection can be supplied by any pipeline spec, so never rely on a table-level default for a security setting.
- Hosts that resolve to non-public addresses are not fetched. A site served only from a private network cannot be crawled, and any page that links to one fails the run until it is excluded with `exclude_patterns`.
- robots.txt matching follows RFC 9309: the longest matching rule wins, `Allow` wins a tie, and `*` and `$` are supported. The group for the connector is picked by an exact match of its product token. Percent-encoding of paths is not normalised before matching.
- A robots.txt that returns 200 is parsed whatever its content type, unless its body is markup: then the run fails. A challenge or login page with a 404 status is indistinguishable from a site with no robots.txt, so the connector reads `/sitemap.xml` for that run.
- A failed run is handed to the pipeline's retry policy, if one applies. Each retry re-crawls the site from the start, and a 429 burst can repeat on each attempt.
- A login redirect that stays on the same host, and whose target returns 200 HTML, is read as page content. Only a 401/403, or a redirect that leaves the path robots.txt allows, is treated as a refusal.
- `DOCTYPE` and `ENTITY` declarations are rejected in sitemaps (in UTF-8, UTF-16 or UTF-32), as a defence against XML entity attacks. Valid sitemaps do not use them.
- HTML text extraction is simple: it skips `script`, `style`, `noscript`, `template`, `svg` and `head`, but keeps navigation and footer text.
- The sitemap listing is held in memory for the run, and every sitemap is read before `max_urls` applies. Very large sites (millions of URLs) need narrow patterns.
- Pages are fetched one at a time with the request delay between them, and a request has no overall deadline, only a per-read timeout. A site can therefore make a run slow, not wrong.
- Conditional requests are not used, because a validator cache cannot survive between runs.

## References

- [sitemaps.org protocol](https://www.sitemaps.org/protocol.html)
- [Google: robots.txt specification](https://developers.google.com/search/docs/crawling-indexing/robots/robots_txt)
- [Google: image sitemaps](https://developers.google.com/search/docs/crawling-indexing/sitemaps/image-sitemaps)
- Connector API research: `sitemap_api_doc.md` in this directory.
