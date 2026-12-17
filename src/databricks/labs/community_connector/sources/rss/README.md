# Lakeflow RSS Community Connector

This connector ingests entries and feed metadata from any RSS 2.0, RSS 1.0 (RDF) or Atom 1.0 feed into Databricks. One connector serves every feed: you point each table at a feed with the `feed_url` table option.

## Prerequisites

- A feed URL that returns RSS or Atom XML over HTTP or HTTPS.
- If the feed requires authentication, the username and password, or the bearer token, that the feed host expects.
- Network access from the workspace to the feed host.

## Setup

### Required Connection Parameters

None for a public feed. A feed that needs credentials, or that receives `extra_headers`, needs `base_url` on the same connection as those secrets. The table lists every connection option:

| Parameter | Default | Description |
|---|---|---|
| `base_url` | | Https URL of the host that receives the credentials and `extra_headers`, for example `https://feeds.example.com`. Required with `auth_type` `basic` or `bearer`, and with `extra_headers`. Table `feed_url` values must have the same origin (scheme, host and port). |
| `auth_type` | `none` | `none`, `basic` (needs `username` and `password`) or `bearer` (needs `token`). |
| `username` | | Basic-auth username. Used only with `auth_type = basic`. |
| `password` | | Basic-auth password. Secret. Used only with `auth_type = basic`. |
| `token` | | Bearer token. Secret. Used only with `auth_type = bearer`. |
| `user_agent` | `lakeflow-rss-connector/0.1` | `User-Agent` header sent with every request. |
| `timeout_seconds` | `30` | Timeout for each HTTP request. |
| `max_retries` | `3` | Retries for transient failures (see Retries below). |
| `extra_headers` | | JSON object of extra request headers, for example `{"X-Api-Version": "2"}`. Secret, because it often holds credentials. |

### Create a Unity Catalog Connection

Create a connection with the parameters above. Leave them empty for a public feed. For a protected feed, choose `basic` or `bearer` and supply the matching values.

## Supported Objects

| Table | Ingestion type | Primary key | Cursor | Description |
|---|---|---|---|---|
| `items` | `cdc` | `feed_key`, `item_id` | `fetched_at` | One row per entry. |
| `feeds` | `snapshot` | `feed_key` | none | One row describing the feed. |

### `items` columns

`feed_key`, `feed_url`, `item_id`, `raw_guid`, `title`, `link`, `links`, `summary`, `content`, `authors`, `categories`, `published_at`, `updated_at`, `comments_url`, `enclosures`, `source`, `fetched_at`.

- `item_id` is the feed's own identifier for the entry (RSS `guid`, RSS 1.0 `rdf:about`, or Atom `id`), trimmed of surrounding whitespace. A blank identifier counts as missing. An entry with none gets a `sha256:`-prefixed hash of its link and published date, or of its title and published date when it has no link. See [Entry identity](#entry-identity).
- `raw_guid` is the identifier from the feed, trimmed of surrounding whitespace. It is NULL for entries that had none, or whose identifier was blank.
- `fetched_at` is the cursor, and the connector sets it, not the feed. It is the connector's clock when a version of the entry was first emitted, moved forward where needed so that it is later than every earlier batch of the same feed. Within one run, a later version of an entry has a later `fetched_at` than the version it replaces, whatever the feed says about the entry's dates. A replayed batch is the exception, see Limitations. It is never NULL. The feed's own dates are the `published_at` and `updated_at` columns, and they do not affect ordering.
- `content` is a single struct (`type`, `value`), not an array. RSS and Atom each allow at most one content body per entry. When the content is XHTML, `value` holds the serialised markup.
- `enclosures` holds RSS `enclosure` and `media:content` entries, and Atom `rel="enclosure"` links. `length` is in bytes.

### `feeds` columns

`feed_key`, `feed_url`, `title`, `link`, `description`, `language`, `updated_at`, `generator`, `image` (`url`, `title`, `link`), `ttl`, `feed_format` (`rss2`, `rss1` or `atom`), `fetched_at`.

## Table Configurations

### Source & Destination

Each table reads one feed. The same source table can be added many times to a pipeline, each with a different `feed_url` and destination.

### Common `table_configuration` options

| Option | Required | Default | Tables | Description |
|---|---|---|---|---|
| `feed_url` | yes | | both | `http` or `https` URL of the feed. Query values and userinfo are not written to logs, errors, the stored offset or rows, and relative links resolve without the query: the `feed_url` column keeps the parameter names with `***` for each value (see Feed URL in rows). |
| `max_records_per_batch` | no | `1000` | `items` | Maximum entries returned per read call. Must be at least 1. Larger feeds are emitted over several calls in the same run. |
| `max_feed_bytes` | no | `20971520` (20 MiB) | both | Largest feed document accepted, measured after decompression. A larger document fails the read. Raise it for unusually large feeds. |

A bad value (not a number, or below the minimum) fails the pipeline with an error that names the option.

## Behaviour

### What the first run reads

The first run reads every entry the feed currently publishes. Feeds usually carry only the latest entries, so history older than the feed's own window is not available. The connector does not look further back.

### How later runs find new entries

Each run requests the feed with the last `ETag` and `Last-Modified` values. If the feed has not changed, the server replies `304 Not Modified`, and the run completes with no rows. Otherwise the connector reads the whole feed, which is a small rolling window, and emits every entry whose content differs from the last version it emitted for that entry. A change to any field counts: the title, summary, content, links, authors, categories, enclosures, or either date. An entry whose content is unchanged is not emitted again, so a run that changes nothing returns the same offset. A change to the feed itself, such as a rebuilt `lastBuildDate`, emits nothing.

The offset keeps a short digest of the last emitted version of each entry, about 40 bytes per entry in the feed. Entries that have left the feed are dropped from it when the next batch is emitted.

Dates do not decide what is emitted. A back-dated entry, an entry whose date is in the future, and an entry that gains a date later are all handled by their content, not their position in time.

### Cursor and history

Every batch takes its `fetched_at` from the connector's clock, so the cursor only moves forward for a feed. With SCD type 1 the destination keeps the latest version of each entry. With SCD type 2 each emitted version is one history row. A version is emitted only when its content changes, so history records real changes, not one row per run.

### Entries without dates

An entry with no usable `updated` or `published` date is handled like any other: it is emitted when its content changes, and its `published_at` and `updated_at` are NULL. Its cursor is its fetch sequence, like every other row.

### Entry identity

- An entry with a `guid`, an RSS 1.0 `rdf:about`, or an Atom `id` is identified by that value, trimmed of surrounding whitespace.
- An entry without one is identified by its link and its published date. When the date does not parse, the raw date text is used. An entry with no link is identified by its title and published date instead. Because an edited title does not change an entry that has a link, a title fix updates the row rather than adding one.
- Entries that share a derived identity within one document are told apart by a short digest of their own content, so an entry's id does not depend on where it sits in the feed. Entries identical in every field are numbered in document order (`#2`, `#3`, and so on), so none of them is dropped.
- A derived id with no collision has no suffix. Once another entry with the same link and date (or title and date) appears, the colliding entries get a content suffix, so their ids change. Editing a colliding entry changes its id too. In both cases the old row stays, because the connector does not delete. An entry with a guid, `rdf:about` or Atom `id` is never affected.
- If one document repeats an explicit id, the first entry is kept and a warning is logged. The connector does not compare the dates of repeated entries.

## Limitations

- **Feed URL in rows.** Rows carry `feed_key`, a hash of the full feed URL, which is the primary key with `item_id` (`items`) or alone (`feeds`). `feed_url` is the redacted form: no userinfo, no fragment, and every query value replaced with `***`. Two URLs that differ only in a query value get different `feed_key`s, so each has its own rows and offset. Changing the URL, for example rotating a token, starts a new offset and new keys, and the old rows stay.
- **No deletes.** An entry that leaves the feed stays in the destination. To rebuild the table from the feed's current window, run a full refresh of `items`.
- **Re-emission after leaving the window.** An entry that leaves the feed and later returns with the same content is emitted again, because its digest was dropped. Under SCD type 2 this adds one history row.
- **Derived ids can change.** See Entry identity. An entry without a guid can gain a second row when its link and date collide with another entry.
- **Dates are not checked.** A feed's dates are stored as published. A mistyped date appears in `published_at` or `updated_at` as written.
- **Empty page while paging.** A page with no entries, while a feed is read in pages, is not taken as proof that entries left the feed. The digests of entries already emitted are kept, so they are not emitted again. Entries still owed are emitted by the next read, which fetches the whole feed.
- **Replays.** If Spark replays a micro-batch after a restart, the connector reads the live feed again. Its end offset carries a new `fetched_at`, so the replay cannot land on the logged offset, and the connector stops it with a warning. The replay returns what the live feed holds now, not the logged batch. If an entry's content changed since the logged batch, the replay returns the new content, and the next batch corrects it if it has moved on; the table ends with each entry's current content. An entry of the logged batch that has already left the feed is not returned, and the next batch does not emit it, because the offset records it as emitted. It stays missing until its content changes. If the feed later returns an entry to the content the offset recorded, a replayed newer version is not corrected. When a batch was split over several reads, the replay can also read entries of the next batch, and those may be emitted twice. Under SCD type 2 that adds one history row with identical content.
- **Replay and clock.** `fetched_at` is read from the clock of the driver that runs the read. A replay on a driver whose clock is ahead of the others can give an older version a `fetched_at` later than a newer version emitted afterwards. The newer version then loses under sequencing until the entry changes again.
- **Offset size.** The offset holds one digest per entry in the feed, so it grows with the feed. While a feed is read in pages, each page downloads and parses the whole feed again.
- **Only the feed's window.** History older than the feed's own window is not available.

### Retries and errors

- Retried, with exponential backoff (1 s, 2 s, 4 s, up to 60 s): HTTP 429, 500, 502, 503, 504, and connection errors or timeouts. `Retry-After` is honoured up to 120 s. `max_retries` (default 3) is the number of retries after the first attempt. After the last retry the read fails.
- Fails the read at once, with the status code and the URL without its query string: any other 4xx or 5xx response, a document that is not well-formed XML, an unsupported root element, a document that declares XML entities, and a document larger than `max_feed_bytes`.
- Logged and skipped: an unparseable date (stored as NULL), a non-integer `length` (stored as NULL), a repeated `item_id` (the first entry is kept).

### Security

- The feed is parsed with the standard library. A document whose DTD declares an entity (`<!ENTITY` in the document type) is refused. The text `<!ENTITY` inside CDATA or a comment is not affected.
- Credentials are sent only in headers, never in the URL, and only to `base_url`'s origin. Redirects are followed one hop at a time: `Authorization`, the basic-auth header and `extra_headers` are left off any hop that leaves that origin, so a redirect to another host receives no credentials.
- A table `feed_url` on another origin is refused when credentials or `extra_headers` are set. Tables that read public feeds can point anywhere while the connection has no credentials.
- Set `base_url` on the connection itself, in the same connection as the credentials. The platform refuses any pipeline option that tries to override a connection option, so a table cannot send the token or password to another host. An option that is not set on the connection can be supplied by any pipeline spec, so never rely on a table-level default for a security setting.
- Relative links resolve against the final URL after redirects, or against an `xml:base` in scope.

## Data Type Mapping

| Feed value | Spark type |
|---|---|
| Text, URLs | `STRING` |
| Dates (RFC 822, RFC 3339, ISO 8601) | `TIMESTAMP`, in UTC (see below) |
| `ttl`, `length` | `BIGINT` |
| Links, authors, enclosures, source, image, content | `STRUCT`, in `ARRAY` where a feed can repeat the element |
| Categories | `ARRAY<STRING>` |

## How to Run

### Step 1: Clone/Copy the Source Connector Code

Use the connector from the Lakeflow Community Connectors repository, or install its prebuilt wheel.

### Step 2: Configure Your Pipeline

In your pipeline, add one table per feed and set the `feed_url` option, for example:

```json
{
  "source_table": "items",
  "feed_url": "https://news.example.com/rss.xml",
  "max_records_per_batch": "500"
}
```

Add the `feeds` table the same way if you want the feed metadata.

### Step 3: Run and Schedule the Pipeline

Run the pipeline on the schedule you need. Feed hosts often publish on their own schedule, so running more often than the host updates costs little. Each unchanged run sends one conditional request. A publisher that changes its ETag without changing any entry gets a full download on each run until an entry changes, because the new validator is stored only with the next offset change.

#### Best Practices

- Use one table per feed, and give each destination its own table name.
- Keep `max_records_per_batch` at its default unless a feed is very large.
- Use `bearer` or `basic` authentication where the host supports it, and store the secret on the connection rather than in a table option.
- With credentials, one connection serves one host: create a separate connection (with its own `base_url`) for each host that needs credentials.

#### Troubleshooting

- `HTTP 403` or `HTTP 401`: the feed needs credentials. Set `auth_type` and the matching secret on the connection.
- `Feed declares XML entities`: the feed uses a DTD entity declaration, which the connector refuses. Ask the publisher for a feed without them.
- `exceeds max_feed_bytes`: raise `max_feed_bytes` in the table options.
- A row with NULL `published_at` on a dated feed: the feed's date is in a format the connector does not recognise. The row is still ingested. The value is logged at `WARNING`.

Dates with no zone are read as UTC. A zone abbreviation is mapped when it is an RFC 822 zone (`UT`, `UTC`, `GMT`, `Z`, `EST`, `EDT`, `CST`, `CDT`, `MST`, `MDT`, `PST`, `PDT`) or a common one (for example `CET`, `CEST`, `JST`, `AEST`). Other abbreviations, including `IST`, `BST` and `AST`, which name different zones in different countries, make the date NULL and log a warning. A numeric offset such as `+0100` is always exact.

## References

- [RFC 4287: The Atom Syndication Format](https://www.rfc-editor.org/rfc/rfc4287)
- [RSS 2.0 Specification](https://www.rssboard.org/rss-specification)
- [RSS 1.0 Specification](https://web.resource.org/rss/1.0/spec)
- [Dublin Core (`dc:`) elements 1.1](https://www.dublincore.org/specifications/dublin-core/dces/)
- [Media RSS (`media:`)](https://www.rssboard.org/media-rss)
