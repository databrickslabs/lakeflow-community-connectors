# Lakeflow RSS Community Connector

This connector ingests entries and feed metadata from any RSS 2.0, RSS 1.0 (RDF) or Atom 1.0 feed into Databricks. One connector serves every feed: you point each table at a feed with the `feed_url` table option.

## Prerequisites

- A feed URL that returns RSS or Atom XML over HTTP or HTTPS.
- If the feed requires authentication, the username and password, or the bearer token, that the feed host expects.
- Network access from the workspace to the feed host.

## Setup

### Required Connection Parameters

None. A public feed needs no connection parameters. Each parameter below is optional, except that `base_url` is required when `auth_type` or `extra_headers` is set:

| Parameter | Default | Description |
|---|---|---|
| `base_url` | | Https URL of the host that the credentials and `extra_headers` belong to, for example `https://feeds.example.com`. Required when `auth_type` or `extra_headers` is set. Table `feed_url` values must have the same origin (scheme, host and port). |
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
| `items` | `cdc` | `feed_url`, `item_id` | `effective_at` | One row per entry. |
| `feeds` | `snapshot` | `feed_url` | none | One row describing the feed. |

### `items` columns

`feed_url`, `item_id`, `raw_guid`, `title`, `link`, `links`, `summary`, `content`, `authors`, `categories`, `published_at`, `updated_at`, `effective_at`, `comments_url`, `enclosures`, `source`, `fetched_at`.

- `item_id` is the feed's own identifier for the entry (RSS `guid`, RSS 1.0 `rdf:about`, or Atom `id`). When an entry has none, `item_id` is a `sha256:`-prefixed hash of its link, title and published date. The same entry keeps the same id across runs as long as those three values do not change.
- `raw_guid` is the identifier exactly as the feed gave it. It is NULL for entries that had none.
- `effective_at` is the cursor. It is `updated_at` when the entry has one, else `published_at`, else the time the connector fetched the feed. It is never NULL. It is used to order updates, so a changed entry with a newer date replaces the old row.
- `content` is a single struct (`type`, `value`), not an array. RSS and Atom each allow at most one content body per entry. When the content is XHTML, `value` holds the serialised markup.
- `enclosures` holds RSS `enclosure` and `media:content` entries, and Atom `rel="enclosure"` links. `length` is in bytes.

### `feeds` columns

`feed_url`, `title`, `link`, `description`, `language`, `updated_at`, `generator`, `image` (`url`, `title`, `link`), `ttl`, `feed_format` (`rss2`, `rss1` or `atom`), `fetched_at`.

## Table Configurations

### Source & Destination

Each table reads one feed. The same source table can be added many times to a pipeline, each with a different `feed_url` and destination.

### Common `table_configuration` options

| Option | Required | Default | Tables | Description |
|---|---|---|---|---|
| `feed_url` | yes | | both | `http` or `https` URL of the feed. Tokens placed in the query string are not written to logs or to the stored offset. |
| `max_records_per_batch` | no | `1000` | `items` | Maximum entries returned per read call. Must be at least 1. Larger feeds are emitted over several calls in the same run. |
| `max_feed_bytes` | no | `20971520` (20 MiB) | both | Largest feed document accepted, measured after decompression. A larger document fails the read. Raise it for unusually large feeds. |

A bad value (not a number, or below the minimum) fails the pipeline with an error that names the option.

## Behaviour

### What the first run reads

The first run reads every entry the feed currently publishes. Feeds usually carry only the latest entries, so history older than the feed's own window is not available. The connector does not look further back.

### How later runs find new entries

Each run requests the feed with the last `ETag` and `Last-Modified` values. If the feed has not changed, the server replies `304 Not Modified`, and the run completes with no rows. If the feed has changed, the connector emits entries that are newer than the newest one it has already emitted, or that share that timestamp and have not been emitted yet.

Entries whose date is older than the newest emitted entry are not emitted again. Two cases follow from that:

- An entry published with a back-dated timestamp after newer entries were already emitted is not picked up.
- An edit to an entry that does not change its `updated` or `published` date is not picked up.

Run a full refresh of the `items` table if you need either case.

### Entries without dates

An entry with no `updated` or `published` date cannot be placed on the timeline. The connector emits such an entry again only when its own content changes, and each emitted row replaces the earlier row with the same key. Changes elsewhere in the feed, such as a rebuilt `lastBuildDate`, do not re-emit it.

### Duplicate identifiers

If one feed document has two entries with the same `item_id`, the connector keeps the one with the later date and logs a warning.

### Retries and errors

- Retried, with exponential backoff (1 s, 2 s, 4 s, up to 60 s): HTTP 429, 500, 502, 503, 504, and connection errors or timeouts. `Retry-After` is honoured up to 120 s. `max_retries` (default 3) is the number of retries after the first attempt. After the last retry the read fails.
- Fails the read at once, with the status code and the URL without its query string: any other 4xx or 5xx response, a document that is not well-formed XML, an unsupported root element, a document that declares XML entities, and a document larger than `max_feed_bytes`.
- Logged and skipped: an unparseable date (stored as NULL), a non-integer `length` (stored as NULL), a duplicate `item_id` (the later entry is kept).

### Security

- The feed is parsed with the standard library. Documents declaring `<!ENTITY` are refused.
- Credentials are sent only in headers, never in the URL, and only to `base_url`'s origin. Redirects are followed one hop at a time: `Authorization`, the basic-auth header and `extra_headers` are left off any hop that leaves that origin, so a redirect to another host receives no credentials.
- A table `feed_url` on another origin is refused when credentials or `extra_headers` are set. Tables that read public feeds can point anywhere while the connection has no credentials.
- Relative links resolve against the final URL after redirects, or against an `xml:base` in scope.

## Data Type Mapping

| Feed value | Spark type |
|---|---|
| Text, URLs | `STRING` |
| Dates (RFC 822, RFC 3339, ISO 8601) | `TIMESTAMP`, in UTC |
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

Run the pipeline on the schedule you need. Feed hosts often publish on their own schedule, so running more often than the host updates costs little. Each unchanged run is one conditional request.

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

## References

- [RFC 4287: The Atom Syndication Format](https://www.rfc-editor.org/rfc/rfc4287)
- [RSS 2.0 Specification](https://www.rssboard.org/rss-specification)
- [RSS 1.0 Specification](https://web.resource.org/rss/1.0/spec)
- [Dublin Core (`dc:`) elements 1.1](https://www.dublincore.org/specifications/dublin-core/dces/)
- [Media RSS (`media:`)](https://www.rssboard.org/media-rss)
