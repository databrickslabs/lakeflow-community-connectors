# **RSS / Atom Feed Documentation**

This document describes the feed formats the `rss` connector reads. The connector is generic: it serves any feed, identified by a `feed_url`, rather than one vendor API.

Sources consulted:

- **Atom 1.0 (RFC 4287)**: read directly from `https://www.rfc-editor.org/rfc/rfc4287` during this research. The statements below about Atom are checked against that text.
- **RSS 2.0** (Berkman Center / RSS Advisory Board specification) and **RSS 1.0 (RDF)** (RSS-DEV Working Group, 2000): a fetch of the RSS 2.0 spec page failed in this environment, so these sections come from the specifications as documented elsewhere and were not re-verified. Treat them as "from memory" until checked against the primary text.

## **Authorization**

Feeds are normally public HTTP(S) documents, so no authorization is needed. Some hosts gate feeds behind credentials. The connector supports three modes, configured on the connection:

- `none` (default): no credentials sent.
- `basic`: HTTP Basic authentication with `username` and `password`. Sent as an `Authorization` header to the feed host.
- `bearer`: `Authorization: Bearer <token>`.

Header-based credentials (for example an API key header) can be passed through `extra_headers`, a JSON object of header name to value.

Credentials are never placed in the URL, and they are sent only to `base_url`'s origin (scheme, host and port), which is required whenever `auth_type` or `extra_headers` is set. Redirects are followed one hop at a time. Each hop that leaves that origin is requested without `Authorization`, the basic-auth header or `extra_headers`, so a redirect to another host receives no credentials.

## **Object List**

The connector exposes two tables. Every table is addressed by a `feed_url` table option, so the same table can be configured many times with different URLs.

| Table | Meaning | Granularity |
|---|---|---|
| `items` | Entries (RSS `<item>`, RSS 1.0 `<item rdf:about>`, Atom `<entry>`) | One row per entry |
| `feeds` | The feed channel or feed element itself | One row per feed URL |

The formats are identified by their root element:

| Format | Root element | Namespace |
|---|---|---|
| RSS 2.0 (and 0.9x) | `<rss>` with `<channel>` | none |
| RSS 1.0 (RDF) | `<rdf:RDF>` | `http://www.w3.org/1999/02/22-rdf-syntax-ns#` with `http://purl.org/rss/1.0/` for channel and item |
| Atom 1.0 | `<feed>` | `http://www.w3.org/2005/Atom` |

RSS 0.9x documents are parsed with the RSS 2.0 rules and reported as `rss2`.

## **Object Schema**

### RSS 2.0

Channel: `title` (required), `link` (required), `description` (required), `language`, `pubDate`, `lastBuildDate`, `generator`, `ttl` (minutes), `image` (`url`, `title`, `link`).

Item: `title`, `link`, `description`, `author` (an email address per the spec), `category` (repeatable), `comments`, `enclosure` (`url`, `length` in bytes, `type`), `guid` (`isPermaLink` attribute), `pubDate` (RFC 822), `source` (`url` attribute, text is the title).

### RSS 1.0 (RDF)

Channel (`rdf:about`): `title`, `link`, `description`, `dc:date`, `dc:language`. Items are siblings of the channel at the document root, each with an `rdf:about` attribute that identifies it. The root `<image>` element holds the feed logo.

### Atom 1.0

Feed (RFC 4287 section 4.1.1): exactly one `id`, `title` and `updated` at feed level. Feeds must have at least one `author` unless every entry has one.

Entry (RFC 4287 section 4.1.2): exactly one `id`, `title` and `updated`. An entry must have an `author` unless a `source` child or the parent feed supplies one.

Other elements used:

- `link` (RFC 4287 section 4.2.7): `href` is required. `rel` defaults to `alternate` when absent. Defined values are `alternate`, `related`, `self`, `enclosure` and `via`. `type`, `hreflang`, `title` and `length` are optional. `length` is an advisory size in octets and should be present for `enclosure` links.
- `content` (section 4.1.3): `type` is `text`, `html`, `xhtml` or a MIME media type. The default is `text`. `text` must not contain child elements. `xhtml` is a single XHTML `div`. `src` requires a MIME type in `type`.
- `published` (section 4.2.9): optional, RFC 3339 timestamp, typically the first creation or availability.
- `updated` (section 4.2.15): required, RFC 3339 timestamp of the last significant change.
- `author`: `name` (required), `email`, `uri` (optional).
- `category`: `term` (required) and optional `label`.
- `xml:base` and `xml:lang` may be set on any element and apply to its descendants.

## **Get Object Primary Keys**

Feeds have no key of their own. The connector builds one.

- `items` primary key: `(feed_key, item_id)`, where `feed_key` hashes the full feed URL.
  - `item_id` is the RSS 2.0 `guid` text, the RSS 1.0 `rdf:about` value, or the Atom `id` text, when present.
  - When none is present, `item_id` is `sha256:` followed by the SHA-256 of the UTF-8 text `link`, U+001F, the link, U+001F and the published date, as ISO-8601 when it parses and as the raw text when it does not. An entry with no link uses the label `title` and its title in place of the link. The same entry gives the same id on every read, unless another entry in the same document shares that derived id. Entries that share an id this way get a `#` suffix from a digest of their content, and identical entries are numbered `#2`, `#3` in document order.
  - If one document repeats an explicit `item_id`, the first entry is kept.
- `feeds` primary key: `feed_key`.

## **Object's ingestion type**

- `items`: `cdc` (change data capture). Rows are upserted by `(feed_key, item_id)`. The cursor is `fetched_at`, which the connector sets: the connector's clock for the batch that emits the row, moved forward so that it is later than every earlier batch of the feed. The feed's dates do not affect it.
- `feeds`: `snapshot`. One row per feed, reread whole on every run.

Feeds have no server-side filter, so every `items` read downloads the whole document. Two mechanisms keep that cheap:

- The offset stores the `ETag` and `Last-Modified` of the last fully drained fetch, and the next read sends `If-None-Match` and `If-Modified-Since`. A `304 Not Modified` yields no records and an unchanged offset.
- The offset stores a digest of the last emitted content of each entry in the feed window. Only entries whose content differs from their digest are returned, so unchanged entries are not emitted again, whatever their dates.

## **Read API for Data Retrieval**

Each read is one HTTP `GET` of `feed_url`.

- Accepts: `application/rss+xml`, `application/atom+xml`, `application/rdf+xml`, `application/xml`, `text/xml`, `*/*;q=0.1`.
- Redirects are followed. Relative links resolve against the final URL, or against an `xml:base` in scope.
- Response bodies may be gzip-compressed with or without a `Content-Encoding` header. Charset comes from the XML declaration or, when the declaration has none, from the HTTP `Content-Type` charset parameter.
- Documents are capped at `max_feed_bytes` (default 20 MiB) after decompression.
- Documents whose DTD declares entities (`<!ENTITY` in the document type) are refused, to prevent entity-expansion attacks. The same text inside CDATA or a comment is accepted.
- Retries: HTTP 429, 500, 502, 503, 504 and connection errors or timeouts are retried with exponential backoff (1 s, 2 s, 4 s, ... capped at 60 s). `Retry-After` is honoured, capped at 120 s. The number of retries is `max_retries` (default 3).
- Other 4xx and 5xx responses fail the read at once with the status code and the URL without its query string.

Feeds do not expose pagination. The whole document is the unit of read. Large feeds are batched by `max_records_per_batch` on the client side, not by the server.

Time fields: RFC 822 (`pubDate`, `lastBuildDate`) and RFC 3339 or ISO 8601 (`dc:date`, `published`, `updated`) are parsed and converted to UTC. A date without a zone is read as UTC. RFC 822 zones and common abbreviations (`CET`, `CEST`, `JST`, `AEST`, and so on) are mapped. Ambiguous or unknown abbreviations, such as `IST`, `BST` and `AST`, make the value NULL and log a warning.

## **Field Type Mapping**

| Feed value | Spark type | Notes |
|---|---|---|
| Element or attribute text | `StringType` | Whitespace trimmed for titles and identifiers. Content and markup are kept as the source gives them. |
| Date (RFC 822, RFC 3339, ISO 8601) | `TimestampType` | Converted to UTC. An unparseable date is stored as NULL and logged. |
| `ttl`, `enclosure length`, `media:content fileSize` | `LongType` | Non-integer values become NULL and are logged. |
| `links`, `authors`, `enclosures`, `source`, `image`, `content` | `StructType` or `ArrayType` of `StructType` | Absent structs are NULL, absent lists are empty arrays. |
| `categories` | `ArrayType(StringType)` | RSS `category` text, Atom `category/@term`, RSS 1.0 `dc:subject`. |

## **Sources and References**

- RFC 4287, The Atom Syndication Format (fetched for this research): https://www.rfc-editor.org/rfc/rfc4287
- RSS 2.0 Specification (from memory, not re-verified in this research): https://www.rssboard.org/rss-specification
- RSS 1.0 Specification (from memory, not re-verified in this research): https://web.resource.org/rss/1.0/spec
- Dublin Core Metadata Element Set 1.1 (`dc:`): https://www.dublincore.org/specifications/dublin-core/dces/
- RSS Content Module (`content:encoded`): https://web.resource.org/rss/1.0/modules/content/
- Yahoo Media RSS (`media:content`, `media:thumbnail`): https://www.rssboard.org/media-rss
