# **iCalendar (RFC 5545) Feed API Documentation**

This document describes the iCalendar format as published over HTTP. An iCalendar feed is a
static text document, not a query API. The connector downloads the whole document for each read.
It has no paging, no filters, no delete feed, and no change feed. The rules below are the ones
the parser implements.

## **Authorization**

- A published calendar URL needs no authorization. Google "secret address" links, Outlook and
  iCloud published links, and CalDAV collection export URLs carry the secret in the path or query.
- Optional HTTP authentication is supported by the connector and is not required by the format:
  - `basic`: `Authorization: Basic base64(username:password)`.
  - `bearer`: `Authorization: Bearer <token>`.
  - Extra headers may be supplied as a JSON object (for header-based API keys).
- Credentials go only to the origin of `base_url`, and `calendar_url` must be on that origin when
  `auth_type` or `extra_headers` is set. A redirect to another host is followed without them.
  The connector follows at most 5 redirects.
- Example request:

```http
GET /ical/team.ics HTTP/1.1
Host: calendar.example.com
User-Agent: lakeflow-ical-connector/0.1
Accept: text/calendar, text/plain;q=0.9, */*;q=0.1
Authorization: Bearer <token>        (only when auth_type=bearer)
```

- Expected response: `200 OK`, `Content-Type: text/calendar` (not always set by publishers), body
  beginning with `BEGIN:VCALENDAR`.

## **Object List**

The format defines components, not tables. The connector maps components to tables:

| Table | Source | Notes |
|---|---|---|
| `events` | every `VEVENT` in the document | masters and RECURRENCE-ID overrides, one row each |
| `occurrences` | recurring `VEVENT` masters expanded over a window, plus overrides | derived, see Read API |
| `calendars` | the `VCALENDAR` itself | one row per document |

The object list is static. `VTODO`, `VJOURNAL`, `VFREEBUSY` and `VTIMEZONE` components are read
but produce no rows. `VALARM` is nested inside `VEVENT` and is returned as an array column.

## **Object Schema**

There is no schema API. The schema is fixed by the connector (`_schemas.py`). Columns come from
RFC 5545 properties and the common extensions listed in Field Type Mapping.

Property-to-column mapping for `events`:

| Column | RFC property | Notes |
|---|---|---|
| `uid` | UID | required; a VEVENT without UID is rejected and counted in `calendars.rejected_events` |
| `recurrence_id` | RECURRENCE-ID | canonical text; `''` for masters |
| `summary`, `description`, `location`, `url` | SUMMARY, DESCRIPTION, LOCATION, URL | TEXT is unescaped |
| `status`, `transp`, `class` | STATUS, TRANSP, CLASS | upper-cased |
| `categories` | CATEGORIES | multi-valued, split on unescaped commas |
| `organizer`, `attendees` | ORGANIZER, ATTENDEE | CN, ROLE, PARTSTAT, RSVP parameters; `mailto:` stripped |
| `start_at`, `end_at`, `start_date`, `end_date`, `is_all_day`, `duration_seconds` | DTSTART, DTEND, DURATION | see DATE vs DATE-TIME |
| `tzid` | DTSTART TZID parameter | null for UTC and floating |
| `rrule`, `rdates`, `exdates` | RRULE, RDATE, EXDATE | `rrule` raw; dates canonical |
| `sequence` | SEQUENCE | integer |
| `created_at`, `last_modified_at`, `dtstamp` | CREATED, LAST-MODIFIED, DTSTAMP | UTC |
| `geo` | GEO | struct of lat and lon |
| `alarms` | VALARM (nested) | action, trigger, description |
| `raw_properties` | any `X-` property | JSON object of name to value |

Property-to-column mapping for `calendars`: `X-WR-CALNAME` or RFC 7986 `NAME` (`name`),
`X-WR-CALDESC` or `DESCRIPTION` (`description`), `X-WR-TIMEZONE` (`timezone`), PRODID (`prodid`),
VERSION (`version`), METHOD (`method`), RFC 7986 REFRESH-INTERVAL (`refresh_interval`, raw duration
string).

Derived `calendars` columns, computed from the document rather than copied from a property:
`calendar_key`, `event_count`, `content_sha256`, `charset`, `charset_fallback`, `rejected_events`,
`damaged_components`, `skipped_lines`, `duplicate_events`, `unresolved_timezones`.

Derived `occurrences` columns: `is_override` (true for a RECURRENCE-ID component, false for an
instance expanded from a master), `is_cancelled` (STATUS CANCELLED) and `expansion_error`. The
README's Column notes and calendars columns sections define each one.

## **Get Object Primary Keys**

Static, and enforced by the connector:

- `events`: (`calendar_key`, `uid`, `recurrence_id`). `recurrence_id` is `''` for a master, because
  primary key columns cannot be null in a merge. An override has a non-empty RECURRENCE-ID, so a
  master and its overrides never collide.
- `occurrences`: (`calendar_key`, `uid`, `recurrence_id`). `recurrence_id` is the original scheduled
  start of each instance, so a moved override keeps the key of the instance it replaces. A DATE
  RECURRENCE-ID on a timed series is keyed as the instance at the series' start time on that date.
- `calendars`: (`calendar_key`).

`calendar_key` is the first 32 hex characters of the SHA-256 of the normalized calendar URL.
It identifies the feed without storing the URL, which is often a secret.

## **Object's ingestion type**

All three tables are `snapshot`. Reasons:

- A feed is always a complete document. An event removed from the calendar is simply absent from the
  next download. A snapshot replacement is the only ingestion type that reproduces that without
  tracking previous keys. `cdc` would leave deleted events behind, and `cdc_with_deletes` would need
  the previous key set stored in the offset.
- RFC 5545 defines no reliable change cursor across publishers. `SEQUENCE` and `LAST-MODIFIED` are
  optional and often stale. `DTSTAMP` changes on every export.
- A conditional GET would return `304` for unchanged content. A snapshot must still return every
  row, so the connector always downloads the full document.

## **Read API for Data Retrieval**

- One request per read: `GET calendar_url`. There is no pagination. The response is parsed
  in memory after a size check against `max_calendar_bytes` (default 20 MiB). Oversize documents
  are rejected, not truncated.
- A non-200 response, or a 200 response that does not contain `BEGIN:VCALENDAR`, raises. An empty
  snapshot is never produced for an error.
- Retries: 429, 500, 502, 503 and 504, plus connection errors and timeouts. Default 3 retries with
  exponential backoff (1, 2, 4 ... seconds, capped at 60). `Retry-After` is honoured, capped at 120 seconds.

### Content lines and unfolding (RFC 5545 section 3.1)

- A content line is `name *(";" param) ":" value`. Lines end in CRLF.
- Lines longer than 75 octets are folded: CRLF followed by one SPACE or HTAB. Unfolding removes the
  CRLF and that single whitespace character. Some publishers write bare LF or CR; the parser
  accepts all three.
- A line with no colon outside a quoted parameter is malformed and is skipped and counted.

### Parameters and quoting

- Parameters are separated by `;`. Values are separated by `,`. A parameter value containing `:`,
  `;` or `,` is double-quoted. A DQUOTE can never appear inside a parameter value.
- Parameter names are case-insensitive. Unknown parameters are ignored.

### TEXT escaping (section 3.3.11)

- `\\` is a backslash, `\;` a semicolon, `\,` a comma, `\n` or `\N` a newline.
- An unknown escape is left as written. CATEGORIES and similar lists are split on unescaped commas
  first, then each item is unescaped.

### DATE, DATE-TIME and time zones (section 3.3.4, 3.3.5)

- DATE: `YYYYMMDD`, with `VALUE=DATE`. DATE-TIME: `YYYYMMDDTHHMMSS`. A trailing `Z` marks UTC.
- Three forms of DATE-TIME:
  - **UTC**: trailing `Z`. No TZID is applied.
  - **TZID-local**: a `TZID` parameter names a zone. The connector resolves IANA ids with `zoneinfo`
    and common Windows names (for example `W. Europe Standard Time`, `Eastern Standard Time`).
    Old `/vendor/Europe/Berlin` prefixes are tried by their trailing segments.
  - **Floating**: no `Z` and no TZID. RFC 5545 says it is local to the reader. The connector uses
    the calendar's `X-WR-TIMEZONE` when valid, else UTC, and documents this.
- An unresolvable TZID falls back the same way as a floating time. The original TZID is kept in
  the `tzid` column.
- Local times in a DST gap use the offset before the gap. Repeated local times use the first
  occurrence (the `zoneinfo` default, `fold=0`). Both match RFC 5545 section 3.3.5.
- VTIMEZONE definitions are not read. Zones are resolved from TZID alone.

### Event timing (section 3.6.1)

- DTSTART is required. DTEND and DURATION are optional. If DTEND is present it is used;
  otherwise DURATION; otherwise the event has zero length (or one day for DATE).
- A DATE DTSTART is all-day: the `*_date` columns are set and the `*_at` columns are null.
  `end_date` is exclusive, as RFC 5545 defines DTEND for DATE values.
- A DTEND whose value type differs from DTSTART is ignored.

### Recurrence (sections 3.3.10, 3.8.5)

- RRULE is expanded by wall-clock time of DTSTART, as RFC 5545 specifies. Each instance is converted
  to UTC after expansion, so a series keeps its local time across DST changes.
- DTSTART always counts as the first instance, even when the rule would not produce it. COUNT
  includes it.
- Supported parts: FREQ (DAILY, WEEKLY, MONTHLY, YEARLY), INTERVAL, COUNT, UNTIL, BYDAY (with
  ordinals in MONTHLY and YEARLY, scoped to the month or year), BYMONTHDAY (including negative
  values), BYMONTH, BYSETPOS and WKST.
- Not supported: HOURLY, MINUTELY, SECONDLY, BYYEARDAY, BYWEEKNO, and BYHOUR, BYMINUTE, BYSECOND on
  date-times. An unsupported rule produces one row, the master's DTSTART instance, with
  `expansion_error` set. This row is not silently dropped.
- RDATE adds instances. Its PERIOD form contributes its start. EXDATE removes instances from the
  rule's set. Both are compared on canonical instants.
- An override (VEVENT with RECURRENCE-ID) replaces the instance with the same original start.
  RFC 5545 section 3.8.4.4. The original instance is not emitted. An override is emitted even if
  it is also listed in EXDATE.
- `STATUS:CANCELLED` on a master or an override sets `is_cancelled`. The instance is still emitted,
  so consumers can see the cancellation.
- Expansion stops at UNTIL, at COUNT, at the end of the window, or after `MAX_EVALUATED_DAYS`
  (400,000) candidate days. The last case reports `expansion_error`.

### RECURRENCE-ID, RANGE and identity (section 3.8.4.4)

- The pair (UID, RECURRENCE-ID) identifies an instance. A feed may contain several VEVENTs with the
  same UID and RECURRENCE-ID value. The connector keeps the one with the highest SEQUENCE, then the
  latest LAST-MODIFIED. The duplicate count is logged.
- `RANGE=THISANDFUTURE` is not supported. Such overrides are emitted as single instances.

### Revision fields (sections 3.8.7.1, 3.8.7.2, 3.8.7.4)

- SEQUENCE is a non-negative integer. A missing value is treated as lower than 0 when comparing
  duplicates.
- LAST-MODIFIED is UTC. DTSTAMP is UTC and set by the producer on each export, so it changes even
  when nothing else does.

### Ignored and extension properties

- `VTODO`, `VJOURNAL`, `VFREEBUSY`, `VTIMEZONE` are ignored.
- Unknown `X-` properties are kept in `raw_properties`.
- RFC 7986 properties used: `NAME`, `DESCRIPTION`, `REFRESH-INTERVAL`. Others (COLOR, IMAGE,
  CONFERENCE, etc.) are not mapped.
- `X-WR-CALNAME`, `X-WR-CALDESC`, `X-WR-TIMEZONE` are the de-facto Google and Apple extensions and
  take precedence over the RFC 7986 names.

### Calendar-level rules

- A document with no `VCALENDAR` raises. A valid `VCALENDAR` with no usable events also raises,
  unless `allow_empty_calendar` is set, because the snapshot would delete every previously ingested
  row. The same applies to a damaged or rejected component (see `allow_partial_calendar`). A
  malformed line for a property that sets a key, time, revision or status (UID, RECURRENCE-ID,
  DTSTART, RRULE and similar) inside a VEVENT counts that VEVENT as damaged, because the line may be the
  RECURRENCE-ID that turns an override into a second master.

### Rate limits and politeness

- No published rate limit for public feeds. Google, Outlook and Apple refresh their published
  feeds on their own schedules, usually every few hours. Schedule pipeline runs no more often than
  that. A `REFRESH-INTERVAL` value, when published, is returned in the `calendars` table.

## **Field Type Mapping**

| iCalendar value | Spark type | Notes |
|---|---|---|
| TEXT | string | unescaped |
| CAL-ADDRESS (`mailto:`) | string | scheme stripped |
| INTEGER (SEQUENCE) | long | |
| FLOAT (GEO) | struct{lat double, lon double} | |
| BOOLEAN (RSVP) | boolean | |
| DATE | date | all-day start and end |
| DATE-TIME (UTC, TZID, floating) | timestamp | converted to UTC |
| DURATION | long | seconds |
| RECUR (RRULE) | string | raw |
| multi-valued (CATEGORIES, RDATE, EXDATE) | array | RDATE/EXDATE as canonical strings |
| recurrence instance (RECURRENCE-ID, RDATE, EXDATE) | string | `YYYY-MM-DD` for dates, `YYYY-MM-DDTHH:MM:SSZ` for date-times |

Special behaviours:

- `recurrence_id` is `''` for a master in `events`, so it can be part of a primary key.
- `is_all_day` decides which timing columns are populated.
- Timestamps are emitted as ISO 8601 with a `+00:00` offset.

## **Sources and References**

| Source | URL | Accessed (UTC) | Confidence | What it confirmed |
|---|---|---|---|---|
| RFC 5545 (iCalendar), rfc-editor | https://www.rfc-editor.org/rfc/rfc5545 | 2026-12-16 | High | Content line folding, parameter quoting, DATE and DATE-TIME forms, floating vs UTC vs TZID, RRULE part list, UNTIL and BYDAY rules, RDATE and EXDATE TZID requirement. Fetched via a summarizing reader; the TEXT escaping and RECURRENCE-ID sections were not in the fetched excerpt. |
| RFC 5545 section 3.3.11 (TEXT escaping) | https://www.rfc-editor.org/rfc/rfc5545#section-3.3.11 | not re-fetched | High | Escape sequences `\\`, `\;`, `\,`, `\n` as implemented. Written from the RFC text the connector was built against; not re-verified in this session. |
| RFC 5545 section 3.8.4.4 (RECURRENCE-ID) and 3.8.5.3 (DTSTART counts as first instance) | same | not re-fetched | High | Override identity and DTSTART instance rule. Not re-verified in this session. |
| RFC 7986 (New Properties for iCalendar) | https://www.rfc-editor.org/rfc/rfc7986 | not fetched | Medium | NAME, DESCRIPTION, REFRESH-INTERVAL names. Not re-verified in this session. |
| Windows time zone names (CLDR / Windows zone mapping) | https://learn.microsoft.com/windows-hardware/manufacture/desktop/default-time-zones | not fetched | Medium | Common Windows-to-IANA zone name pairs in `_parser.WINDOWS_ZONES`. The map is deliberately small. |
| Google Calendar secret address and export behaviour | user-provided description | 2026-12-16 | Medium | `X-WR-*` extensions, secret-URL form. Behaviour as described by the task brief; not tested against a live Google feed in this change. |

Conflicts and gaps:

- RFC 5545 is authoritative for the format. Publisher behaviour that differs (Outlook Windows zone
  names, Google's `X-WR-*` extensions) is accepted and documented in the README.
- `TBD:` The VTIMEZONE block is not read. A publisher that defines a custom zone under a TZID that is
  not a known IANA or Windows name falls back to the calendar's `X-WR-TIMEZONE`.
- `TBD:` The RFC 5545 TEXT escaping and RECURRENCE-ID rules were implemented from the RFC text, not
  from a fetched copy in this session. They are covered by unit tests written for this connector
  (`tests/unit/sources/ical/test_ical_parsing.py`), not by the RFC's own examples.
