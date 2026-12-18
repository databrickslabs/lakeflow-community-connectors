# Lakeflow iCalendar Community Connector

This documentation provides setup instructions and reference information for the iCalendar (RFC 5545) source connector. It ingests any `.ics` calendar feed published at a URL into Delta: Google, Outlook, iCloud and CalDAV exports, holiday and sports calendars, and booking calendars such as Airbnb.

## Prerequisites

- A calendar published at an `http(s)://` or `webcal://` URL. Public calendars need nothing else.
- For private calendars that need authentication, a username and password (basic) or a bearer token that the host accepts.
- For a Google "secret address" link, Outlook or iCloud published links, or a CalDAV export URL: the full URL. This URL is a credential. Treat it like a password.

## Setup

### Required Connection Parameters

A public calendar needs no connection at all. A calendar that needs credentials, or that receives `extra_headers`, needs `base_url` on the same connection as those secrets. The table lists every connection option.

| Parameter | Type | Required | Secret | Description |
|---|---|---|---|---|
| `base_url` | string | When `auth_type` is `basic` or `bearer`, and with `extra_headers` | No | `https://` URL of the calendar host that receives the credentials and `extra_headers`, for example `https://calendar.example.com`. Each table's `calendar_url` must have the same origin (scheme, host and port). |
| `auth_type` | string | No | No | `none` (default), `basic` or `bearer`. |
| `username` | string | When `auth_type` is `basic` | No | Username for basic authentication. |
| `password` | string | When `auth_type` is `basic` | Yes | Password for basic authentication. |
| `token` | string | When `auth_type` is `bearer` | Yes | Bearer token. |
| `user_agent` | string | No | No | User-Agent header. Default `lakeflow-ical-connector/0.1`. |
| `timeout_seconds` | string | No | No | Per-request timeout. Default `30`. |
| `max_retries` | string | No | No | Retries for 429, 500, 502, 503, 504 and connection errors. Default `3`, at most `10`. |
| `extra_headers` | string | No | Yes | JSON object of extra headers, for example `{"X-Api-Key": "..."}`. |

Set `base_url` on the connection itself, in the same connection as the credentials. The platform refuses any pipeline option that tries to override a connection option, so a table cannot send the token or password to another host. An option that is not set on the connection can be supplied by any pipeline spec, so never rely on a table-level default for a security setting.

Credentials and `extra_headers` are sent only to `base_url`'s origin, and a table whose `calendar_url` is on another origin is refused when they are set. Redirects are followed one hop at a time: a hop that leaves the origin gets no credentials. Calendars read without credentials can be on any host.

`externalOptionsAllowList` is a required connection option, because the table options below must pass through to the connector:

```
calendar_url,max_calendar_bytes,expand_past_days,expand_future_days,max_occurrences_per_event,allow_partial_calendar,allow_empty_calendar
```

### Obtaining the calendar URL

- **Google Calendar**: calendar settings, then "Integrate calendar", then copy the "Secret address in iCal format". Anyone with this URL can read the calendar.
- **Outlook.com**: calendar settings, then "Shared calendars", then "Publish a calendar", then copy the ICS link.
- **iCloud**: share the calendar as public, then copy the `webcal://` link. The connector accepts `webcal://`.
- **Holiday and sports calendars**: use the `.ics` link the publisher provides.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:

1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to the comma-separated list above.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

| Table | Ingestion | Primary key | Contents |
|---|---|---|---|
| `events` | snapshot | `calendar_key`, `uid`, `recurrence_id` | One row per `VEVENT` as published. Recurring masters and their overrides are separate rows. |
| `occurrences` | snapshot | `calendar_key`, `uid`, `recurrence_id` | Recurring events expanded into individual instances inside a time window. Overrides and cancellations are applied. |
| `calendars` | snapshot | `calendar_key` | One row describing the calendar: name, description, time zone, producer, refresh interval, event count, a digest of the body, the text encoding used, and counters for content this read could not use. |

All three tables are snapshots. Each pipeline run downloads the feed and replaces the table with what it contains. Events removed from the calendar disappear from the table on the next run. There is no incremental cursor, because the feed is always a complete document.

`calendar_key` identifies the feed. It is the first 32 hex characters of the SHA-256 of the calendar URL. The URL itself is never written to a table, an offset, or an error message. Two pipelines that read the same URL produce the same key.

Every column is a function of the feed content. No row records when the feed was read, so a row changes only when the event it describes changes. The rows of `occurrences` do depend on the time of the read, because the expansion window moves with it; the values of each row do not.

### Column notes

- `start_at` and `end_at` are UTC timestamps for timed events. `start_date` and `end_date` are dates for all-day events, where `end_date` is exclusive (the day after the last day). `is_all_day` says which pair is populated.
- `recurrence_id` is an empty string for a master event. For an override, it is the key of the instance it replaces, in the same form as `rdates` and `exdates`. The same instant written with another `TZID`, or in UTC, gives the same key.
- `rrule` keeps the feed's value. `rdates` and `exdates` are canonical strings: `YYYY-MM-DD` for an all-day series and `YYYY-MM-DDTHH:MM:SSZ` for a timed one. A `DATE` value on a timed series names the instance that starts at the series' start time on that date (see Recurrence expansion).
- `attendees` and `organizer` are structs of `cn` and `email`; attendees also carry `role`, `partstat` and `rsvp`.
- `raw_properties` holds unknown `X-` properties as a JSON object. Consumers can parse it with `from_json`.
- `expansion_error` (in `occurrences`) is set when the connector could not expand a rule. The row is then the master's own first instance only. It is also set on every row of a series that hit `max_occurrences_per_event`.
- `is_cancelled` is true for instances whose status is `CANCELLED`. These rows are kept so consumers can see cancellations.
- `is_override` (in `occurrences`) is true for rows that come from a `RECURRENCE-ID` component, and false for instances expanded from a master's rule.

### calendars columns

`calendars` has one row per feed. Its columns:

| Column | Source |
|---|---|
| `calendar_key` | Identifies the feed (see above). |
| `name` | `X-WR-CALNAME`, or RFC 7986 `NAME`. |
| `description` | `X-WR-CALDESC`, or `DESCRIPTION`. |
| `timezone` | `X-WR-TIMEZONE`. |
| `prodid` | `PRODID`. |
| `version` | `VERSION`. |
| `method` | `METHOD`. |
| `refresh_interval` | RFC 7986 `REFRESH-INTERVAL`, as published. |
| `event_count` | Number of `VEVENT` components in the feed. |
| `content_sha256` | SHA-256 of the body as downloaded. |
| `charset` | Text encoding used to decode the body. |
| `charset_fallback` | True when the body was decoded by fallback (see Text encoding). |
| `rejected_events` | Events the read could not use. The default read fails when this is non-zero. |
| `damaged_components` | Components with no matching END, or an END with no BEGIN. The default read fails when this is non-zero. |
| `skipped_lines` | Malformed property lines that were skipped. |
| `duplicate_events` | Copies of an event that were not kept (see Best Practices). |
| `unresolved_timezones` | `TZID` values that did not resolve (see Time zones). |

Each counter is zero for a clean feed. `rejected_events` and `damaged_components` are non-zero only in reads that set `allow_partial_calendar`. The other counters can be non-zero in a default read, which succeeds and logs a WARNING.

### Time zones

Times are converted to UTC. A `TZID` that is an IANA zone (`America/New_York`) or a common Windows zone name (`Eastern Standard Time`, `W. Europe Standard Time`) is resolved. The `tzid` column keeps the original value. Custom `VTIMEZONE` definitions are not read.

A floating value (no `Z`, no `TZID`) is read in the series' zone: the zone of DTSTART's `TZID`, or, when DTSTART is floating too, the calendar's `X-WR-TIMEZONE` (else UTC). This applies to DTSTART, RDATE, EXDATE, RECURRENCE-ID and a floating UNTIL. An UNTIL value ending in `Z` is compared in UTC. A `TZID` that does not resolve falls back to the same zone; it is listed in `calendars.unresolved_timezones` and logged, and the read still succeeds. Check that column for feeds that use custom zone names.

### Text encoding

The body is decoded with the charset in the response's `Content-Type` when one is given, then by a byte-order mark, then as UTF-8. A body that is not valid in its declared charset fails the read. A body that is none of those and is not valid UTF-8 is decoded as cp1252 (or latin-1), and `calendars.charset_fallback` is true: accented characters in such a feed may be wrong.

## Table Configurations

These options are set inside `table_configuration` for each table.

| Option | Applies to | Required | Default | Description |
|---|---|---|---|---|
| `calendar_url` | all | Yes | none | The calendar's `http(s)://` or `webcal://` URL. A secret URL is accepted. |
| `max_calendar_bytes` | all | No | `20971520` (20 MiB) | Largest document accepted. A larger document fails the run. It is never truncated. |
| `expand_past_days` | `occurrences` | No | `30` | Days before the run's time to include in the expansion window, from 0 to 36500. |
| `expand_future_days` | `occurrences` | No | `365` | Days after the run's time to include in the expansion window, from 0 to 36500. |
| `max_occurrences_per_event` | `occurrences` | No | `1000` | Most instances emitted for one series in one run. Excess instances are not emitted and every row of that series reports `expansion_error`. |
| `allow_partial_calendar` | all | No | `false` | `true` ingests a feed that has damaged or rejected components, including a VEVENT with a malformed key or time line. The skipped events are missing from the table until the feed is fixed. |
| `allow_empty_calendar` | all | No | `false` | `true` accepts a feed with no usable events. The snapshot then deletes every row of the table. |

A bad value fails the run with a message naming the option. Values are never clamped or ignored. `expand_*` and `max_occurrences_per_event` are validated for every table, even though only `occurrences` uses them.

### Recurrence expansion

`occurrences` expands RRULE rules with `FREQ` set to `DAILY`, `WEEKLY`, `MONTHLY` or `YEARLY`, plus `INTERVAL`, `COUNT`, `UNTIL`, `BYDAY` (ordinals such as `2MO` or `-1FR` in monthly and yearly rules), `BYMONTHDAY`, `BYMONTH`, `BYSETPOS` and `WKST`. Expansion follows the wall-clock time of the event's start, so a series keeps its local time across daylight-saving changes. RDATE adds instances and EXDATE removes them. A RECURRENCE-ID override replaces the instance it refers to.

Rules outside that subset (for example `HOURLY`, `BYYEARDAY`, `BYWEEKNO`) are reported in `expansion_error`, and the events table still has the master. Such a series has one row in `occurrences` (its master instance, with `expansion_error` set), even when that instance is outside the window, so the series is never absent without a trace. The run logs how many series could not be expanded or were truncated. Single events that do not recur appear in `events` only.

An EXDATE, RDATE or RECURRENCE-ID with a `DATE` value on a timed series refers to the instance that starts on that date at the series' start time, in the series' zone. An EXDATE removes that instance, and a RECURRENCE-ID replaces it. A `DATE` value on an all-day series is the date itself.

## Data Type Mapping

| iCalendar | Databricks type | Notes |
|---|---|---|
| TEXT | `STRING` | Escapes removed (`\,` `\;` `\n` `\\`). |
| DATE-TIME (UTC, TZID or floating) | `TIMESTAMP` | Converted to UTC. |
| DATE | `DATE` | All-day events only. |
| INTEGER (SEQUENCE) | `BIGINT` | |
| DURATION | `BIGINT` (`duration_seconds`) | Converted to seconds. |
| FLOAT pair (GEO) | `STRUCT<lat: DOUBLE, lon: DOUBLE>` | |
| BOOLEAN (RSVP, is_*) | `BOOLEAN` | |
| CATEGORIES, RDATE, EXDATE | `ARRAY<STRING>` | |
| ORGANIZER, ATTENDEE | `STRUCT` / `ARRAY<STRUCT>` | `cn`, `email`, and for attendees `role`, `partstat`, `rsvp`. |
| VALARM | `ARRAY<STRUCT<action, trigger, description>>` | `trigger` is the raw duration or date-time. |
| Unknown `X-` properties | `STRING` (`raw_properties`) | JSON object. |

## How to Run

### Step 1: Clone/Copy the Source Connector Code

Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline

Each pipeline reads one calendar. Add each table once, with the calendar's `calendar_url`:

```json
{
  "table": {
    "source_table": "events",
    "destination_table": "team_events",
    "table_configuration": {
      "calendar_url": "https://calendar.google.com/calendar/ical/.../basic.ics"
    }
  }
}
```

Do not add a second entry for the same source table. The framework looks up a table's options by source table name, so a second `events` entry is read with the first entry's `calendar_url`, and its rows land in the first entry's destination.

Do not point two pipelines at one destination table either. Each snapshot deletes every row it does not return, including the rows the other calendar wrote. To ingest several calendars, create one pipeline per calendar, each with its own destination tables. This is the only supported setup until the framework accepts several instances of one source table in a pipeline.

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start small**: point one table at one calendar and check the output before adding more.
- **Schedule by how often the publisher refreshes**: publishers update public feeds every few hours. Running more often mostly re-downloads the same document.
- **The occurrences window moves with each run**: an instance that ages out of the window is no longer returned, so the snapshot apply deletes it from the target. Use `events` for a history that must keep past meetings.
- **Keep the expansion window modest**: `occurrences` cost grows with the window and the number of recurring series. Lower `expand_future_days` if a run is slow.
- **Protect secret URLs**: anyone with a secret calendar URL can read the calendar. `calendar_url` is a table option, so it appears in the pipeline spec rather than in the connection's secret parameters. Keep pipeline specs that contain secret URLs out of shared notebooks and logs. The connector never writes the URL to tables, offsets, or error messages.

#### Retries and failures

- Retried: HTTP 429, 500, 502, 503 and 504, connection errors and timeouts. Up to `max_retries` retries (default 3, at most 10) with exponential backoff, capped at 60 seconds. `Retry-After` is honoured, capped at 120 seconds.
- Not retried: other 4xx responses. A 403 or 404 fails the run.
- Failures raise; they never produce an empty table. A response that is not an iCalendar document (for example a sign-in page returned with HTTP 200, or any body that does not start with `BEGIN:VCALENDAR`) fails the run for the same reason.
- An oversize document fails the run. Raise `max_calendar_bytes` to read it.
- Malformed property lines are skipped and counted in `calendars.skipped_lines`, and logged at WARNING. A malformed line for a property that sets an event's key, time, revision or status (`UID`, `RECURRENCE-ID`, `DTSTART`, `DTEND`, `DURATION`, `RRULE`, `RDATE`, `EXDATE`, `SEQUENCE`, `LAST-MODIFIED`, `DTSTAMP`, `STATUS`) also counts that VEVENT as damaged, so the read fails unless `allow_partial_calendar` is set: the line may be a RECURRENCE-ID that would otherwise turn an override into a second master. A malformed line for any other property is ignored and the event is kept. An `END` line with no matching `BEGIN` also counts in `calendars.damaged_components`, so one such line appears in both counters.
- The run fails when the feed has a damaged component (a VEVENT, VALARM or VTIMEZONE whose END never arrives, an `END` line with no matching `BEGIN` such as a garbled `BEGIN:VEVENT`, or an event outside any `VCALENDAR`) or an event it cannot read (no `UID`, a `DTSTART`, `RECURRENCE-ID` or `DURATION` in a form it does not parse, or a time too close to year 1 or 9999 to convert to UTC). An override whose master is rejected this way is rejected too, and counted in the same `rejected_events`. Those events would be missing from the snapshot, and the next run would delete them. Set `allow_partial_calendar` to `true` to ingest the rest of the feed. The counts are in `calendars.rejected_events` and `calendars.damaged_components`.
- The run fails when the feed has no events to ingest: an empty `VCALENDAR`, or a feed in which every event was rejected. Set `allow_empty_calendar` to `true` only for a feed that can really be empty. The snapshot then removes every row from the previous run.
- Duplicate events within one feed resolve to one row per key. For the same UID, or the same UID and RECURRENCE-ID, the highest `SEQUENCE` wins, then the later `LAST-MODIFIED` (or `DTSTAMP` when `LAST-MODIFIED` is absent), then the copy that appears later in the feed. `calendars.duplicate_events` counts the copies that were not kept.

#### Troubleshooting

**Common Issues:**

- `did not return an iCalendar document`: the URL is a web page or a sign-in page, not the `.ics` link. Check the link in a browser; for a private calendar, check `auth_type`.
- `returned HTTP 403` or `404`: the link was regenerated, or the calendar was unpublished. Google secret links change if they are reset.
- `exceeds max_calendar_bytes`: the calendar is large. Raise `max_calendar_bytes`.
- `damaged component(s)` or `event(s) that could not be read`: the feed is malformed or uses a form this connector does not read. Fix the feed, or set `allow_partial_calendar` to `true` if the missing events are acceptable.
- `has no events to ingest`: the feed has no events. Set `allow_empty_calendar` to `true` only if an empty calendar is expected.
- `declared charset`: the body is not valid in the charset its server declared. The publisher's encoding is wrong; the connector does not guess it.
- `unresolved_timezones` is not empty: some times were read in the calendar's zone instead of the named one. Check those values before relying on the times.
- Rows with `expansion_error`: the series uses a rule outside the supported subset, a malformed `UNTIL`, or a rule that matched nothing within 400,000 candidate days (`RRULE expansion limit reached before the window ended`; not configurable). Or the series hit `max_occurrences_per_event`. The `events` table still has the master.
- Times look shifted: check `tzid` and the calendar's `X-WR-TIMEZONE`. Floating times and unknown zones use that zone, or UTC.

## References

- RFC 5545, Internet Calendaring and Scheduling Core Object Specification: https://www.rfc-editor.org/rfc/rfc5545
- RFC 7986, New Properties for iCalendar: https://www.rfc-editor.org/rfc/rfc7986
- Connector API research notes: `ical_api_doc.md` in this directory.
