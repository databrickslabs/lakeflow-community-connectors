# Lakeflow iCalendar Community Connector

This documentation provides setup instructions and reference information for the iCalendar (RFC 5545) source connector. It ingests any `.ics` calendar feed published at a URL into Delta: Google, Outlook, iCloud and CalDAV exports, holiday and sports calendars, and booking calendars such as Airbnb.

## Prerequisites

- A calendar published at an `http(s)://` or `webcal://` URL. Public calendars need nothing else.
- For private calendars that need authentication, a username and password (basic) or a bearer token that the host accepts.
- For a Google "secret address" link, Outlook or iCloud published links, or a CalDAV export URL: the full URL. This URL is a credential. Treat it like a password.

## Setup

### Required Connection Parameters

All connection parameters are optional. A public calendar needs no connection at all. `base_url` is required when `auth_type` or `extra_headers` is set.

| Parameter | Type | Required | Secret | Description |
|---|---|---|---|---|
| `base_url` | string | When `auth_type` or `extra_headers` is set | No | `https://` URL of the calendar host that the credentials belong to, for example `https://calendar.example.com`. Each table's `calendar_url` must have the same origin (scheme, host and port). |
| `auth_type` | string | No | No | `none` (default), `basic` or `bearer`. |
| `username` | string | When `auth_type` is `basic` | No | Username for basic authentication. |
| `password` | string | When `auth_type` is `basic` | Yes | Password for basic authentication. |
| `token` | string | When `auth_type` is `bearer` | Yes | Bearer token. |
| `user_agent` | string | No | No | User-Agent header. Default `lakeflow-ical-connector/0.1`. |
| `timeout_seconds` | string | No | No | Per-request timeout. Default `30`. |
| `max_retries` | string | No | No | Retries for 429, 500, 502, 503, 504 and connection errors. Default `3`, at most `10`. |
| `extra_headers` | string | No | Yes | JSON object of extra headers, for example `{"X-Api-Key": "..."}`. |

Credentials and `extra_headers` are sent only to `base_url`'s origin, and a table whose `calendar_url` is on another origin is refused when they are set. Redirects are followed one hop at a time: a hop that leaves the origin gets no credentials. Calendars read without credentials can be on any host.

`externalOptionsAllowList` is a required connection option, because the table options below must pass through to the connector:

```
calendar_url,max_calendar_bytes,expand_past_days,expand_future_days,max_occurrences_per_event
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
| `calendars` | snapshot | `calendar_key` | One row describing the calendar: name, description, time zone, producer, refresh interval, event count. |

All three tables are snapshots. Each pipeline run downloads the feed and replaces the table with what it contains. Events removed from the calendar disappear from the table on the next run. There is no incremental cursor, because the feed is always a complete document.

`calendar_key` identifies the feed. It is the first 32 hex characters of the SHA-256 of the calendar URL. The URL itself is never written to a table, an offset, or an error message. Two pipelines that read the same URL produce the same key.

### Column notes

- `start_at` and `end_at` are UTC timestamps for timed events. `start_date` and `end_date` are dates for all-day events, where `end_date` is exclusive (the day after the last day). `is_all_day` says which pair is populated.
- `recurrence_id` is an empty string for a master event. For an override, it is the original start of the instance it replaces.
- `rrule`, `rdates` and `exdates` keep the feed's values. `rdates` and `exdates` are canonical strings: `YYYY-MM-DD` for dates and `YYYY-MM-DDTHH:MM:SSZ` for date-times.
- `attendees` and `organizer` are structs of `cn` and `email`; attendees also carry `role`, `partstat` and `rsvp`.
- `raw_properties` holds unknown `X-` properties as a JSON object. Consumers can parse it with `from_json`.
- `expansion_error` (in `occurrences`) is set when the connector could not expand a rule. The row is then the master's own first instance only. It is also set on every row of a series that hit `max_occurrences_per_event`.
- `is_cancelled` is true for instances whose status is `CANCELLED`. These rows are kept so consumers can see cancellations.

### Time zones

Times are converted to UTC. A `TZID` that is an IANA zone (`America/New_York`) or a common Windows zone name (`Eastern Standard Time`, `W. Europe Standard Time`) is resolved. Floating times (no `Z`, no `TZID`) and unknown `TZID` values use the calendar's `X-WR-TIMEZONE` when it is set, otherwise UTC. The `tzid` column keeps the original value. Custom `VTIMEZONE` definitions are not read.

## Table Configurations

These options are set inside `table_configuration` for each table.

| Option | Applies to | Required | Default | Description |
|---|---|---|---|---|
| `calendar_url` | all | Yes | none | The calendar's `http(s)://` or `webcal://` URL. A secret URL is accepted. |
| `max_calendar_bytes` | all | No | `20971520` (20 MiB) | Largest document accepted. A larger document fails the run. It is never truncated. |
| `expand_past_days` | `occurrences` | No | `30` | Days before the run's time to include in the expansion window, from 0 to 36500. |
| `expand_future_days` | `occurrences` | No | `365` | Days after the run's time to include in the expansion window, from 0 to 36500. |
| `max_occurrences_per_event` | `occurrences` | No | `1000` | Most instances emitted for one series in one run. Excess instances are not emitted and every row of that series reports `expansion_error`. |

A bad value fails the run with a message naming the option. Values are never clamped or ignored. `expand_*` and `max_occurrences_per_event` are validated for every table, even though only `occurrences` uses them.

### Recurrence expansion

`occurrences` expands RRULE rules with `FREQ` set to `DAILY`, `WEEKLY`, `MONTHLY` or `YEARLY`, plus `INTERVAL`, `COUNT`, `UNTIL`, `BYDAY` (ordinals such as `2MO` or `-1FR` in monthly and yearly rules), `BYMONTHDAY`, `BYMONTH`, `BYSETPOS` and `WKST`. Expansion follows the wall-clock time of the event's start, so a series keeps its local time across daylight-saving changes. RDATE adds instances and EXDATE removes them. A RECURRENCE-ID override replaces the instance it refers to.

Rules outside that subset (for example `HOURLY`, `BYYEARDAY`, `BYWEEKNO`) are reported in `expansion_error` and the events table still has the master. Single events that do not recur appear in `events` only.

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

Add one table per calendar and table, each with its own `calendar_url`:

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

Use `destination_table` to keep the tables for different calendars apart. The `calendar_key` column also distinguishes calendars in a shared table.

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
- Failures raise; they never produce an empty table. A response that is not an iCalendar document (for example a sign-in page returned with HTTP 200) fails the run for the same reason.
- An oversize document fails the run. Raise `max_calendar_bytes` to read it.
- Malformed lines and events without a `UID` or `DTSTART` are skipped, and the skip counts are logged at WARNING.
- A document with a `VCALENDAR` and no events is a valid, empty calendar. The snapshot then removes every row from the previous run, which is the correct result for an empty feed.

#### Troubleshooting

**Common Issues:**

- `did not return an iCalendar document`: the URL is a web page or a sign-in page, not the `.ics` link. Check the link in a browser; for a private calendar, check `auth_type`.
- `returned HTTP 403` or `404`: the link was regenerated, or the calendar was unpublished. Google secret links change if they are reset.
- `exceeds max_calendar_bytes`: the calendar is large. Raise `max_calendar_bytes`.
- Rows with `expansion_error`: the series uses a rule outside the supported subset, or hit `max_occurrences_per_event`. The `events` table still has the master.
- Times look shifted: check `tzid` and the calendar's `X-WR-TIMEZONE`. Floating times and unknown zones use that zone, or UTC.

## References

- RFC 5545, Internet Calendaring and Scheduling Core Object Specification: https://www.rfc-editor.org/rfc/rfc5545
- RFC 7986, New Properties for iCalendar: https://www.rfc-editor.org/rfc/rfc7986
- Connector API research notes: `ical_api_doc.md` in this directory.
