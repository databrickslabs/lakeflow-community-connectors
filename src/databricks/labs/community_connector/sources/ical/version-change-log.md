# `ical` connector version history

Newest releases first. Versions match `version` in `sources/ical/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-16 - INITIAL

### Changes
- First version of the generic iCalendar (RFC 5545) connector.
- **Source:** any published `.ics` feed (http, https or webcal), addressed by the `calendar_url` table option. Google, Outlook, iCloud, holiday, sports and CalDAV collection exports are covered by the same parser.
- **Connection:** auth methods `none`, `basic` (username and password), `bearer` (token) and `extra_headers`, plus `user_agent`, `timeout_seconds` and `max_retries`. Every method except `none` requires `base_url` (https), which the credentials go only to; set it on the connection with the credentials, because the platform refuses a pipeline option that overrides it.
- **Table options:** `calendar_url` (required), `max_calendar_bytes`, `expand_past_days`, `expand_future_days`, `max_occurrences_per_event`, `allow_partial_calendar` and `allow_empty_calendar` (both default `false`).
- **Tables:** `events` (one row per VEVENT, keyed on calendar_key, uid and recurrence_id), `occurrences` (recurring events expanded over a window, same key), `calendars` (one row per calendar, keyed on calendar_key, with a body digest, the text encoding and counters for skipped content). All three are snapshot tables.
- **Snapshot safety:** a read fails rather than return a feed whose snapshot would delete rows: a damaged or rejected component, a feed with no usable events, or a body that is not an iCalendar document. The first two have opt-in table options (`allow_partial_calendar`, `allow_empty_calendar`); a body that is not an iCalendar document always fails.
- **Recurrence and keys:** floating times are read in the series' zone. A DATE EXDATE or RECURRENCE-ID on a timed series refers to the instance on that date. Duplicate events in one feed resolve by SEQUENCE, then LAST-MODIFIED or DTSTAMP.
- **Text:** the body is decoded with its declared charset, a byte-order mark, then UTF-8. Anything else is decoded as cp1252 or latin-1 and flagged in `calendars.charset_fallback`.
- **Stable rows:** no row records when the feed was read, so an unchanged event produces an unchanged row.
- **Ingestion types used:** `snapshot`.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.
- No new dependency: HTTP uses `requests`, which the framework already declares. Parsing uses the standard library.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/391
