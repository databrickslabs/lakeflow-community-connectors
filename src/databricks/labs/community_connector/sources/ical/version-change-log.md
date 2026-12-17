# `ical` connector version history

Newest releases first. Versions match `version` in `sources/ical/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-16 - INITIAL

### Changes
- First version of the generic iCalendar (RFC 5545) connector.
- **Source:** any published `.ics` feed (http, https or webcal), addressed by the `calendar_url` table option. Google, Outlook, iCloud, holiday, sports and CalDAV collection exports are covered by the same parser.
- **Connection:** optional `auth_type` (none, basic, bearer), `username`, `password`, `token`, `user_agent`, `timeout_seconds`, `max_retries`, `extra_headers`.
- **Table options:** `calendar_url` (required), `max_calendar_bytes`, `expand_past_days`, `expand_future_days`, `max_occurrences_per_event`.
- **Tables:** `events` (one row per VEVENT, keyed on calendar_key, uid and recurrence_id), `occurrences` (recurring events expanded over a window, same key), `calendars` (one row per calendar, keyed on calendar_key). All three are snapshot tables.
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
