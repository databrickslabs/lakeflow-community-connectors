# `front` connector version history

Newest releases first. Versions match `version` in `sources/front/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-12 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Front (Core API, read-only).
- **Connection:** company API token (`api_token`).
- **Tables:** `conversations`, `accounts` (`cdc`, cursor `updated_at`); `contacts`, `teammates`, `inboxes`, `tags` (`snapshot`).
- **Table options:** `start_date` (initial cursor for `conversations` and `accounts`), `page_limit` (1-100, default 100), `max_records_per_batch` (opt-in cap for `conversations` and `accounts`).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: TBD
