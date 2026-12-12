# `brevo` connector version history

Newest releases first. Versions match `version` in `sources/brevo/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-12 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Brevo API v3.
- **Connection:** `api_key` (required), `start_date` (optional).
- **Tables:** `contacts`, `lists`, `email_campaigns`, `senders`, `email_events`.
- **Ingestion types used:** `cdc`, `snapshot`, `append`.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: TBD
