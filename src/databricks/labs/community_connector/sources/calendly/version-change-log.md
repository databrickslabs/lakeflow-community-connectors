# `calendly` connector version history

Newest releases first. Versions match `version` in `sources/calendly/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-12 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Calendly.
- **Connection:** Personal Access Token (`api_key`) and optional `organization` URI.
- **Tables (4):** `scheduled_events`, `event_invitees`, `event_types`, `organization_memberships`.
- **Ingestion types:** `cdc` (3), `snapshot` (1).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None. This is the first release.
