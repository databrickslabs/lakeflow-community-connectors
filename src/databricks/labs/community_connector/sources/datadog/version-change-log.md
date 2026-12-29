# `datadog` connector version history

Newest releases first. Versions match `version` in `sources/datadog/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-12 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Datadog.
- **Connection:** API key, application key and optional site.
- **Tables (6):** `monitors`, `dashboards`, `incidents`, `service_level_objectives`, `users` and `synthetics_tests`.
- **Ingestion types:** `snapshot` (6).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.
