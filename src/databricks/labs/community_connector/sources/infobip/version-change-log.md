# `infobip` connector version history

Newest releases first. Versions match `version` in `sources/infobip/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-10 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Infobip.
- **Connection:** API key and account base URL (`https`).
- **Tables (2):** `sms_logs` and `email_logs`.
- **Ingestion types:** `cdc` for both tables, upserted by `messageId` and sequenced by the connector-added `_ingested_at`.
- Delivery report tables are not included, because Infobip removes a report when it is read.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0,<1.0`.
- Depends on `requests>=2.31.0,<3.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/342
