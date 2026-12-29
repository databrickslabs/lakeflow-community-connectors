# `energy_quantified` connector version history

Newest releases first. Versions match `version` in `sources/energy_quantified/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-10 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Energy Quantified (REST API at `https://app.energyquantified.com/api`).
- **Connection:** API key, sent as the `X-API-Key` header.
- **Tables (6):** `curves`, `instances`, `ohlc`, `periods`, `srmc` and `timeseries`.
- **Ingestion types:** `append` (3), `cdc` (1), `snapshot` (2).
- **Curve scope:** `curve_name` (one curve) or `curve_names` (a JSON list, one cursor per curve) on every table except `curves`.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.2.0,<1.0` (uses `batch_read_follows_offsets`, added in 0.2.0).

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/177
