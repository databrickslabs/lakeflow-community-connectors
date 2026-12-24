# `power_bi_semantic_model` connector version history

Newest releases first. Versions match `version` in `sources/power_bi_semantic_model/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-19 - INITIAL

### Changes
- First release. Reads Power BI semantic model metadata into seven tables: `workspaces`, `datasets`, `dataset_tables`, `dataset_columns`, `dataset_measures` (snapshot), `dataset_refresh_history` (cdc), and the opt-in `dax_query_result` (snapshot, runs a user-supplied DAX query).
- Two auth methods: `service_principal` (client credentials) and `user` (ROPC; does not work with MFA).

### Compatibility
- New connector; no existing pipelines.
- Requires framework `lakeflow-community-connectors>=0.1.0,<1.0`.

### Upgrade instructions
- No action required.

### Rollback
- Not applicable for a first release.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/269
