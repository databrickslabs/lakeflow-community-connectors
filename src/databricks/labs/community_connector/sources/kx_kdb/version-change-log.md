# `kx_kdb` connector version history

Newest releases first. Versions match `version` in `sources/kx_kdb/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-09 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** KX KDB+ historical database (HDB) of splayed, date-partitioned tables in a Unity Catalog Volume, read through PyKX without a running q process.
- **Connection:** `hdb_root_path` and `license_volume_path` (a commercial KX license); KDB-X either preinstalled or staged as an offline bundle in the license Volume, with its `kdbx_offline_bundle_sha256`. In `ingest.py` pipelines, a table option that names a connection option fails the update.
- **Tables:** every table directory found under the HDB date partitions.
- **Ingestion types:** `append` (all tables), admitted one complete date partition at a time. A date without the table's directory fails unless the table option `missing_tables` is `skip`.
- **Types:** q timestamps arrive as UTC; typed nested columns are arrays and mixed lists are JSON text; a date that stores a column with another type than the schema fails its batch instead of being coerced.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.
- Depends on `pykx==4.0.0b5`, a PyKX pre-release, and a customer-provided commercial KX license that permits third-party-cloud use. Managed ingestion also needs the `pykx`, `toml`, and `dill` wheels staged in the license Volume.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/272
