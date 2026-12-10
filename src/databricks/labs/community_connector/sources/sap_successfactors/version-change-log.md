# `sap_successfactors` connector version history

Newest releases first. Versions match `version` in `sources/sap_successfactors/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.2.0 — 2026-12-10 - MINOR

### Changes
- Adds an optional per-table `status_filter`, appended to `$filter` for both `cdc` and `snapshot` reads and carried into dynamic metadata mode. The default is off.
- Set for `User` only. The entity omits inactive users from every OData response unless the query names the `status` column (SAP KBA 2166571), and SuccessFactors OData cannot report deletions at all (KBA 2628958), so deactivation is the closest available delete signal — filtering it out loses both the record and the signal.
- The default is off deliberately: a mismatched predicate fails silently, since sending the `User` predicate to `FOLocation` returns HTTP 200 with zero rows rather than an error. Checked against a live tenant across every configured entity carrying a `status` field; `User` was the only one affected.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.
- No connection, table-option or schema changes. `User` returns additional rows; every other table is unchanged.

### Upgrade instructions
- A full refresh of `User` is recommended. Under `cdc` the change is forward-only: a user deactivated before this version is not re-emitted by an incremental read, so the stale row persists as the current version until the table is rebuilt.

### Rollback
- Revert to `0.1.0`. `User` returns active users only again; rows already ingested for inactive users remain and stop being updated.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/274

## 0.1.0 — 2026-11-03 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** SAP SuccessFactors.
- **Connection:** username and password (HTTP basic auth).
- **Tables:** 250 entities from the bundled definitions by default; with `metadata_mode: dynamic`, the entity sets in the tenant's OData `$metadata`.
- **Ingestion types used:** `cdc`, `snapshot`.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295
