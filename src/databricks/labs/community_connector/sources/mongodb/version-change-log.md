# `mongodb` connector version history

Newest releases first. Versions match `version` in `sources/mongodb/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-10 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** MongoDB 6.0 or later (replica sets and sharded clusters; `ingestion_type=snapshot` also on standalone servers), including MongoDB Atlas.
- **Connection:** `connection_uri` (SCRAM or any mechanism in the URI), X.509 client certificates (`auth_mode=x509`), or MONGODB-AWS with temporary keys from a Unity Catalog service credential (`auth_mode=aws_service_credential`).
- **Tables:** one per collection of the database (or `<database>.<collection>`); a fixed schema (`_id`, `document`, `_cdc_*` columns).
- **Ingestion types:** `cdc_with_deletes` (default), `cdc`, `append` and `snapshot`; snapshot then change stream CDC, deletes in a separate flow.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0,<1.0`.
- New dependencies: `pymongo[aws]>=4.9,<5`, which brings in `pymongo-auth-aws`, `dnspython` and `boto3`, and `requests>=2.28.0,<3.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/315
