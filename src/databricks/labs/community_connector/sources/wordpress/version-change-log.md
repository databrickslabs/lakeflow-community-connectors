# `wordpress` connector version history

Newest releases first. Versions match `version` in `sources/wordpress/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.1 — 2026-12-16 - PATCH

### Changes
- Picks up the framework's data-loss fixes (framework 0.2.0): micro-batch replay no longer leaves a gap, the delete stream always reads deletes, and base64url binary values and large integers are no longer corrupted.

### Compatibility
- No configuration change.

### Upgrade instructions
- No action required. To repair rows ingested with corrupted values, run a full refresh of the affected tables.

### Rollback
- Safe. Downgrading brings back the framework issues listed above.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/387
