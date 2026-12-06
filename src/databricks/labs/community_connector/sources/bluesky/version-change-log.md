# `bluesky` connector version history

## 0.1.0 — 2026-12-09 - INITIAL

### Changes
- Read sealed Bluesky Jetstream archives into the append-only `events` table with bounded AvailableNow refreshes and checkpointed sequence offsets.

### Compatibility
- Requires `lakeflow-community-connectors>=0.2.0,<1.0` and `jetstream-lakehouse==0.2.0`.

### Upgrade instructions
- Initial release. Configure the archive connection and use a triggered pipeline.

### Rollback
- No earlier release.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/291
