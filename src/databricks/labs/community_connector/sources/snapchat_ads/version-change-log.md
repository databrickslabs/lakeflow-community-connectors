# `snapchat_ads` connector version history

Newest releases first. Versions match `version` in `sources/snapchat_ads/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-16 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Snapchat Ads (Snap Marketing API).
- **Connection:** OAuth2 client id, client secret and refresh token.
- **Tables:** `organizations`, `ad_accounts`, entity tables (campaigns, ad squads, ads) and daily stats tables.
- **Ingestion types used:** `snapshot`, `cdc`, `append`.

### Compatibility
- New connector; no earlier version exists.
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- No action required.

### Rollback
- Not applicable for the first version.

### References
- PR: <link>
