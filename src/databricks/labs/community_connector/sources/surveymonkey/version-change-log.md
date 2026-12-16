# `surveymonkey` connector version history

Newest releases first. Versions match `version` in `sources/surveymonkey/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.1 — 2026-12-16 - PATCH

### Changes
- Picks up the framework fix to value conversion (framework 0.1.1). Binary columns decode base64 strictly (standard, then base64url), so base64url values are no longer corrupted. Integer columns reject values with a fractional part instead of silently truncating them, and large integral values written with a decimal point keep every digit.

### Compatibility
- Only values the previous conversion corrupted are affected: they now ingest correctly, or fail the read with a conversion error instead of being stored wrong. All other values are unchanged.
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- No action required. To repair rows ingested with corrupted values, run a full refresh of the affected tables.

### Rollback
- Safe. Downgrading brings back the silent truncation and the base64url corruption.

### References
- PR: TBD

## 0.1.0 — 2026-11-03 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** SurveyMonkey.
- **Connection:** access token.
- **Tables (18):** `benchmark_bundles`, `collectors`, `contact_lists`, `contacts`, `group_members`, `groups`, `survey_categories`, `survey_folders`, `survey_languages`, `survey_pages`, `survey_questions`, `survey_responses`, `survey_rollups`, `survey_templates`, `surveys`, `users`, `webhooks` and `workgroups`.
- **Ingestion types:** `cdc` (3), `snapshot` (15).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295
