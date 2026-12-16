# `surveymonkey` connector version history

Newest releases first. Versions match `version` in `sources/surveymonkey/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.1 — 2026-12-16 - PATCH

### Changes
- Ships framework 0.1.1: batch reads of `snapshot` tables now follow `read_table` offsets until the table is fully read, instead of stopping after the first call.

### Compatibility
- `snapshot` tables whose `read_table` splits the table across calls now return every row. Before, a snapshot apply removed the rows after the first call from the destination.
- Other tables retain their existing behavior.
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- No action required.

### Rollback
- Downgrading to 0.1.0 brings back the single-call batch read.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/385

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
