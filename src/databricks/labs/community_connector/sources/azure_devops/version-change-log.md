# `azure_devops` connector version history

Newest releases first. Versions match `version` in `sources/azure_devops/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.1 — 2026-12-10 - PATCH

### Changes
- `workitems` with the `ids` option now follows the same `System.ChangedDate` watermark as the WIQL path. It used to return the listed items with an unchanged offset, so the first batch of a managed run aborted with `SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE`.
- `workitems` records the sorted `ids` list in its offset, so changing the list (or switching between `ids` and WIQL) re-reads the selected items once instead of waiting for one of them to change.
- `System.ChangedDate` values are compared as timestamps, not strings (fractions of different lengths sorted wrongly).
- `workitems` with `ids` and no `project` emits each listed item once, under its own `System.TeamProject`. The bulk GET ignores the project in its URL, so every item used to come back once per project, with the wrong `project_name` on all but one copy.
- With `project` set (a name or an ID), `workitems` with `ids` reads that one project and keeps every item it returns, as before.
- `workitems` logs a warning when none of a project's items has a parseable `System.ChangedDate`, since its watermark can't move and the batch is skipped.
- `workitem_revisions` reads the watermark token from `nextLink` when the last batch has no top-level `continuationToken`, as in Microsoft's documented example. Without it no watermark was saved, the next run re-read every revision with an unchanged offset, and the run aborted the same way.

### Compatibility
- Affects `workitems` and `workitem_revisions`. Other tables keep their behavior.
- Offsets saved by 0.1.0 resume. A `workitems` offset without the `ids` key re-reads the selected items once after the upgrade; the CDC merge on `rev` deduplicates them.
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- No action required. The affected runs stopped before landing data, so no table needs a full refresh.

### Rollback
- Downgrading to 0.1.0 brings back both aborts.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/309

## 0.1.0 — 2026-11-03 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Azure DevOps.
- **Connection:** personal access token, or a service principal (OAuth M2M).
- **Tables (14):** `commits`, `projects`, `pullrequest_commits`, `pullrequest_reviewers`, `pullrequest_threads`, `pullrequest_workitems`, `pullrequests`, `pushes`, `refs`, `repositories`, `users`, `workitem_revisions`, `workitem_types` and `workitems`.
- **Ingestion types:** `append` (4), `cdc` (2), `snapshot` (8).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295
