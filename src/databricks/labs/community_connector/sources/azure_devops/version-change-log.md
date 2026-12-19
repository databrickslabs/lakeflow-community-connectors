# `azure_devops` connector version history

Newest releases first. Versions match `version` in `sources/azure_devops/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.2.1 — 2026-12-17 - PATCH

### Changes
- `workitems` with the `ids` option now follows the same `System.ChangedDate` watermark as the WIQL path. It used to return the listed items with an unchanged offset, so the first batch of a managed run aborted with `SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE`.
- `workitems` records the sorted `ids` list in its offset, so changing the list (or switching between `ids` and WIQL) re-reads the selected items once instead of waiting for one of them to change.
- `System.ChangedDate` values are compared as timestamps, not strings (fractions of different lengths sorted wrongly).
- `workitems` with `ids` and no `project` emits each listed item once, under its own `System.TeamProject`. The bulk GET ignores the project in its URL, so every item used to come back once per project, with the wrong `project_name` on all but one copy.
- `workitems` logs a warning when none of a project's items has a parseable `System.ChangedDate`, since that project's watermark can't move.
- `workitem_revisions` reads the watermark token from `nextLink` when the last batch has no top-level `continuationToken`, as in Microsoft's documented example. Without it no watermark was saved, the next run re-read every revision with an unchanged offset, and the run aborted the same way.
- `workitems` with an `ids` value that lists no IDs (e.g. `","`) now fails with a clear error instead of reading every work item of the project.
- `workitem_revisions` fails with a clear error when a batch returns revisions but no `continuationToken`, top-level or in `nextLink`, instead of leaving the offset unchanged (which Spark aborts on).

### Compatibility
- Affects `workitems` and `workitem_revisions`. Other tables keep their behavior.
- Offsets saved by 0.2.0 and earlier resume. A `workitems` offset without the `ids` key re-reads the selected items once after the upgrade; the CDC merge on `rev` deduplicates them.
- Requires framework `lakeflow-community-connectors>=0.2.0`.

### Upgrade instructions
- `workitems`: no action required. Its affected runs stopped on the first batch, before landing data.
- `workitem_revisions`: if a 0.2.0 run of this table failed with `SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE`, the run before it had appended every revision, and 0.2.1 appends them again. No full refresh is needed: deduplicate the table on `id` and `rev` (for example, keep one row per `id`, `rev`).
- `workitem_revisions` now stops with a clear error if a batch for any project returns revisions with no `continuationToken` (top-level or in `nextLink`). The run fails before the offset moves, so no rows are lost; set the `project` option to read the other projects meanwhile, and report the response shape.

### Rollback
- Downgrading to 0.2.0 brings back both aborts.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/309

## 0.2.0 — 2026-12-16 - MINOR

### Changes
- Snapshot batch reads of `users` follow the page offset (framework 0.2.0 `batch_read_follows_offsets`), so every page is read. Only the first page was read before, and the snapshot apply deleted the rows on the other pages.
- Picks up the framework's data-loss fixes (see the framework change log).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.2.0`. Tables with more than one page gain the rows that were missing; no configuration change.

### Upgrade instructions
- No action required. To repair rows ingested with corrupted values, run a full refresh of the affected tables.

### Rollback
- Safe. Downgrading brings back the framework issues listed above.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/387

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
