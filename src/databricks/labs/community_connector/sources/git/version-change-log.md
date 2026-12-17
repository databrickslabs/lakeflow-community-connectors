# `git` connector version history

Newest releases first. Versions match `version` in `sources/git/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-16 - INITIAL

### Changes
- First version. Reads any git repository over `https`, `http`, `ssh`, `git` or `file` by running the `git` CLI on bare mirrors of the repository. It does not call a hosting API.
- **Connection:** `auth_type` `none`, `https_token` (token sent as an HTTP Basic password, optional `username`), or `ssh_key` (private key with strict host-key checking by default).
- **Tables:** `commits` and `file_changes` (incremental, `cdc`, cursor `committer_at`); `refs`, `tags` and `files` (snapshots). `refs` is read with `ls-remote` only. A run whose branch and tag tips are unchanged makes one `ls-remote` call and no fetch.
- **Mirrors:** `commits` and `tags` use a partial clone without trees; `file_changes` use a full mirror; `files` fetches one ref with depth 1.
- **Table options:** `repo_url`, `branches`, `include_tags`, `since`, `max_records_per_batch`, `ref`, and for `files`: `include_content`, `max_file_bytes`, `include_paths`, `exclude_paths`. `files` with `include_content` adds the `content`, `content_sha256`, `is_binary`, `content_is_lossy` and `content_skipped_reason` columns.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.
- Requires `git` 2.44 or newer on the `PATH` of the pipeline environment (for `GIT_NO_LAZY_FETCH`). No Python dependency beyond the framework.

### Upgrade instructions
- No action required.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/394
