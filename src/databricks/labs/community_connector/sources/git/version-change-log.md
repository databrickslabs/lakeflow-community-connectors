# `git` connector version history

Newest releases first. Versions match `version` in `sources/git/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-16 - INITIAL

### Changes
- First version. Reads any git repository over `https`, `http` or `ssh` by running the `git` CLI on bare mirrors of the repository. It does not call a hosting API.
- **Local repositories are always refused.** A `file://` URL, or a host that is or resolves to a loopback, unspecified, link-local, metadata, multicast or reserved address, is refused, and no connection or table option allows it. Hosts are resolved before every `ls-remote` and fetch, and `http` and `https` connections are pinned to the checked addresses.
- **Hardened git.** The compute's own interface and gateway addresses are refused, ssh host keys are always checked (no switch to turn it off), an ssh `repo_url` needs `ssh_key`, redirects are refused, only the `https`, `http` and `ssh` transports are allowed, ssh ignores the host's ssh config, object names from the server or an offset must be hex shas, and server error text is stripped of control characters.
- **`base_url` is required with credentials.** `https_token` and `ssh_key` require `base_url`, and the connector refuses credentials without it. Set `base_url` on the connection with the credentials: the platform refuses a pipeline option that overrides a connection option, but an option that is not on the connection can be supplied by any pipeline spec.
- **Empty results:** `refs`, `tags` and `files` snapshots accept an empty result as a real answer (an empty repository, a repository with no tags, or a tree with no files). Git errors still raise.
- **Connection:** `auth_type` `none`, `https_token` (token sent as an HTTP Basic password, optional `username`), or `ssh_key` (private key with strict host-key checking by default).
- **Tables:** `commits` and `file_changes` (incremental, `cdc`, cursor `committer_at`); `refs`, `tags` and `files` (snapshots). `refs` is read with `ls-remote` only. A run whose branch and tag tips are unchanged makes one `ls-remote` call and no fetch.
- **Mirrors:** `commits` and `tags` use a partial clone without trees; `file_changes` use a full mirror; `files` fetches one ref with depth 1.
- **Table options:** `repo_url`, `branches`, `include_tags`, `since`, `max_records_per_batch`, `ref`, and for `files`: `include_content`, `max_file_bytes`, `include_paths`, `exclude_paths`. `files` with `include_content` adds the `content`, `content_sha256`, `is_binary`, `content_is_lossy` and `content_skipped_reason` columns.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.
- Requires `git` 2.44 or newer on the driver and workers of the pipeline environment (for `GIT_NO_LAZY_FETCH`). git is looked up on `PATH`, then in `/usr/bin`, `/usr/local/bin` and `/bin`. No Python dependency beyond the framework.

### Upgrade instructions
- No action required.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/394
