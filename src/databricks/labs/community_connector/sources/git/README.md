# Lakeflow Git Community Connector

This documentation provides setup instructions and reference information for the Git source connector. The connector reads any git repository that is reachable over `https://`, `http://`, `ssh://`, or scp-style `user@host:path`. It reads the repository itself, so it works with GitHub, GitLab, Bitbucket, Azure DevOps and self-hosted servers alike. It does not call a hosting API.

## Prerequisites

- A `git` executable, version 2.44 or newer, on the `PATH` of the environment that runs the pipeline. Version 2.44 added `GIT_NO_LAZY_FETCH`, which the connector relies on.
- git must be on the driver as well as the workers: `commits` and `file_changes` call git while Spark plans each micro-batch, which runs on the driver. On serverless pipelines I tested, the `PREVIEW` channel has git on both. The `CURRENT` channel had no git on the driver, so `commits` and `file_changes` failed there with `needs the 'git' executable` while the snapshot tables worked.
- Network access from the pipeline to the repository host.
- Read access to the repository. For a private repository, a token (`https_token`) or a deploy key (`ssh_key`) that can read it.

## Setup

### Required Connection Parameters

Set `auth_type` to choose how the connector authenticates. It defaults to `none`.

| Parameter | Type | Required | Description |
|---|---|---|---|
| `base_url` | string | Yes for `https_token` and `ssh_key` | The host that receives the credentials. For `https_token`, an `https://` origin such as `https://github.com`. For `ssh_key`, an `ssh://` URL or an ssh host such as `git@github.com` (no colon in that form; use `ssh://host:port` for another port), matched by host and port. Every table's `repo_url` must name this host. |
| `auth_type` | string | No | `none` (default), `https_token`, or `ssh_key`. |
| `username` | string | No | Used with `https_token`. Defaults to `x-access-token`. Set it when the host requires a specific account name. |
| `token` | string (secret) | Yes for `https_token` | Access token sent as the HTTP Basic password. |
| `ssh_private_key` | string (secret) | Yes for `ssh_key` | OpenSSH private key that can read the repository. |
| `ssh_known_hosts` | string | Yes for `ssh_key` | The `known_hosts` line for the repository host, for example the output of `ssh-keyscan -t ed25519 <host>`. The host key is always checked against it; there is no switch to turn the check off, because a table option could set such a switch whenever the connection leaves it unset. |

The repository URL is a table option, not a connection parameter. With `auth_type = none` one connection can read any repositories. When `auth_type` is set, the credentials go only to `base_url`, so every table's `repo_url` must name `base_url`'s host (and port). A table on another host fails with an error that names both hosts. To read repositories on several hosts with credentials, create one connection per host.

Set `base_url` on the connection itself, in the same connection as the credentials. The platform refuses any pipeline option that tries to override a connection option, so a table cannot move the token or key to another host. An option that is not set on the connection can be supplied by any pipeline spec, so never rely on a table-level default for a security setting.

Table options that can be passed through the connection must be listed in `externalOptionsAllowList`:

```
repo_url,branches,include_tags,since,max_records_per_batch,ref,include_content,max_file_bytes,include_paths,exclude_paths
```

`externalOptionsAllowList` is a required connection option for this connector.

### Getting the required parameters

- **Public repository.** Use `auth_type = none`. The `https://` form needs no credentials. A `file://` repository is refused (see [Local repositories](#local-repositories)).
- **Token over https.** Create a personal access token on your host with read access to the repository (for GitHub, a fine-grained token with *Contents: read*). Set `auth_type = https_token`, `token` to the token, and `base_url` to the host's origin, for example `https://github.com`. Use an `https://` URL on that host: the connector refuses to send a token over plain `http://`.
- **SSH deploy key.** Create an SSH key pair, add the public key to the repository as a read-only deploy key, and paste the private key into `ssh_private_key`. Run `ssh-keyscan -t ed25519 <host>` and paste the output into `ssh_known_hosts`. Set `base_url` to `ssh://<host>` (or `git@<host>`). Use an `ssh://` or `user@host:path` URL on that host.

### Local repositories

A `file://` URL, or a host on the machine that runs the pipeline or on its link, is always refused. That covers loopback (`localhost`, `127.0.0.0/8`, `::1`), `0.0.0.0`, link-local addresses (`169.254.0.0/16` and `fe80::/10`, where cloud metadata services live), the other cloud metadata and host-agent addresses (`fd00:ec2::254`, `100.100.100.200`, `168.63.129.16`), multicast and reserved ranges, and IPv4 addresses written in other forms (`127.1`, `2130706433`, `0x7f000001`). The compute's own interface addresses and its default gateway are refused as well, because a service bound to `0.0.0.0` answers on those too. A host name is resolved before every `ls-remote` and fetch, and the name is refused if any of its addresses is one of those, so a name such as `localtest.me` that points at `127.0.0.1` is refused too. For `http` and `https`, git is then pinned to the addresses that were checked, so a DNS answer that changes after the check is not used. Private ranges (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`) are allowed, because self-hosted git servers live on them. A table option is written by whoever can edit a pipeline spec, so if the connector read local paths, that person could read any git repository on the compute's disk. No connection or table option allows them. Bare filesystem paths (`/abs/path`, `./path`) were never accepted and are still refused.

The connector's own test suite reads local fixture repositories. It does so only when the process environment sets `LAKEFLOW_GIT_ALLOW_LOCAL_REPOS` to `1`. That switch is for tests. A pipeline cannot set process environment variables, so it cannot turn this on.

When credentials are set, the origin check for `base_url` runs first, so a local URL on another host fails that check. A local URL on `base_url`'s host is refused as well.

Credentials are sent only to `base_url`. The token is scoped to that origin for every request. HTTP redirects are always refused: a redirect would take git to a host that the address check never saw, and git would send the token header along with it. A repository that has moved must be configured at its new URL.

Credentials are never placed in the repository URL. A URL with `user:password@` is rejected, and so is any `user@` on an `http` or `https` URL: put the account name in `username` and the token in `token`. An option-like value such as one starting with `-` is also rejected.

### Security model

The connector treats the repository's server as untrusted, and a table option as less trusted than the connection.

- **No shell, no option injection.** Every git command is an argument list, never a shell string. `repo_url` and `ref` may not start with `-`, revisions are passed after `--end-of-options` or on standard input, and every object name that comes from the server or from a stored offset must be a 40 or 64 character hex sha before it reaches git.
- **Nothing from the repository runs.** Mirrors are bare and never checked out, so hooks, submodules, `.gitattributes` filters and checkout-time features do not apply. Diffs run with `--no-ext-diff` and `--no-textconv`. System and global git config are ignored (`GIT_CONFIG_NOSYSTEM`, `GIT_CONFIG_GLOBAL=/dev/null`, a private `HOME`), and git's environment starts empty, so no `GIT_*` variable, credential helper or proxy from the host applies.
- **Transports.** Only `https`, `http` and `ssh` are allowed (`GIT_ALLOW_PROTOCOL`), so `ext::`, `fd::` and `file` transports cannot be reached, not even through something the server sends. `git://` is not offered: it has no authentication and no encryption. ssh runs with `-F /dev/null` (no system ssh config, so no `ProxyCommand` from the host), `BatchMode=yes`, `IdentitiesOnly=yes`, no agent and no global known_hosts, and always checks the host key against `ssh_known_hosts`. ssh finds `~` from the account's passwd entry rather than `HOME`, so these settings are what keep the compute account's own keys and known_hosts out. An ssh `repo_url` needs `auth_type = ssh_key`.
- **Credentials.** They are passed in the environment, never in the URL or the argument list. The token header is scoped to `base_url`'s origin, a key file is written with mode `0600` in a private `0700` directory, mirrors are keyed by a fingerprint of the credentials so two connections never share one, and secrets are redacted from every error. Error text that the server sent is stripped of control characters (so it cannot carry terminal escapes), and at most five `remote:` lines of 200 characters each are kept, so an error does not reflect much of whatever a server answered.
- **Set `base_url` on the connection.** A table option can supply any key that the connection does not set. If a connection with credentials had no `base_url`, a table could name its own host as `base_url` and receive the credentials. The connector refuses credentials without `base_url`, and the platform refuses a table option that overrides one set on the connection, so a connection with both is safe.
- **Private networks.** Private ranges are reachable on purpose, for self-hosted git servers. With `auth_type = none`, anyone who can use the connection can make git send requests to hosts on the compute's network (always ending in `/info/refs?service=git-upload-pack`, with no redirects). If that matters on your network, restrict the compute's network access, or give pipeline authors a connection with credentials, whose `base_url` limits them to one host. For ssh, the host is checked before ssh connects but ssh then resolves it again; the host-key check stops a connection to any other machine.
- **Resource use.** A hostile server can still make a read slow or large (many refs, huge history). Each git read is killed after 15 minutes without progress, file contents are read only up to `max_file_bytes`, and the work stays on the pipeline that chose to read that repository.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:

1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `repo_url,branches,include_tags,since,max_records_per_batch,ref,include_content,max_file_bytes,include_paths,exclude_paths`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

| Table | Ingestion | Primary key | Cursor | Contents |
|---|---|---|---|---|
| `commits` | Incremental (`cdc`) | `repo_url`, `sha` | `committer_at` | One row per commit reachable from the selected branches and tags. |
| `file_changes` | Incremental (`cdc`) | `repo_url`, `sha`, `path` | `committer_at` | One row per file changed by a commit. |
| `refs` | Snapshot | `repo_url`, `ref_name` | None | Every branch and tag in the repository. |
| `tags` | Snapshot | `repo_url`, `tag_name` | None | Every tag, annotated and lightweight. |
| `files` | Snapshot | `repo_url`, `ref`, `path` | None | The file tree at a ref (default `HEAD`), optionally with each file's contents. |

### How incremental reads work

- The first run reads the full history of the selected branches and tags, unless `since` is set.
- Each run reads only commits that are new since the previous run. A run that finds nothing new emits no rows.
- Changing `since`, `branches` or `include_tags` restarts the walk on the next run. The run reads the selected history again from the current tips, and the primary key makes the rows already written replace themselves. Rows that the new selection leaves out stay in the destination.
- Commits are immutable, so `cdc` upserts on the key are safe. Re-emitted rows with the same key replace the earlier copy.
- Reads are batched by `max_records_per_batch`. A batch that ends in the middle of a history resumes exactly where it stopped.
- Every run first asks the remote for its branch and tag tips with one `git ls-remote`. If those tips are the ones the previous run finished, the run ends there: nothing is cloned or fetched. Otherwise the connector fetches what changed, once, and then reads the history without fetching again until it is caught up.
- A history walk stays on the tips it started from, so commits pushed mid-walk are read by the next run.

### Force pushes and history rewrites

- After a force push, the connector emits the commits that are new to the selected branches and tags. Commits that are still reachable are not read again while the connector's cache is warm.
- After a restart with an empty cache, the connector can emit commits it already wrote. The primary key makes that idempotent.
- Commits reachable only from history that a force push removed are not read. Rows already written to the destination stay there.

### Why `files` is a snapshot

`files` is re-read in full on every run, and its rows are replaced by the snapshot. An incremental `files` mode was considered and not built. It would need the commit from the previous run to diff against, and that commit is not always still fetchable after a force push or garbage collection. A safe fallback would then have to re-read the tree and still could not say which paths were deleted. Snapshot semantics avoid that case. The cost is a full listing, and with `include_content` a full read of the contents, on each run.

## Table Configurations

### Source & Destination

These are set directly under each `table` object in the pipeline spec:

| Option | Required | Description |
|---|---|---|
| `source_table` | Yes | One of `commits`, `file_changes`, `refs`, `tags`, `files`. |
| `destination_catalog` | No | Target catalog (defaults to pipeline's default). |
| `destination_schema` | No | Target schema (defaults to pipeline's default). |
| `destination_table` | No | Target table name. Defaults to the source table name. |

### Common `table_configuration` options

| Option | Required | Description |
|---|---|---|
| `scd_type` | No | `SCD_TYPE_1` (default) or `SCD_TYPE_2`. Supported by the incremental tables. |
| `primary_keys` | No | Overrides the default key. Do not change it for an existing table without a full refresh of that table. |
| `sequence_by` | No | Overrides the default cursor. |
| `cluster_by` | No | Liquid Clustering columns for the destination table. |

### Connector table options

Set these under `connector_options.community_connector_options.options` in a managed ingestion pipeline, or inside `table_configuration` in an `ingest.py` pipeline (see [Step 2](#step-2-configure-your-pipeline)).

| Option | Tables | Required | Default | Description |
|---|---|---|---|---|
| `repo_url` | All | Yes | None | Repository URL. Accepted forms: `https://`, `http://`, `ssh://`, and scp-style `user@host:path` (the path may not contain `@` or `:`; use `ssh://` for those). `git://` is not accepted. `file:///abs/path`, loopback, link-local and metadata addresses are always refused (see [Local repositories](#local-repositories)). Whitespace, control characters, `?` and `#` are rejected. |
| `branches` | `commits`, `file_changes` | No | All branches | Comma-separated branch names or glob patterns, for example `main,release/*`. Matched against the short branch name. Tags are not filtered by this option: they still count unless `include_tags` is `false`. |
| `include_tags` | `commits`, `file_changes` | No | `true` | `true` includes history reachable only from tags. `false` walks only the selected branches. Must be `true` or `false`. |
| `since` | `commits`, `file_changes` | No | Full history | ISO 8601 lower bound on the committer date, for example `2024-01-01` or `2024-01-01T00:00:00+02:00`. A value without a time zone is read as UTC. Must parse, or the read fails and names the option. Dates before 1970-01-01 are refused. A commit dated before `since` is skipped, but the walk continues past it, so a newer commit behind a skewed date is still read. Changing `since` restarts the walk (see How incremental reads work). |
| `max_records_per_batch` | `commits`, `file_changes` | No | `10000` for `commits`, `1000` for `file_changes` | Commits read per batch. For `file_changes` every row of a commit stays in the same batch, so a batch can hold more rows than the number of commits given here. Must be a whole number of at least 1. |
| `ref` | `files` | No | `HEAD` | Branch, tag or commit whose tree is listed. `HEAD` follows the repository's default branch. |
| `include_content` | `files` | No | `false` | `true` reads each file's contents into `content`, along with `content_sha256`, `is_binary`, `content_is_lossy` and `content_skipped_reason`. Contents are read only for blobs within `max_file_bytes`. Must be `true` or `false`. |
| `max_file_bytes` | `files` | No | `1048576` (1 MiB) | Largest blob whose contents are read. A larger file has `content` null and `content_skipped_reason` set to `too_large`. Must be a whole number of at least 1. |
| `include_paths` | `files` | No | All paths | Comma-separated glob patterns. Only paths matching one of them are emitted. Matching uses `fnmatch` on the full path, so `*` also matches `/`: `*.md` matches `docs/a.md`. Use `docs/**` for a directory. Applies with or without `include_content`. |
| `exclude_paths` | `files` | No | None | Comma-separated glob patterns, same syntax as `include_paths`. Paths matching one of them are not emitted. A pattern cannot contain a comma. |

Options are validated before any git command runs. A bad value raises an error that names the option.

## Data Type Mapping

| Source value | Databricks type | Notes |
|---|---|---|
| Commit SHA, tree SHA, refs, paths, names, emails, messages | `STRING` | Git output is decoded as UTF-8. Invalid bytes are replaced in messages. In paths, each invalid byte is escaped as `\xNN` and a literal backslash is written as `\\`, so two different paths never share one value. |
| Parent SHAs | `ARRAY<STRING>` | Empty for a root commit. |
| Author and committer timestamps | `TIMESTAMP` | Converted from git's unix time to UTC. `NULL` when git dates the value outside years 1 to 9999, which git allows; find those rows with `IS NULL`. `committer_at` is the cursor, so a commit with a `NULL` committer time has no cursor value. |
| Line counts | `BIGINT` | `NULL` for binary files. |
| Flags (`is_merge`, `is_binary`, `is_annotated`) | `BOOLEAN` | |
| File size | `BIGINT` | `NULL` for a submodule entry. |
| File contents | `STRING` | `NULL` unless `include_content` is set and the file was read. |
| Content SHA-256 | `STRING` | Hex digest of the blob's bytes, for files that were read. |
| `is_binary`, `content_is_lossy` | `BOOLEAN` | Set for files that were read. |

### Column notes

- `commits.subject` is the first line of the message. `commits.message` is the whole message without its final newline.
- `commits.is_merge` is true for commits with two or more parents.
- `file_changes.change_type` is `A` (added), `M` (modified), `D` (deleted), `R` (renamed), `C` (copied), or `T` (type changed). For renames and copies, `old_path` holds the previous path.
- For a merge commit, `file_changes` lists the changes relative to the first parent only.
- `tags.is_annotated` is false for lightweight tags. Their `tagger_*`, `message` and `peeled_sha` columns are `NULL`.
- `refs.peeled_sha` is the object an annotated tag ultimately points to, after following nested tags.
- `files.size` is the blob size in bytes.
- `files` contents follow these rules:
  - `content` is the UTF-8 text. A file is text when its first 8 KiB has no NUL byte. Invalid UTF-8 bytes are replaced with U+FFFD and `content_is_lossy` is `true`.
  - A binary file has `content` null, `is_binary` `true` and `content_skipped_reason` `binary`. Its `content_sha256` is still set.
  - A file larger than `max_file_bytes` has `content` null and `content_skipped_reason` `too_large`. Its size comes from the tree listing, so the connector never requests it.
  - A submodule has `content_skipped_reason` `not_a_blob`.
  - Git LFS files are read as their pointer text, because the LFS object is not in the repository.
- `files` rows are the listing after `include_paths` and `exclude_paths`. A path left out by a filter is absent from the snapshot, which is what snapshot semantics need.

### Empty results

`refs`, `tags` and `files` are snapshots, so each run replaces the target rows with what the read returned. An empty result is therefore a real answer that deletes every target row, and the connector does not treat it as an error. Each case below is a healthy read:

- `refs` is empty only when the remote advertises no branch or tag, which is an empty repository. Git errors raise, so a failed `ls-remote` never becomes an empty snapshot.
- `tags` is empty for a repository with no tags.
- `files` is empty when the ref's tree has no files, or when `include_paths` and `exclude_paths` leave none.

If a target table must not be emptied, do not point a snapshot at a repository that can become empty, or filter the table downstream.

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

### Step 2: Configure Your Pipeline

Add one `table` object per table. Where the connector options (`repo_url`, `branches`, `since`, ...) go depends on how the pipeline was created.

**Managed ingestion pipelines** (created from the "Add data" UI or `community-connector create_pipeline`): put the connector options under `connector_options.community_connector_options.options`. `table_configuration` only takes ingestion controls (`scd_type`, `primary_keys`, `sequence_by`); other keys there are not passed to the connector, so a `repo_url` there fails the read with `table option 'repo_url' is required`.

```yaml
connection_name: my_git_connection
objects:
  - table:
      source_table: commits
      destination_table: acme_api_commits
      connector_options:
        community_connector_options:
          options:
            repo_url: https://github.com/acme/api.git
            branches: main,release/*
            since: "2024-01-01"
  - table:
      source_table: files
      destination_table: acme_api_files
      connector_options:
        community_connector_options:
          options:
            repo_url: https://github.com/acme/api.git
            include_content: "true"
            include_paths: "src/**,*.md"
```

Use one repository per managed pipeline for now. Some workspaces still apply the last object's connector options to every table of a managed pipeline, so two repositories in one pipeline would both be read from the last one's `repo_url`. Every row carries `repo_url`, so you can check which repository a table holds.

**`ingest.py` pipelines**: put the connector options in `table_configuration`:

```python
pipeline_spec = {
    "connection_name": "my_git_connection",
    "objects": [
        {
            "table": {
                "source_table": "commits",
                "destination_table": "acme_api_commits",
                "table_configuration": {
                    "repo_url": "https://github.com/acme/api.git",
                    "branches": "main,release/*",
                    "since": "2024-01-01",
                },
            }
        },
        {
            "table": {
                "source_table": "tags",
                "destination_table": "acme_api_tags",
                "table_configuration": {"repo_url": "https://github.com/acme/api.git"},
            }
        },
    ],
}
```

An `ingest.py` pipeline can list each source table only once. To read a second repository, use a second pipeline.

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start small.** Begin with `commits` and a `since` date, then widen the range once the run time is known. Widening `since`, or changing `branches` or `include_tags`, re-reads the selected history once.
- **Keep batches bounded.** The first run of a large repository reads its whole history. Lower `max_records_per_batch` if a batch takes too long or uses too much memory.
- **Schedule for the repository's pace.** A run with no new commits costs one `ls-remote` (about 2 to 3 seconds). A run with new commits fetches the repository again, because the mirror is kept only for the life of the process that runs it. The cost of such a run grows with the size of the repository, not only with the number of new commits.
- **Snapshot tables are full reads.** `refs`, `tags` and `files` replace the destination on every run. `files` with `include_content` reads every file within `max_file_bytes` on every run, so scope it with `include_paths` where you can.

#### Troubleshooting

**Common issues:**
- `needs the 'git' executable on PATH` or `needs git 2.44 or newer`: install or upgrade git on the pipeline's environment.
- `repo_url scheme ... is not allowed` or `must not embed credentials`: use one of the accepted URL forms and move credentials to the `auth_type` parameters.
- `git ls-remote failed` or `git fetch failed` with an authentication or permission message from the host: check the token's scope, or that the deploy key is registered on the repository. Error text never includes the token or key.
- `table option 'repo_url' names a repository on this machine`: the URL is `file://`, or its host is, or resolves to, a loopback, link-local or metadata address. Point the table at the repository's remote URL.
- `could not resolve`: the host name has no DNS answer from the pipeline's compute. Check the name and the compute's network access.
- `table option 'repo_url' must match base_url`: a table is on a different host from the connection's `base_url`. Move the table to that host, or create a connection for the other host.
- `returned error: 301` (or 302, 307, 308): the repository was moved, and redirects are refused. Set `repo_url` to the new address.
- `Host key verification failed`: add the host's current `known_hosts` line to `ssh_known_hosts`.
- `does not resolve to a commit`: the `ref` option names something that is not a commit in the repository.
- A `fetch`, `ls-remote` or history walk that runs longer than 15 minutes is stopped and raises a timeout error. A fetch pulls every branch and tag of its mirror, so `branches` does not shorten it. A slow history walk can be narrowed with `branches` or split across tables. A streamed `files` listing is stopped only when one read from git waits longer than 15 minutes, so the listing as a whole has no limit.
- `is missing from the mirror` or `not a tree object`: a mirror lacks an object it needs. Mirrors are rebuilt in every process, so rerun the pipeline. If the error recurs, report it with the repository URL.

## Performance

These numbers come from a driver that starts a new process for each run, as a pipeline does, so every run starts with an empty mirror and pays for a clone. They were measured with git 2.54 on a development machine over the network to `github.com`. Serverless timings will differ. The cost of a run grows with the size of the repository, not only with the number of new commits.

| Run | Repository | Time |
|---|---|---|
| `commits`, first run (all history) | `git/git` (86,702 commits) | 15.2 s |
| `commits`, run with no new commits (fresh process) | `git/git` | 2.5 s |
| `commits`, first run | `pallets/flask` (5,607 commits) | 8.4 s |
| `commits`, run with no new commits (fresh process) | `pallets/flask` | 2.3 s |
| `file_changes`, full history (17,278 rows) | `pallets/flask` | 10.8 s |
| `file_changes`, full history (279,811 rows) | `git/git` | 105 s |
| `files` at `HEAD`, no contents | `git/git` (4,880 files) | 8.6 s |
| `files` at `HEAD`, no contents | `pallets/flask` (236 files) | 5.6 s |
| `files` at `HEAD`, `include_content` | `git/git` | 7.5 s (48 MB of text) |
| `files` at `HEAD`, `include_content` | `pallets/flask` | 5.8 s |

- The `file_changes` run on `git/git` includes one full clone of about 40 s of its 105 s. A run that reads one page at a time would fetch again on every page, which is why the fetch is shared by the whole walk.
- Each run with new commits costs one `ls-remote` plus one fetch of the repository into a mirror that is created for that run, and the fetch is shared by every page of the walk.
- The `ls-remote` round trip is about 2.3 to 2.6 s on both repositories, whatever the number of refs, so that is the floor of a run with nothing to do.
- Partial mirrors cut the clone cost. `commits` and `tags` download commits and tag objects but not trees (`--filter=tree:0`, 7.1 s and 38 MB for `git/git` in an earlier measurement). `file_changes` needs every blob to count lines, so it uses a full mirror. `files` fetches only the ref it lists, with depth 1 (7.4 s for `git/git` in the same measurement). `refs` needs no mirror at all.
- Within one process, the mirrors are shared. A full mirror that already holds a commit serves `files` and `commits` too, so a pipeline that reads several tables from one repository clones it once for each kind of mirror it needs.
- `--skip` paging remains the way history pages are cut. At 87k commits a page costs about 0.2 s, which is not the bottleneck.

## File contents

Set `include_content` to `true` on a `files` table to read each file's text into the `content` column. The table keeps its one row per path, so a document, config file or manifest is one row keyed by `repo_url`, `ref` and `path`.

Some ways to use it:

- **Documents for RAG or vector search.** Read `*.md` and `docs/**` with `include_paths`, then chunk `content` and index it. `content_sha256` lets an embedding job skip files that have not changed.
- **Infrastructure and configuration auditing.** Read `*.tf`, `*.yaml` and `*.json` across many repositories in one table, then search `content` for risky settings. `content_is_lossy` flags files that were not valid UTF-8.
- **Dependency manifests across repositories.** Read `package.json`, `requirements*.txt` or `pom.xml` from each repository, one table per repository (`destination_table` keeps them apart).
- **Datasets kept in git.** Read small CSV or JSON files directly. Keep `max_file_bytes` above the largest file you need, and leave other files out with `exclude_paths` or `include_paths`.

Example table configuration:

```json
{
  "source_table": "files",
  "destination_table": "acme_api_docs",
  "table_configuration": {
    "repo_url": "https://github.com/acme/api.git",
    "ref": "main",
    "include_content": "true",
    "include_paths": "docs/**,*.md",
    "exclude_paths": "docs/drafts/**",
    "max_file_bytes": "262144"
  }
}
```

## Limitations

- Submodule contents are not read, and `files` lists a submodule as a single entry with a `NULL` size.
- Pull request and notes refs are not fetched.
- Shallow history is never used for `commits` or `file_changes`. `files` fetches one ref with depth 1, which holds the tree and contents of that ref.
- `files` is a snapshot and has no incremental mode (see "Why `files` is a snapshot").
- `ssh_key` has not been tested against a live SSH server in this release; the unit tests cover its URL validation, key-file permissions and host-key settings only.
- A commit or tag message that contains a NUL byte is read only up to that byte. Git's own porcelain never writes one, but plumbing commands such as `git hash-object` can, and the connector does not flag the shortened message.
- A branch or tag whose name is not valid UTF-8 makes every `refs`, `tags` and history read fail with an error that says so. Rename the ref to read the repository.
- A `fetch`, `ls-remote` or history walk that runs longer than 15 minutes is stopped as a whole. A streamed `files` listing and its blob reads are stopped only when one read from git waits longer than 15 minutes; the time the pipeline spends between rows is not counted. A very large first fetch still cannot finish within that limit.

## References

- [git-scm.com: Git on the server, protocols](https://git-scm.com/book/en/v2/Git-on-the-Server-The-Protocols)
- [git-log](https://git-scm.com/docs/git-log), [git-ls-tree](https://git-scm.com/docs/git-ls-tree), [git-for-each-ref](https://git-scm.com/docs/git-for-each-ref)
