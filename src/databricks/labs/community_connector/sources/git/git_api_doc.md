# **Git Protocol API Documentation**

Scope: any git repository reachable over `https`, `http`, `ssh` or `git`, and a `file` repository or a loopback host when the connection sets `allow_local_repos` to `true`. The connector reads repositories through git's own plumbing, not a hosting API, so there is no REST surface, pagination token, or rate limit. This document covers the git commands the connector runs, the output formats it parses, and the ingestion semantics those formats support. Every command and format below was checked against a local git 2.54 install with `file://` repositories. Target runtime: git 2.47 on serverless, which has the same flags used here.

## **Authorization**

Git has no API key scheme. The connector supports three modes:

- **None.** Public repositories over `https://` or `git://`. A `file://` repository or loopback host needs `allow_local_repos` = `true` on the connection (see the README, Local repositories).
- **HTTP Basic with a token.** The token is sent as an `Authorization: Basic base64(username:token)` header. The connector sets `http.<origin>/.extraHeader` through `GIT_CONFIG_COUNT`, `GIT_CONFIG_KEY_0` and `GIT_CONFIG_VALUE_0`, so the header is scoped to the repository's origin. Redirects are refused (`http.followRedirects=false`) because git does not re-check that scope when it follows a redirect, so the header could reach another host. The token never appears in argv or in the URL. Default username `x-access-token`; hosts that need a named account set `username`. Plain `http://` is refused.
- **SSH key.** The private key is written to a 0600 file in a process-private directory. `GIT_SSH_COMMAND` runs `ssh -i <key> -o IdentitiesOnly=yes -o BatchMode=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile=<file>`. Host checking is on by default and needs the host's known_hosts line.

Environment for every git call: `GIT_CONFIG_NOSYSTEM=1`, `GIT_CONFIG_GLOBAL=/dev/null`, `GIT_TERMINAL_PROMPT=0`, `GIT_ALLOW_PROTOCOL=https:http:ssh:git:file`, `GIT_NO_LAZY_FETCH=1` (every command except fetch), and `HOME` set to the private directory. The environment starts empty apart from `PATH`, so caller `GIT_*` variables and credential helpers cannot change behaviour. `GIT_NO_LAZY_FETCH` is why the connector needs git 2.44: on a partial mirror a missing object fails at once rather than being fetched one object at a time.

## **Object List**

The connector exposes five objects. They are derived from git's object model, not from an endpoint list.

| Object | Source of rows | Mirror | Ingestion |
|---|---|---|---|
| `commits` | `git log` over the selected branch and tag tips | treeless (`--filter=tree:0`), or full if one exists in the process | Incremental (`cdc`) |
| `file_changes` | `git log --raw --numstat` over the same walk | full | Incremental (`cdc`) |
| `refs` | `git ls-remote` of `HEAD`, `refs/heads/*`, `refs/tags/*` | none | Snapshot |
| `tags` | `git for-each-ref refs/tags` (annotated and lightweight) | treeless, or full | Snapshot |
| `files` | `git ls-tree -r -l -z <commit>` | depth-1 snapshot of the ref, or a full mirror that holds the commit | Snapshot |

### Mirrors

Each mirror is a bare repository per (URL, credential fingerprint, kind). The kind is the cheapest one the table needs:

- **treeless**: `git init --bare`, `remote.origin.url`, `remote.origin.promisor=true`, `remote.origin.partialclonefilter=tree:0`. Fetched with `--filter=tree:0`, so trees are not downloaded. Enough for commit and tag objects.
- **full**: the same without the filter. Needed for `numstat` (blob contents) and for file contents.
- **snapshot**: fetched with `--depth=1` for one resolved ref. Holds that commit's tree and blobs and no history.
- **refs**: no repository is created. Only `ls-remote` runs.

The mirrors live for the life of the process and are shared by every connector instance in it. A mirror directory that is missing is created again on next use.

Repository fetch for the commit mirrors: the connector fetches only branches and tags, so pull request and notes refs are never downloaded.

```
git ls-remote --symref <url> HEAD refs/heads/* refs/tags/*   # every run; one round trip
git init --bare <mirror>                                       # first use only
git config remote.origin.url <url>
git fetch --prune --quiet --no-write-fetch-head [--filter=tree:0] origin \
    '+refs/heads/*:refs/heads/*' '+refs/tags/*:refs/tags/*'     # only when the tips changed
git symbolic-ref HEAD refs/heads/<default>                     # set only if that ref exists
```

The fetch runs only when the remote's tips differ from the tips the mirror was last fetched to. The refs are compared as a digest of `ref name -> target`, where a tag's target is the tag object itself, not the commit it peels to. The same digest is computed from the mirror and from `ls-remote`. A tag re-created on the same commit therefore changes the digest and triggers a fetch, which refreshes the `tags` table. History reads use a separate digest of the peeled commit tips. `--prune` removes local branches and tags deleted upstream, and the `+` makes force-pushed refs update. A fresh bare repository's HEAD names `master`, which usually does not exist, so the connector points HEAD at the remote default. Without this, `ref=HEAD` does not resolve.

For `files` with a branch, tag or HEAD ref, the connector fetches one ref:

```
git fetch --quiet --no-write-fetch-head --no-tags --depth=1 origin +<remote ref>:refs/lakeflow/snapshot
```

Any other ref (a commit sha, a revision expression) is resolved in a full mirror instead.

## **Object Schema**

Fields are read from fixed git output formats, so the schema is static. The connector declares it in `_schemas.py`.

**commits**

| Field | Source | Type |
|---|---|---|
| `repo_url` | Configuration | string |
| `sha` | `%H` | string |
| `parents` | `%P`, split on spaces | array<string> |
| `tree_sha` | `%T` | string |
| `author_name`, `author_email` | `%an`, `%ae` | string |
| `author_at` | `%at` (unix seconds) | timestamp (UTC) |
| `committer_name`, `committer_email` | `%cn`, `%ce` | string |
| `committer_at` | `%ct` (unix seconds) | timestamp (UTC) |
| `subject` | First line of `%B` | string |
| `message` | `%B`, final newline removed | string |
| `is_merge` | `len(parents) > 1` | boolean |

**file_changes**

| Field | Source | Type |
|---|---|---|
| `repo_url`, `sha`, `path` | Configuration; commit `%H`; new path | string |
| `old_path` | Raw entry for `R`/`C` status | string (nullable) |
| `change_type` | First letter of the raw status (`A M D R C T`) | string |
| `additions`, `deletions` | numstat | long (`NULL` for binary) |
| `is_binary` | numstat `-` | boolean |
| `committer_at` | Commit header `%ct` | timestamp (UTC) |

**refs**: `ref_name` (full refname), `ref_type` (`branch` or `tag`), `target_sha` (`%(objectname)`), `peeled_sha` (`%(*objectname)`, or the result of `rev-parse <ref>^{}` for nested tags).

**tags**: `tag_name` (short name), `is_annotated` (`%(objecttype) == tag`), `target_sha`, `target_type`, `peeled_sha`, `tagger_name`, `tagger_email`, `tagger_at` (`%(taggerdate:unix)`), `message` (`%(contents)`). Lightweight tags leave the tagger and message fields empty.

**files**: `repo_url`, `ref` (requested name), `commit_sha` (resolved commit), `path`, `mode`, `object_type`, `blob_sha`, `size` (`-` for a submodule, otherwise a long), then the content columns `content` (string), `content_sha256` (string), `is_binary` (boolean), `content_is_lossy` (boolean) and `content_skipped_reason` (`binary`, `too_large` or `not_a_blob`). The content columns are null unless `include_content` is `true`.

## **Get Object Primary Keys**

| Object | Primary key |
|---|---|
| `commits` | `repo_url`, `sha` |
| `file_changes` | `repo_url`, `sha`, `path` |
| `refs` | `repo_url`, `ref_name` |
| `tags` | `repo_url`, `tag_name` |
| `files` | `repo_url`, `ref`, `path` |

Keys are unique within one repository. Git's SHA-1 object names are unique, and a path is unique within a commit's first-parent diff. The `files` key includes `ref` because a `HEAD` listing and a `main` listing are different snapshots.

## **Object's ingestion type**

- **`commits`: `cdc`**, cursor `committer_at`. Commits are immutable, so an upsert on `(repo_url, sha)` is idempotent. `append` would duplicate rows whenever a restarted connector re-walks history after a force push.
- **`file_changes`: `cdc`**, cursor `committer_at`, same reasoning on `(repo_url, sha, path)`.
- **`refs`, `tags`, `files`: `snapshot`.** Branches, tags and trees move, so the full state is read each run. Snapshot apply deletes rows that are not returned, which is the intended result. An empty result is a valid answer and deletes the target rows: `refs` for an empty repository, `tags` for a repository with no tags, `files` for a tree with no files or when the path filters match nothing. A failed git command raises instead, so it never produces an empty snapshot.

## **Read API for Data Retrieval**

### Commit history and the offset model

Git has no cursor for "commits since X". The connector uses the commit graph instead:

```
git log -z --format=<COMMIT_FORMAT> --skip=<skip> --max-count=<batch> [--since-as-filter=<iso>] --stdin
    stdin: <tip sha per line>
           ^<excluded sha per line>
```

- **Tips.** Commit SHAs of the selected branches (glob-filtered on short names, default all) and, if `include_tags`, of tags. Annotated tags are peeled to their commit. Tags that point at trees or blobs are skipped.
- **Excluded.** The SHAs of the tips that were fully read in earlier runs and still exist in the mirror. Objects that are missing are dropped from the list.
- **Offset rule.** Any option that changes which commits a walk emits must be part of `selection`, or changing it will not restart the walk.
- **Offset.** In-progress: `{"completed": {ref: sha}, "target": {ref: sha}, "exclude": [sha], "skip": n, "tips_digest": hex, "selection": {...}}`. Completed: `{"completed": {ref: sha}, "tips_digest": hex, "selection": {...}}`. `tips_digest` is the digest of the selected `ref name -> tip` map at the start of the walk. `selection` holds `repo_url`, `since`, `branches` and `include_tags` as the walk read them. A read whose selection differs from the offset's starts over with an empty completed set. A missing offset is read as an empty completed set.
- **No-op check.** On the first call of a trigger (no `target`), the selected tips are read with `ls-remote`. If their digest equals the offset's `tips_digest`, the call returns the same offset without fetching. This is the termination of an unchanged read, and it costs one round trip.

Reading rules:

1. A completed offset whose tips equal the live tips: return no rows and the same offset. This is the termination signal.
2. A completed offset whose tips differ, or no offset: start a new walk. Pin the live tips as `target`, exclude the completed tips, and set `skip = 0`.
3. An in-progress offset: if a pinned tip is missing from the mirror (force-pushed away and not refetched), restart at step 2 with the live tips. If an excluded tip has gone missing, restart the walk with `skip = 0`, because a changed exclusion set shifts the list. Otherwise continue at `skip`.
4. Fetch up to `max_records_per_batch` commits. If fewer came back, the walk is complete: return the rows and `{"completed": target, "tips_digest", "selection"}`. Otherwise return the rows and `{"completed", "target", "exclude", "skip": skip + n, "tips_digest", "selection"}`.

The offset only moves forward, and it only describes commits that were emitted. A batch that stops mid-walk resumes at the exact `skip`. Commits are not skipped unless a pinned tip is force-pushed away mid-walk. A commit is emitted again only after a restart: a force push that moves a pinned tip, an exclusion set that shrinks, a changed selection, or a mirror that had to be rebuilt. The primary key makes such re-emission idempotent for `cdc` tables.

`--skip` walks from the tips on each batch, so a very large history costs O(n²/batch) commit visits in total. Raise `max_records_per_batch` to cut the number of pages; lower it if one batch is too slow. Each fetch writes a commit-graph, which makes every walk cheaper.

### Commit format

Each record is NUL-terminated (`-z`). Fields and records are NUL-terminated, and the message is the last field, split off with a bounded split. Git's porcelain never writes NUL into a commit message; plumbing can, and the README Limitations section covers that case. Any text, including newlines, `\x1e` and `\x1f`, round-trips. Verified on a message containing `\x1f`, `\x1e`, a newline and `é`.

### File-change format

```
git log -z --format=<CHANGE_FORMAT> --raw --numstat -M --root \
    --diff-merges=first-parent --no-ext-diff --no-textconv --skip=<skip> --max-count=<batch> --stdin
```

- `--root` includes the first commit. `--diff-merges=first-parent` diffs each merge against its first parent. `-M` detects renames.
- Output per commit is a header (`\x1e<sha>\x1f<parents>\x1f<ct>`), then raw entries (`:mode mode sha sha STATUS`, followed by one path, or two for `R`/`C`), then numstat entries (`added\tdeleted\tpath`, or `added\tdeleted\t` followed by the old and new path for renames).
- The parser dispatches each token by its first byte and consumes path tokens by count. A path that looks like a header cannot be misread.
- Binary files print `-\t-`, which becomes `NULL` counts with `is_binary = true`.
- Verified cases: rename (`R050`), unicode path, path with a space, root commit, merge, binary file.

### Refs and tags

```
git for-each-ref --format='%(refname)%00%(objectname)%00%(objecttype)%00%(*objectname)%00%(*objecttype)%00%(taggername)%00%(taggeremail)%00%(taggerdate:unix)%00%(contents)%00' refs/heads refs/tags
```

`for-each-ref` ends each record with a newline, so the next record's first token starts with `\n`. The parser strips it and reads records as blocks of nine NUL-separated fields. Nested annotated tags are resolved with `rev-parse <ref>^{}` and `cat-file -t`; when the final object is missing from a treeless mirror it is a tree or blob, so it is not a commit.

The `refs` table does not use this. It reads `git ls-remote --symref <url> HEAD refs/heads/* refs/tags/*`, whose `^{}` lines give the fully peeled object of an annotated tag, which is the same `peeled_sha`. `for-each-ref` is still used for the tips of a walk and for `tags`.

### File tree

```
git rev-parse --verify --quiet --end-of-options <ref>^{commit}
git ls-tree -r -l -z <commit>
```

Each entry is `<mode> SP <type> SP <sha> SP+ <size>\t<path>\0`, with `-` as the size for submodules. The output is streamed through a pipe and split on NUL, so the whole listing is never held in memory. The process is killed when one read from it waits longer than the 900-second timeout; the time a consumer spends between rows is not counted. Paths that fail `include_paths` or `exclude_paths` are dropped here, before any blob is requested.

### File contents

With `include_content`, one `git cat-file --batch` process serves every blob of the listing. The connector writes a blob's sha, reads its header (`<sha> blob <size>`) and then exactly `<size>` bytes plus the trailing newline, so only one blob is in memory at a time and the process starts once per read. A blob is requested only when its listed size is within `max_file_bytes`. Its bytes are hashed with SHA-256, then checked for a NUL in the first 8 KiB (binary), and decoded as UTF-8 with replacement (`content_is_lossy` when a byte is invalid). `blob <sha> missing` raises, because a missing blob in a full or depth-1 mirror is an error, not an absent file.

### Object existence

`git cat-file --batch-check='%(objectname) %(objecttype)'` prints `<sha> missing` for absent objects. It is used to decide which excluded tips can still be passed to `git log`. Under `GIT_NO_LAZY_FETCH` it does not fetch the missing ones.

### Errors and timeouts

Each `fetch`, `ls-remote` and history walk has a 900-second timeout. A streamed `ls-tree` or `cat-file` is bounded by 900 seconds per read from git, not in total. A non-zero exit raises `GitCommandError` with the exit code and stderr. Stderr passes through the redaction filter, which replaces the token, its Basic-encoded form, and the SSH key with `***`. Git is not retried: a failed fetch or walk raises. An empty repository (no branches or tags) produces no rows and converges.

## **Field Type Mapping**

| Git value | Type |
|---|---|
| SHA, path, name, email, subject, message, mode, type | string |
| Parent list | array<string> |
| Unix seconds (`%at`, `%ct`, `taggerdate:unix`) | timestamp (UTC, ISO 8601 `+00:00`) |
| Line counts, size | long |
| Flags (`is_merge`, `is_binary`, `is_annotated`) | boolean |

Timestamps are emitted as ISO 8601 strings with `+00:00`, which the framework parses.

## **Options**

| Option | Applies to | Default | Notes |
|---|---|---|---|
| `repo_url` | all | required | Validated: allowed scheme, no leading `-`, no whitespace, control characters, `?` or `#`, no credentials in the URL, `file://` needs an absolute path. Scp form `user@host:path` is accepted when the path has no `@` or `:`; the host is the text before the first colon. |
| `branches` | `commits`, `file_changes` | all | Comma list of names or `fnmatch` globs, matched against short names. Tags are not filtered by this option; see `include_tags`. |
| `include_tags` | `commits`, `file_changes` | `true` | `true` or `false`. |
| `since` | `commits`, `file_changes` | none | ISO 8601. Naive values are read as UTC. Passed to `git log --since-as-filter`, which compares committer date and, unlike `--since`, does not stop at the first older commit. Dates before 1970-01-01 are refused, because git reads them as recent dates. |
| `max_records_per_batch` | `commits`, `file_changes` | 10000 / 1000 | At least 1. For `file_changes` it counts commits. |
| `ref` | `files` | `HEAD` | Leading `-` and control characters are rejected. |
| `include_content` | `files` | `false` | `true` or `false`. Reads blob contents as described under File contents. |
| `max_file_bytes` | `files` | 1048576 | At least 1. A blob whose listed size is larger is not read. |
| `include_paths`, `exclude_paths` | `files` | none | Comma lists of `fnmatchcase` globs on the full path. They filter the listing. |

## **Sources and References**

- Git documentation: `git-log`, `git-ls-tree`, `git-for-each-ref`, `git-cat-file`, `git-fetch`, `git-ls-remote`, `git-rev-parse`, `git-diff` (`--raw`, `--numstat`, `-z`, `--diff-merges`), `git-config` (`GIT_CONFIG_COUNT`), `git-http`, `git-ssh` options.
- Local verification: git 2.54 with `file://` repositories covering merges, renames, binary files, unicode paths, control characters in commit messages, annotated and lightweight tags, and an unborn remote HEAD.
