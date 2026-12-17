"""Lakeflow community connector for any git repository reached over the git protocol.

Works with any host that speaks git (https, ssh, git, file). It runs the ``git``
CLI on bare mirrors of the repository, so it does not depend on a hosting API.
"""

import fnmatch
import hashlib
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Iterator, Optional

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.git._git_cli import (
    _MIRRORS,
    KIND_FULL,
    KIND_REFS,
    KIND_SNAPSHOT,
    KIND_TREELESS,
    GitAuth,
    GitRepo,
    base_endpoint_of,
    describe_endpoint,
    endpoint_of,
    is_local_repo,
    parse_bool_option,
    same_endpoint,
    tip_digest,
    validate_repo_url,
)
from databricks.labs.community_connector.sources.git._parsing import (
    CHANGE_ARGS,
    CHANGE_FORMAT,
    COMMIT_FORMAT,
    parse_change_records,
    parse_commit_records,
    parse_tree_entry,
)
from databricks.labs.community_connector.sources.git._schemas import (
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

HISTORY_TABLES = ("commits", "file_changes")
DEFAULT_COMMIT_BATCH = 10000
DEFAULT_FILE_CHANGE_BATCH = 1000
DEFAULT_MAX_FILE_BYTES = 1 << 20
# Git's own binary test looks at the first 8000 bytes; this probe is the same idea.
_BINARY_PROBE_BYTES = 8192
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_BRANCH_PREFIX = "refs/heads/"
_TAG_PREFIX = "refs/tags/"
_LOGGER = logging.getLogger(__name__)

# Content columns. They stay null unless include_content is set.
_NO_CONTENT = {
    "content": None,
    "content_sha256": None,
    "is_binary": None,
    "content_is_lossy": None,
    "content_skipped_reason": None,
}


@dataclass(frozen=True)
class _Options:
    repo_url: str
    branches: Optional[tuple] = None  # None means every branch
    include_tags: bool = True
    since: Optional[str] = None
    batch: int = DEFAULT_COMMIT_BATCH
    ref: str = "HEAD"
    include_content: bool = False
    max_file_bytes: int = DEFAULT_MAX_FILE_BYTES
    include_paths: Optional[tuple] = None  # fnmatch globs on the path; None keeps every path
    exclude_paths: Optional[tuple] = None


def _check_table(table_name: str) -> None:
    if table_name not in TABLE_SCHEMAS:
        raise ValueError(
            f"Unknown table '{table_name}'. Supported tables: {', '.join(TABLE_SCHEMAS)}"
        )


def _parse_positive(table_options: dict, name: str, default: int) -> int:
    raw = str(table_options.get(name) or "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"table option '{name}' must be a whole number, got {raw!r}") from None
    if value < 1:
        raise ValueError(f"table option '{name}' must be at least 1, got {raw!r}")
    return value


def _parse_since(raw: Optional[str]) -> Optional[str]:
    text = (raw or "").strip()
    if not text:
        return None
    candidate = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        value = datetime.fromisoformat(candidate)
    except ValueError:
        raise ValueError(
            f"table option 'since' must be an ISO 8601 date or timestamp, got {raw!r}"
        ) from None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)  # naive values are read as UTC
    if value < _EPOCH:
        # git's date parser reads years before 1970 as recent dates, so the walk would
        # silently skip most of the history.
        raise ValueError(
            f"table option 'since' must be on or after 1970-01-01, got {raw!r}"
        )
    return value.isoformat()


def _parse_ref(raw: Optional[str]) -> str:
    ref = (raw or "").strip() or "HEAD"
    if ref.startswith("-") or any(ch.isspace() or ord(ch) < 0x20 for ch in ref):
        raise ValueError(f"table option 'ref' must be a branch, tag or commit name, got {raw!r}")
    return ref


def _parse_globs(raw: Optional[str], name: str) -> Optional[tuple]:
    if raw is None or not raw.strip():
        return None
    patterns = tuple(part.strip() for part in raw.split(",") if part.strip())
    if not patterns:
        raise ValueError(f"table option '{name}' must list at least one path pattern")
    return patterns


def _parse_options(table_name: str, table_options: dict) -> _Options:
    repo_url = validate_repo_url(table_options.get("repo_url") or "")
    if table_name == "files":
        return _Options(
            repo_url=repo_url,
            ref=_parse_ref(table_options.get("ref")),
            include_content=parse_bool_option(
                table_options.get("include_content"), "include_content", default=False
            ),
            max_file_bytes=_parse_positive(table_options, "max_file_bytes", DEFAULT_MAX_FILE_BYTES),
            include_paths=_parse_globs(table_options.get("include_paths"), "include_paths"),
            exclude_paths=_parse_globs(table_options.get("exclude_paths"), "exclude_paths"),
        )
    if table_name not in HISTORY_TABLES:
        return _Options(repo_url=repo_url)

    raw_branches = (table_options.get("branches") or "").strip()
    branches = None
    if raw_branches:
        branches = tuple(part.strip() for part in raw_branches.split(",") if part.strip())
        if not branches:
            raise ValueError("table option 'branches' must list at least one branch name or glob")
    default_batch = DEFAULT_COMMIT_BATCH if table_name == "commits" else DEFAULT_FILE_CHANGE_BATCH
    return _Options(
        repo_url=repo_url,
        branches=branches,
        include_tags=parse_bool_option(
            table_options.get("include_tags"), "include_tags", default=True
        ),
        since=_parse_since(table_options.get("since")),
        batch=_parse_positive(table_options, "max_records_per_batch", default_batch),
    )


def _select_refs(refs: list, options: _Options) -> list:
    """The branches and tags the options select. The walk and the no-op check both use it."""
    selected = []
    for ref in refs:
        if ref["ref_type"] == "branch":
            short_name = ref["ref_name"][len(_BRANCH_PREFIX) :]
            if options.branches is not None and not any(
                fnmatch.fnmatchcase(short_name, pattern) for pattern in options.branches
            ):
                continue
        elif not options.include_tags:
            continue
        selected.append(ref)
    return selected


def _select_tips(refs: list, options: _Options) -> dict:
    """Commit tips to walk, keyed by ref name. Refs that do not name a commit are skipped."""
    return {
        ref["ref_name"]: ref["commit_sha"]
        for ref in _select_refs(refs, options)
        if ref["commit_sha"] is not None
    }


def _mirror_for(repo_url: str, auth: GitAuth, need_full: bool) -> GitRepo:
    """The mirror to read from. A full mirror this process already holds serves the rest too."""
    if not need_full:
        full = _MIRRORS.peek(repo_url, auth, KIND_FULL)
        if full is not None:
            return full
    return _MIRRORS.get(repo_url, auth, KIND_FULL if need_full else KIND_TREELESS)


class GitLakeflowConnect(LakeflowConnect):
    """Reads commits, file changes, refs, tags and file listings from a git repository.

    Commit history is incremental. The offset pins the commit tips being walked
    and how many commits of that walk were already emitted, and the tips that
    were fully read are kept as the exclusion set for the next walk.
    """

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self._auth = GitAuth.from_options(options)
        # Credentials are sent only to this endpoint, so a table cannot name another host.
        self._base_endpoint = _base_endpoint_option(options, self._auth)
        # Read from the connection options only. A table option of the same name must not
        # enable local repositories (see _check_local_repo).
        self._allow_local_repos = parse_bool_option(
            options.get("allow_local_repos"), "allow_local_repos", default=False
        )
        # The mirrors this instance has used. The mirrors are shared by every instance in
        # the process (see _MIRRORS), so instances do not clone the same repository twice.
        self._repos: dict[str, GitRepo] = {}

    def _check_repo_endpoint(self, repo_url: str) -> None:
        if self._base_endpoint is None or same_endpoint(
            repo_url, self._base_endpoint, self._auth.auth_type
        ):
            return
        raise ValueError(
            "table option 'repo_url' must match base_url when auth_type is set (same origin "
            "for https_token, same host and port for ssh_key), because credentials are sent "
            f"only to base_url. This table is on {describe_endpoint(endpoint_of(repo_url))}, "
            f"and base_url is on {describe_endpoint(self._base_endpoint)}."
        )

    def _check_local_repo(self, repo_url: str) -> None:
        # The message names the endpoint's kind, not the URL, so no path or credential is echoed.
        if self._allow_local_repos or not is_local_repo(repo_url):
            return
        raise ValueError(
            "table option 'repo_url' names a repository on this machine (a file:// URL or a "
            "loopback host), which is refused by default. To read it, set the connection "
            "option 'allow_local_repos' to 'true'. A table option cannot enable it."
        )

    def _use(self, repo: GitRepo) -> GitRepo:
        self._repos[f"{repo.kind}:{repo.url}"] = repo
        return repo

    def list_tables(self) -> list[str]:
        return list(TABLE_SCHEMAS)

    def batch_read_follows_offsets(self, table_name: str, table_options: dict[str, str]) -> bool:
        # A batch read of a history table must return all of it, not just the first page.
        return table_name in HISTORY_TABLES

    def get_table_schema(self, table_name: str, table_options: dict[str, str]):
        _check_table(table_name)
        return TABLE_SCHEMAS[table_name]

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        _check_table(table_name)
        return dict(TABLE_METADATA[table_name])

    def read_table(self, table_name: str, start_offset: dict, table_options: dict[str, str]):
        _check_table(table_name)
        options = _parse_options(table_name, table_options)
        self._check_repo_endpoint(options.repo_url)
        self._check_local_repo(options.repo_url)
        start = dict(start_offset or {})
        if table_name in HISTORY_TABLES:
            return self._read_history(table_name, start, options)
        if table_name == "refs":
            # ls-remote alone answers this table, so nothing is cloned or fetched.
            refs_repo = self._use(_MIRRORS.get(options.repo_url, self._auth, KIND_REFS))
            refs, _, _ = refs_repo.remote_refs()
            return iter(_ref_rows(options.repo_url, refs)), {}
        if table_name == "tags":
            repo = self._use(_mirror_for(options.repo_url, self._auth, need_full=False))
            repo.ensure_fetched()
            return iter(_tag_rows(repo.url, repo.local_refs())), {}
        return _files_rows(options, self._auth), {}

    # ------------------------------------------------------------------
    # commit history
    # ------------------------------------------------------------------

    def _read_history(self, table_name: str, start: dict, options: _Options):
        repo = self._use(
            _mirror_for(options.repo_url, self._auth, need_full=table_name == "file_changes")
        )
        selection = _history_selection(options)
        if start.get("selection") != selection:
            # The selection changed (since, branches or include_tags). Commits that the old
            # selection skipped are already marked as walked, so the walk starts over. The
            # cdc upsert on the primary key absorbs the rows that come again.
            start = {}
        pinned = start.get("target")
        if pinned is None:
            # The first call of a trigger always asks the remote. Unchanged tips end the read
            # here, with no fetch and no walk.
            remote = repo.remote_refs()
            selected = tip_digest(_select_refs(remote[0], options))
            if start.get("tips_digest") == selected:
                return iter(()), _history_offset(
                    selection, dict(start.get("completed") or {}), selected
                )
            repo.ensure_fetched(remote=remote)
        elif not _pinned_walk_is_local(repo, start):
            repo.ensure_fetched(force=True)

        refs = repo.local_refs()
        completed = dict(start.get("completed") or {})
        live = _select_tips(refs, options)
        mirror_digest = tip_digest(_select_refs(refs, options))
        if pinned is None:
            # Once the tips are fully read, return the same offset so the trigger ends.
            if live == completed:
                return iter(()), _history_offset(selection, completed, mirror_digest)
            target, exclude, skip, digest = _restart_walk(repo, completed, live, mirror_digest)
        else:
            target = dict(pinned)
            exclude = list(start.get("exclude") or [])
            skip = int(start.get("skip") or 0)
            digest = start.get("tips_digest") or mirror_digest
            present = repo.present_objects(set(target.values()) | set(exclude))
            if not set(target.values()) <= present:
                # The pinned tips were force-pushed away and are gone from the mirror.
                _LOGGER.warning("pinned tips for %s are gone; restarting the walk", repo.url)
                target, exclude, skip, digest = _restart_walk(
                    repo, completed, live, mirror_digest
                )
            else:
                kept = [sha for sha in exclude if sha in present]
                if len(kept) != len(exclude):
                    exclude, skip = kept, 0

        shas = sorted(set(target.values()))
        if not shas:
            # No selected ref reaches a commit (a branch was deleted, say). The exclusions the
            # offset holds are commits already read, so they are kept for when refs return.
            return iter(()), _history_offset(selection, completed, digest)

        extra = [CHANGE_FORMAT, *CHANGE_ARGS] if table_name == "file_changes" else [COMMIT_FORMAT]
        if options.since:
            # --since stops the walk at the first older commit, which hides in-range commits
            # behind a skewed date. The filter form reads the whole range.
            extra.append(f"--since-as-filter={options.since}")
        raw = repo.log(extra, shas, exclude, skip, options.batch)
        if table_name == "commits":
            rows = parse_commit_records(raw, repo.url)
            count = len(rows)
        else:
            count, rows = parse_change_records(raw, repo.url)

        if count < options.batch:
            return iter(rows), _history_offset(selection, target, digest)
        # ``completed`` travels with the walk so a restart after a force push still
        # excludes what was already ingested.
        return iter(rows), _history_offset(
            selection,
            completed,
            digest,
            target=target,
            exclude=exclude,
            skip=skip + count,
        )


def _history_offset(selection: dict, completed: dict, digest: str, **walk) -> dict:
    """The offset a history read returns. Every shape carries the selection, or the walk restarts."""
    return {"completed": completed, "tips_digest": digest, "selection": selection, **walk}


def _history_selection(options: _Options) -> dict:
    """The commits a history walk selects, in the JSON form an offset stores.

    Any option that changes which commits a walk emits must be listed here. Otherwise
    changing it does not restart the walk, and commits the old setting skipped are lost.
    """
    return {
        "repo_url": options.repo_url,
        "since": options.since,
        "branches": sorted(options.branches) if options.branches is not None else None,
        "include_tags": options.include_tags,
    }


def _restart_walk(repo: GitRepo, completed: dict, live: dict, mirror_digest: str) -> tuple:
    """A walk from the live tips that excludes what the completed tips reach."""
    return live, sorted(repo.present_objects(completed.values())), 0, mirror_digest


def _base_endpoint_option(options: dict, auth: GitAuth) -> Optional[tuple]:
    """The base_url endpoint when credentials are configured, else None (any URL is allowed)."""
    if auth.auth_type == "none":
        return None
    raw = (options.get("base_url") or "").strip()
    if not raw:
        raise ValueError(
            "'base_url' is required when auth_type is set: it names the host that receives "
            "the credentials"
        )
    return base_endpoint_of(raw, auth.auth_type)


def _pinned_walk_is_local(repo: GitRepo, start: dict) -> bool:
    """True when a pinned history page can be read from the mirror without a fetch.

    Pages of one walk read the same pinned tips, so only the first page of a walk in
    a new process needs the fetch that brings those objects into the mirror.
    """
    if not start.get("target"):
        return False
    needed = set(start["target"].values()) | set(start.get("exclude") or [])
    return needed <= repo.present_objects(needed)


def _ref_rows(repo_url: str, refs: list) -> list:
    return [
        {
            "repo_url": repo_url,
            "ref_name": ref["ref_name"],
            "ref_type": ref["ref_type"],
            "target_sha": ref["target_sha"],
            "peeled_sha": ref["peeled_sha"],
        }
        for ref in refs
    ]


def _tag_rows(repo_url: str, refs: list) -> list:
    return [
        {
            "repo_url": repo_url,
            "tag_name": ref["ref_name"][len(_TAG_PREFIX) :],
            "is_annotated": ref["is_annotated"],
            "target_sha": ref["target_sha"],
            "target_type": ref["target_type"],
            "peeled_sha": ref["peeled_sha"],
            "tagger_name": ref["tagger_name"],
            "tagger_email": ref["tagger_email"],
            "tagger_at": ref["tagger_at"],
            "message": ref["message"],
        }
        for ref in refs
        if ref["ref_type"] == "tag"
    ]


# ----------------------------------------------------------------------
# files
# ----------------------------------------------------------------------


def _files_commit(options: _Options, auth: GitAuth) -> tuple:
    """``(mirror, commit)`` holding the tree of ``options.ref``, fetching only what is missing.

    The remote is asked first. A branch, tag or HEAD is then read from a full mirror that
    already has the commit, or fetched with depth 1. Any other revision (a commit sha, for
    one) is resolved in a full mirror.
    """
    remote = _MIRRORS.get(options.repo_url, auth, KIND_REFS).resolve_remote_ref(options.ref)
    if remote is None:
        full = _MIRRORS.get(options.repo_url, auth, KIND_FULL)
        full.ensure_fetched()
        return full, full.resolve_commit(options.ref)
    remote_name, remote_sha = remote
    full = _MIRRORS.peek(options.repo_url, auth, KIND_FULL)
    if full is not None and full.has_commit(remote_sha):
        return full, remote_sha
    snapshot = _MIRRORS.get(options.repo_url, auth, KIND_SNAPSHOT)
    return snapshot, snapshot.fetch_snapshot(remote_name, remote_sha)


def _files_rows(options: _Options, auth: GitAuth) -> Iterator[dict]:
    """Resolve the ref now, so a bad ref fails at read time, and stream the rows lazily."""
    repo, commit = _files_commit(options, auth)
    return _file_rows(repo, commit, options)


def _file_rows(repo: GitRepo, commit: str, options: _Options) -> Iterator[dict]:
    rows = (
        parse_tree_entry(entry, repo.url, options.ref, commit)
        for entry in repo.stream_tree(commit)
        if entry
    )
    rows = (row for row in rows if _path_selected(row["path"], options))
    if not options.include_content:
        for row in rows:
            yield {**row, **_NO_CONTENT}
        return
    # One cat-file process serves every blob of the listing.
    with repo.blob_reader() as read:
        for row in rows:
            yield {**row, **_content_fields(row, options, read)}


def _path_selected(path: str, options: _Options) -> bool:
    if options.include_paths is not None and not any(
        fnmatch.fnmatchcase(path, pattern) for pattern in options.include_paths
    ):
        return False
    return not (
        options.exclude_paths is not None
        and any(fnmatch.fnmatchcase(path, pattern) for pattern in options.exclude_paths)
    )


def _content_fields(row: dict, options: _Options, read: Callable[[str], bytes]) -> dict:
    fields = dict(_NO_CONTENT)
    if row["object_type"] != "blob":
        fields["content_skipped_reason"] = "not_a_blob"
    elif row["size"] is None or row["size"] > options.max_file_bytes:
        # The listing already gives the size, so an oversized blob is never requested.
        fields["content_skipped_reason"] = "too_large"
    else:
        data = read(row["blob_sha"])
        fields["content_sha256"] = hashlib.sha256(data).hexdigest()
        if b"\0" in data[:_BINARY_PROBE_BYTES]:
            fields["is_binary"] = True
            fields["content_skipped_reason"] = "binary"
        else:
            fields["is_binary"] = False
            try:
                fields["content"] = data.decode("utf-8")
                fields["content_is_lossy"] = False
            except UnicodeDecodeError:
                fields["content"] = data.decode("utf-8", "replace")
                fields["content_is_lossy"] = True
    return fields
