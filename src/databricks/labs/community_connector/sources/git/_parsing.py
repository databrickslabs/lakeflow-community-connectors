"""Parsers for ``git`` plumbing output.

Records are NUL-terminated (``-z``) and fields are separated by the ASCII unit
separator (0x1f). Commit messages can contain any text, so the message is always
the last field and is split off with a bounded ``split``. Git never writes a NUL
into a commit message, so NUL is a safe record terminator.
"""

import logging
import re
from datetime import datetime, timezone
from typing import Callable, Optional

FIELD_SEP = "\x1f"
# Fields are NUL-separated: git allows any byte but NUL in a name, so a 0x1f inside an
# identity cannot shift the fields that follow it.
COMMIT_FORMAT = "--format=%H%x00%P%x00%T%x00%an%x00%ae%x00%at%x00%cn%x00%ce%x00%ct%x00%B"
# A commit header ("\x1e" + sha, parents, committer time) starts each commit in
# the file-change output; the raw and numstat entries that follow it are
# dispatched by their first byte.
CHANGE_FORMAT = "--format=%x1e%H%x1f%P%x1f%ct"
CHANGE_ARGS = [
    "--raw",
    "--numstat",
    "-M",
    "--root",
    "--diff-merges=first-parent",
    "--no-ext-diff",
    "--no-textconv",
]

_LOGGER = logging.getLogger(__name__)
_NUMSTAT_RE = re.compile(rb"^(\d+|-)\t(\d+|-)\t(.*)$", re.DOTALL)
_TREE_RE = re.compile(rb"^(\d{6}) (\w+) ([0-9a-f]+)\s+(-|\d+)\t(.*)$", re.DOTALL)


def epoch_to_iso(value: str) -> Optional[str]:
    """Git's unix timestamps as UTC ISO 8601, or None when git printed nothing.

    Git accepts dates before year 1 and after year 9999. Those are stored as None
    rather than failing every read that reaches the commit: the row is kept, and it
    can be found with ``IS NULL``.
    """
    if value is None or value.strip() == "":
        return None
    seconds = int(value)
    try:
        return datetime.fromtimestamp(seconds, tz=timezone.utc).isoformat()
    except (OverflowError, OSError, ValueError):
        _LOGGER.warning("git timestamp %s is outside years 1 to 9999; stored as NULL", value)
        return None


def _text(raw: bytes) -> str:
    return raw.decode("utf-8", "replace")


def decode_ref_text(raw: bytes) -> str:
    """A ref name as text. Replacing invalid bytes could merge two refs into one."""
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError(
            "git returned a branch or tag name that is not valid UTF-8, which this connector "
            "cannot read; rename that ref to read the repository"
        ) from None


def _path(raw: bytes) -> str:
    # Paths are not required to be UTF-8. A literal backslash is doubled before the
    # invalid bytes are written as \xNN, so no two byte strings share one escaped
    # text, and two paths cannot collapse into one primary key.
    return raw.replace(b"\\", b"\\\\").decode("utf-8", "backslashreplace")


def parse_commit_records(raw: bytes, repo_url: str) -> list:
    # Every record is ten NUL-terminated fields. The message may be empty, so the tokens
    # are counted, not skipped when empty; only the final terminator is dropped.
    tokens = raw.split(b"\0")
    if tokens and tokens[-1].strip(b"\n") == b"":
        tokens.pop()
    if len(tokens) % 10:
        raise ValueError(f"unexpected git log output with {len(tokens)} fields")
    rows = []
    for start in range(0, len(tokens), 10):
        fields = [_text(token) for token in tokens[start : start + 10]]
        fields[0] = fields[0].lstrip("\n")
        sha, parents_raw, tree, an, ae, at, cn, ce, ct, message = fields
        message = message[:-1] if message.endswith("\n") else message
        parents = parents_raw.split()
        rows.append(
            {
                "repo_url": repo_url,
                "sha": sha,
                "parents": parents,
                "tree_sha": tree,
                "author_name": an,
                "author_email": ae,
                "author_at": epoch_to_iso(at),
                "committer_name": cn,
                "committer_email": ce,
                "committer_at": epoch_to_iso(ct),
                "subject": message.split("\n", 1)[0],
                "message": message,
                "is_merge": len(parents) > 1,
            }
        )
    return rows


def parse_change_records(raw: bytes, repo_url: str) -> tuple:
    """Return ``(commit_count, file_change_rows)`` for a page of commits.

    Token stream per commit: a header, then raw entries (``:modes sha sha STATUS``
    followed by one or two path tokens), then numstat entries (``added TAB deleted
    TAB path``, or an empty path followed by the old and new paths for renames).
    Path tokens are consumed by count, so a path that looks like a header cannot
    be misread.
    """
    tokens = raw.split(b"\0")
    groups = []  # (sha, committer_at, {new_path: row})
    i = 0
    while i < len(tokens):
        token = tokens[i].lstrip(b"\n")
        if not token:
            i += 1
            continue
        if token.startswith(b"\x1e"):
            fields = _text(token[1:]).split(FIELD_SEP)
            if len(fields) != 3:
                raise ValueError("unexpected git log commit header")
            groups.append((fields[0], epoch_to_iso(fields[2]), {}))
            i += 1
            continue
        if not groups:
            raise ValueError("git change output began before a commit header")
        rows = groups[-1][2]
        if token.startswith(b":"):
            status = token.split(b" ")[-1].decode("ascii")
            if status[:1] in ("R", "C"):
                old_path, new_path = _path(tokens[i + 1]), _path(tokens[i + 2])
                i += 3
            else:
                old_path, new_path = None, _path(tokens[i + 1])
                i += 2
            if new_path in rows:
                raise ValueError(f"git change output lists {new_path!r} more than once")
            rows[new_path] = {
                "old_path": old_path,
                "change_type": status[:1],
                "path": new_path,
                "additions": None,
                "deletions": None,
                "is_binary": False,
            }
            continue
        match = _NUMSTAT_RE.match(token)
        if match is None:
            raise ValueError(f"unexpected token in git change output: {token[:80]!r}")
        added, deleted, path = match.groups()
        if path == b"":
            new_path = _path(tokens[i + 2])
            i += 3
        else:
            new_path = _path(path)
            i += 1
        row = rows.get(new_path)
        if row is None:
            raise ValueError(f"numstat entry {new_path!r} has no matching raw entry")
        row["is_binary"] = added == b"-"
        row["additions"] = None if added == b"-" else int(added)
        row["deletions"] = None if deleted == b"-" else int(deleted)

    commit_count = len(groups)
    rows = []
    for sha, committed_at, by_path in groups:
        for row in by_path.values():
            rows.append({"repo_url": repo_url, "sha": sha, "committer_at": committed_at, **row})
    return commit_count, rows


def parse_ref_records(raw: bytes, peel: Callable[[str], Optional[tuple]]) -> list:
    """Parse ``for-each-ref`` output with the 9 fields written by ``GitRepo.for_each_ref``.

    ``peel(refname)`` returns ``(sha, type)`` of the non-tag object. It is only
    needed for nested annotated tags, which ``%(*objectname)`` does not reach.
    """
    parts = raw.split(b"\0")
    refs = []
    for start in range(0, len(parts) - 8, 9):
        fields = [_text(part) for part in parts[start : start + 9]]
        # for-each-ref ends each record with a newline, so the next refname is prefixed by one.
        fields[0] = decode_ref_text(parts[start].lstrip(b"\n"))
        refname, objectname, objecttype, peeled, peeled_type = fields[:5]
        tagger_name, tagger_email, tagger_date, contents = fields[5:9]
        is_branch = refname.startswith("refs/heads/")
        if peeled_type == "tag":
            peeled, peeled_type = peel(refname) or ("", "")
        if objecttype == "commit":
            commit_sha = objectname
        elif peeled_type == "commit":
            commit_sha = peeled
        else:
            commit_sha = None
        refs.append(
            {
                "ref_name": refname,
                "ref_type": "branch" if is_branch else "tag",
                "target_sha": objectname,
                "target_type": objecttype,
                "is_annotated": objecttype == "tag",
                "peeled_sha": peeled or None,
                "commit_sha": commit_sha,
                "tagger_name": tagger_name or None,
                "tagger_email": tagger_email or None,
                "tagger_at": epoch_to_iso(tagger_date),
                "message": contents if objecttype == "tag" else None,
            }
        )
    return refs


def parse_tree_entry(entry: bytes, repo_url: str, ref: str, commit_sha: str) -> dict:
    match = _TREE_RE.match(entry)
    if match is None:
        raise ValueError(f"unexpected ls-tree entry: {entry[:80]!r}")
    mode, object_type, blob_sha, size, path = match.groups()
    return {
        "repo_url": repo_url,
        "ref": ref,
        "commit_sha": commit_sha,
        "path": _path(path),
        "mode": mode.decode("ascii"),
        "object_type": object_type.decode("ascii"),
        "blob_sha": blob_sha.decode("ascii"),
        "size": None if size == b"-" else int(size),
    }
