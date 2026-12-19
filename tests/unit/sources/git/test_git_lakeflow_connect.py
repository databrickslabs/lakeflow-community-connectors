"""Tests for the git connector.

The generic harness (``LakeflowConnectTests``) runs against a local fixture
repository reached through a ``file://`` URL. The HTTP simulator does not apply
here: the connector shells out to git, so every test builds its repositories
with the git CLI in temporary directories and needs no network or credentials.
"""

import base64
import hashlib
import importlib
import json
import os
import pickle
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from databricks.labs.community_connector.sources.git import _git_cli
from databricks.labs.community_connector.sources.git._git_cli import (
    KIND_FULL,
    KIND_REFS,
    KIND_SNAPSHOT,
    KIND_TREELESS,
    GitAuth,
    GitCommandError,
    GitRepo,
    LOCAL_REPOS_TEST_ENV,
    base_endpoint_of,
    clean_error_text,
    endpoint_of,
    is_local_repo,
    parse_ls_remote,
    resolve_endpoint,
    local_repos_allowed,
    same_endpoint,
    validate_repo_url,
)
from databricks.labs.community_connector.sources.git._parsing import (
    _path,
    epoch_to_iso,
    parse_change_records,
)
from databricks.labs.community_connector.sources.git.git import GitLakeflowConnect
from tests.unit.sources.test_suite import LakeflowConnectTests

_GIT_ENV = {
    "GIT_CONFIG_GLOBAL": os.devnull,
    "GIT_CONFIG_NOSYSTEM": "1",
    "GIT_CONFIG_COUNT": "3",
    "GIT_CONFIG_KEY_0": "core.hooksPath",
    "GIT_CONFIG_VALUE_0": os.devnull,
    "GIT_CONFIG_KEY_1": "commit.gpgsign",
    "GIT_CONFIG_VALUE_1": "false",
    "GIT_CONFIG_KEY_2": "tag.gpgsign",
    "GIT_CONFIG_VALUE_2": "false",
    "GIT_AUTHOR_NAME": "Test Author",
    "GIT_AUTHOR_EMAIL": "author@example.com",
    "GIT_COMMITTER_NAME": "Test Committer",
    "GIT_COMMITTER_EMAIL": "committer@example.com",
}
_clock = [1_700_000_000]


def _git(repo: Path, *args: str, env: dict | None = None) -> str:
    proc = subprocess.run(
        ["git", *args],
        cwd=repo,
        env={**os.environ, **_GIT_ENV, **(env or {})},
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def _init_repo(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    _git(path, "init", "-q", "-b", "main")
    # A partial clone of a file:// source needs the source to serve filtered fetches.
    _git(path, "config", "uploadpack.allowFilter", "true")
    return path


def _commit(repo: Path, message: str, *, files=None, delete=(), when=None) -> str:
    for rel, data in (files or {}).items():
        target = repo / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data.encode("utf-8") if isinstance(data, str) else data)
    for rel in delete:
        os.remove(repo / rel)
    if when is None:
        _clock[0] += 60
        when = _clock[0]
    _git(repo, "add", "-A")
    _git(
        repo,
        "commit",
        "-q",
        "--allow-empty",
        "-m",
        message,
        env={"GIT_AUTHOR_DATE": f"@{when} +0000", "GIT_COMMITTER_DATE": f"@{when} +0000"},
    )
    return _git(repo, "rev-parse", "HEAD")


def _url(repo: Path) -> str:
    return f"file://{repo}"


@pytest.fixture(autouse=True)
def _local_repos_switch(monkeypatch):
    # The file:// fixtures are local repositories, which the connector refuses unless the
    # test-only switch is set. Tests of the refusal clear it with monkeypatch.delenv.
    monkeypatch.setenv(LOCAL_REPOS_TEST_ENV, "1")


def _local_connector() -> GitLakeflowConnect:
    """A connector for the local file:// fixtures; the module's autouse fixture sets the switch."""
    return GitLakeflowConnect({})


def _drain(connector, table, options, start=None, max_calls=500):
    """Call read_table until the offset stops changing, the way a trigger does."""
    offset = start if start is not None else {}
    records = []
    for _ in range(max_calls):
        iterator, new_offset = connector.read_table(table, offset, options)
        records.extend(iterator)
        if new_offset == offset:
            return records, new_offset
        offset = new_offset
    raise AssertionError(f"read_table('{table}') did not converge in {max_calls} calls")


def _mirror_dir(repo_url: str, auth: GitAuth = GitAuth(), kind: str = KIND_TREELESS) -> Path:
    """The mirror that commit reads use, unless another kind is named."""
    return GitRepo(repo_url, auth, kind)._mirror  # pylint: disable=protected-access


def _build_fixture_repo(root: Path) -> Path:
    """A repository with a merge, a rename, a binary file, a unicode path, a tricky
    message, an annotated tag, a lightweight tag and a second branch."""
    repo = _init_repo(root / "fixture")
    _commit(repo, "initial", files={"a.txt": "one\n"})
    _commit(
        repo,
        "Add unicode dir\n\nBody line with é and a \x1f unit separator.\n",
        files={"dïr/cödé.txt": "two\n", "b.txt": "bee\n"},
    )
    _commit(repo, "Edit a", files={"a.txt": "one\ntwo\n"})
    _commit(repo, "Rename b", files={"dir/renamed.txt": "bee\n"}, delete=["b.txt"])
    _commit(repo, "Binary", files={"bin.dat": b"\x00\x01\x02binary"})
    _git(repo, "tag", "lw")  # lightweight, on the current commit
    _git(repo, "checkout", "-q", "-b", "feature")
    _commit(repo, "Feature work", files={"feat.txt": "feature\n"})
    _git(repo, "checkout", "-q", "main")
    _commit(repo, "Main work", files={"main.txt": "main\n"})
    _git(repo, "merge", "-q", "--no-ff", "-m", "Merge feature", "feature")
    _git(repo, "tag", "-a", "v1", "-m", "Release v1")
    return repo


class TestGitConnector(LakeflowConnectTests):
    connector_class = GitLakeflowConnect
    # The fixture repository is a file:// URL, which the module's test switch allows.
    replay_config: dict = {}
    sample_records = 50

    @classmethod
    def setup_class(cls):
        cls._tmp = Path(tempfile.mkdtemp(prefix="git-connector-harness-"))
        url = _url(_build_fixture_repo(cls._tmp))
        cls.table_configs = {
            "commits": {"repo_url": url, "max_records_per_batch": "3"},
            "file_changes": {"repo_url": url, "max_records_per_batch": "2"},
            "refs": {"repo_url": url},
            "tags": {"repo_url": url},
            "files": {"repo_url": url},
        }
        super().setup_class()

    @classmethod
    def teardown_class(cls):
        super().teardown_class()
        shutil.rmtree(cls._tmp, ignore_errors=True)


# ----------------------------------------------------------------------
# Commit history: offsets and convergence
# ----------------------------------------------------------------------


def test_initial_read_emits_each_commit_once(tmp_path):
    repo = _init_repo(tmp_path / "r")
    shas = [_commit(repo, f"c{i}", files={f"f{i}.txt": "x"}) for i in range(5)]
    options = {"repo_url": _url(repo), "max_records_per_batch": "2"}

    records, offset = _drain(_local_connector(), "commits", options)

    emitted = [r["sha"] for r in records]
    assert sorted(emitted) == sorted(shas)
    assert len(emitted) == len(set(emitted))
    json.dumps(offset)  # checkpoint must be JSON-serialisable


def test_second_read_without_changes_is_empty_and_keeps_offset(tmp_path):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c1", files={"a": "1"})
    options = {"repo_url": _url(repo)}
    _, offset = _drain(_local_connector(), "commits", options)

    records, same = _drain(_local_connector(), "commits", options, start=offset)

    assert not records
    assert same == offset


def test_second_read_emits_only_new_commits(tmp_path):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c1", files={"a": "1"})
    options = {"repo_url": _url(repo), "max_records_per_batch": "1"}
    _, offset = _drain(_local_connector(), "commits", options)
    new_sha = _commit(repo, "c2", files={"b": "2"})

    records, _ = _drain(_local_connector(), "commits", options, start=offset)

    assert [r["sha"] for r in records] == [new_sha]


def test_force_push_emits_rewritten_history_without_loss(tmp_path):
    repo = _init_repo(tmp_path / "r")
    c1 = _commit(repo, "c1", files={"a": "1"})
    _commit(repo, "c2", files={"b": "2"})
    options = {"repo_url": _url(repo)}
    first_records, offset = _drain(_local_connector(), "commits", options)
    assert len(first_records) == 2

    _git(repo, "reset", "-q", "--hard", c1)
    rewritten = _commit(repo, "d1 after force push", files={"d": "4"})

    # Same process: the old tip object is still in the mirror.
    records, _ = _drain(_local_connector(), "commits", options, start=offset)
    assert [r["sha"] for r in records] == [rewritten]


def test_force_push_with_fresh_mirror_does_not_lose_rewritten_history(tmp_path):
    repo = _init_repo(tmp_path / "r")
    c1 = _commit(repo, "c1", files={"a": "1"})
    _commit(repo, "c2", files={"b": "2"})
    options = {"repo_url": _url(repo), "max_records_per_batch": "1"}
    _, offset = _drain(_local_connector(), "commits", options)

    _git(repo, "reset", "-q", "--hard", c1)
    rewritten = _commit(repo, "d1", files={"d": "4"})
    _git(repo, "commit", "-q", "--allow-empty", "-m", "d2", env={})
    d2 = _git(repo, "rev-parse", "HEAD")
    # A new process starts with no mirror, so the old tips are unavailable.
    shutil.rmtree(_mirror_dir(_url(repo)))

    records, _ = _drain(_local_connector(), "commits", options, start=offset)

    emitted = {r["sha"] for r in records}
    assert {rewritten, d2, c1} <= emitted


def test_interrupted_batch_resumes_without_duplicates_across_triggers(tmp_path):
    repo = _init_repo(tmp_path / "r")
    shas = [_commit(repo, f"c{i}", files={f"f{i}": "x"}) for i in range(7)]
    options = {"repo_url": _url(repo), "max_records_per_batch": "2"}

    emitted = []
    offset = {}
    # Each trigger uses a new connector instance, as the framework does.
    for _ in range(3):
        iterator, offset = _local_connector().read_table("commits", offset, options)
        emitted.extend(r["sha"] for r in iterator)
    records, _ = _drain(_local_connector(), "commits", options, start=offset)
    emitted.extend(r["sha"] for r in records)

    assert sorted(emitted) == sorted(shas)
    assert len(emitted) == len(set(emitted))


def test_merge_commit_is_flagged_with_two_parents(tmp_path):
    repo = _build_fixture_repo(tmp_path)
    options = {"repo_url": _url(repo)}

    records, _ = _drain(_local_connector(), "commits", options)

    merges = [r for r in records if r["is_merge"]]
    assert len(merges) == 1
    assert merges[0]["subject"] == "Merge feature"
    assert len(merges[0]["parents"]) == 2


def test_since_limits_commits_by_committer_date(tmp_path):
    repo = _init_repo(tmp_path / "r")
    old = _commit(repo, "old", files={"a": "1"}, when=1_577_836_800)  # 2020-01-01
    new = _commit(repo, "new", files={"b": "2"}, when=1_735_689_600)  # 2025-01-01
    options = {"repo_url": _url(repo), "since": "2024-01-01"}

    records, _ = _drain(_local_connector(), "commits", options)

    assert [r["sha"] for r in records] == [new]
    assert old not in {r["sha"] for r in records}


def test_commit_row_fields_are_utc_and_escaped_text(tmp_path):
    repo = _build_fixture_repo(tmp_path)
    options = {"repo_url": _url(repo)}

    records, _ = _drain(_local_connector(), "commits", options)

    tricky = [r for r in records if r["subject"] == "Add unicode dir"]
    assert len(tricky) == 1
    assert tricky[0]["message"].startswith("Add unicode dir\n\nBody line with é")
    assert "\x1f" in tricky[0]["message"]
    assert tricky[0]["committer_at"].endswith("+00:00")
    assert tricky[0]["author_name"] == "Test Author"


# ----------------------------------------------------------------------
# File changes
# ----------------------------------------------------------------------


def test_file_changes_report_rename_binary_and_unicode_paths(tmp_path):
    repo = _build_fixture_repo(tmp_path)
    options = {"repo_url": _url(repo), "max_records_per_batch": "2"}

    records, _ = _drain(_local_connector(), "file_changes", options)

    by_path = {(r["sha"], r["path"]): r for r in records}
    rename = [r for r in records if r["change_type"] == "R"]
    assert len(rename) == 1
    assert rename[0]["old_path"] == "b.txt"
    assert rename[0]["path"] == "dir/renamed.txt"

    binary = [r for r in records if r["path"] == "bin.dat"]
    assert len(binary) == 1
    assert binary[0]["additions"] is None
    assert binary[0]["deletions"] is None
    assert binary[0]["is_binary"] is True

    unicode_row = [r for r in records if r["path"] == "dïr/cödé.txt"]
    assert len(unicode_row) == 1
    assert unicode_row[0]["additions"] == 1
    assert unicode_row[0]["change_type"] == "A"
    assert len(by_path) == len(records)


def test_merge_file_changes_are_relative_to_first_parent(tmp_path):
    repo = _build_fixture_repo(tmp_path)
    options = {"repo_url": _url(repo)}

    records, _ = _drain(_local_connector(), "file_changes", options)

    merge_sha = _git(repo, "rev-parse", "main")
    merge_rows = [r for r in records if r["sha"] == merge_sha]
    assert [r["path"] for r in merge_rows] == ["feat.txt"]


def test_file_changes_converge_when_batched_by_commit(tmp_path):
    repo = _build_fixture_repo(tmp_path)
    options = {"repo_url": _url(repo), "max_records_per_batch": "1"}

    records, _ = _drain(_local_connector(), "file_changes", options)
    all_rows, _ = _drain(_local_connector(), "file_changes", {"repo_url": _url(repo)})

    assert sorted((r["sha"], r["path"]) for r in records) == sorted(
        (r["sha"], r["path"]) for r in all_rows
    )


# ----------------------------------------------------------------------
# Refs, tags and file snapshots
# ----------------------------------------------------------------------


def test_refs_list_branches_and_tags_with_peeled_targets(tmp_path):
    repo = _build_fixture_repo(tmp_path)

    records, _ = _local_connector().read_table("refs", {}, {"repo_url": _url(repo)})
    refs = {r["ref_name"]: r for r in records}

    assert refs["refs/heads/main"]["ref_type"] == "branch"
    assert refs["refs/heads/feature"]["ref_type"] == "branch"
    assert refs["refs/tags/lw"]["ref_type"] == "tag"
    assert refs["refs/tags/lw"]["peeled_sha"] is None
    annotated = refs["refs/tags/v1"]
    assert annotated["target_sha"] != annotated["peeled_sha"]
    assert annotated["peeled_sha"] == _git(repo, "rev-parse", "main")


def test_tags_distinguish_annotated_from_lightweight(tmp_path):
    repo = _build_fixture_repo(tmp_path)

    records, _ = _local_connector().read_table("tags", {}, {"repo_url": _url(repo)})
    tags = {r["tag_name"]: r for r in records}

    assert set(tags) == {"v1", "lw"}
    assert tags["v1"]["is_annotated"] is True
    assert tags["v1"]["tagger_name"] == "Test Committer"
    assert tags["v1"]["tagger_at"].endswith("+00:00")
    assert tags["v1"]["message"].startswith("Release v1")
    assert tags["lw"]["is_annotated"] is False
    assert tags["lw"]["tagger_name"] is None
    assert tags["lw"]["message"] is None
    assert tags["lw"]["peeled_sha"] is None


def test_files_snapshot_lists_tree_at_ref(tmp_path):
    repo = _build_fixture_repo(tmp_path)
    head = _git(repo, "rev-parse", "main")

    records, offset = _local_connector().read_table(
        "files", {}, {"repo_url": _url(repo)}
    )
    rows = list(records)
    paths = {r["path"]: r for r in rows}

    assert not offset
    assert "dir/renamed.txt" in paths and "b.txt" not in paths
    assert "dïr/cödé.txt" in paths
    assert paths["a.txt"]["size"] == len("one\ntwo\n")
    assert paths["a.txt"]["commit_sha"] == head
    assert paths["a.txt"]["object_type"] == "blob"


def test_files_snapshot_honours_ref_option(tmp_path):
    repo = _build_fixture_repo(tmp_path)

    records, _ = _local_connector().read_table(
        "files", {}, {"repo_url": _url(repo), "ref": "feature"}
    )
    paths = {r["path"] for r in records}

    assert "feat.txt" in paths
    assert "main.txt" not in paths


def test_branch_glob_and_include_tags_select_commit_tips(tmp_path):
    repo = _init_repo(tmp_path / "r")
    main_only = _commit(repo, "main-only", files={"m": "1"})
    _git(repo, "checkout", "-q", "-b", "release/1.0")
    release = _commit(repo, "release-only", files={"r": "2"})
    _git(repo, "checkout", "-q", "main")
    _git(repo, "tag", "-a", "t1", "-m", "tag")
    _git(repo, "checkout", "-q", "-b", "scratch")
    scratch = _commit(repo, "scratch-only", files={"s": "3"})
    _git(repo, "checkout", "-q", "main")
    # The scratch commit is reachable only through a tag once its branch is gone.
    _git(repo, "tag", "t2", scratch)
    _git(repo, "branch", "-D", "scratch")

    release_only, _ = _drain(
        _local_connector(),
        "commits",
        {"repo_url": _url(repo), "branches": "release/*", "include_tags": "false"},
    )
    # release/1.0 was cut from main, so its history includes main-only; scratch and the
    # tag are left out.
    assert {r["sha"] for r in release_only} == {main_only, release}

    everything, _ = _drain(_local_connector(), "commits", {"repo_url": _url(repo)})
    assert scratch in {r["sha"] for r in everything}
    no_tags, _ = _drain(
        _local_connector(), "commits", {"repo_url": _url(repo), "include_tags": "false"}
    )
    assert scratch not in {r["sha"] for r in no_tags}


def test_empty_repository_reads_nothing_and_converges(tmp_path):
    repo = _init_repo(tmp_path / "empty")
    options = {"repo_url": _url(repo)}

    records, _ = _drain(_local_connector(), "commits", options)
    refs, _ = _local_connector().read_table("refs", {}, options)

    assert not records
    assert not list(refs)
    with pytest.raises(ValueError, match="does not resolve"):
        _local_connector().read_table("files", {}, options)


# ----------------------------------------------------------------------
# Options, URLs and credentials
# ----------------------------------------------------------------------


@pytest.mark.parametrize(
    "repo_url",
    [
        "--upload-pack=touch /tmp/pwned",
        "ext::sh -c touch% /tmp/pwned",
        "ssh://-oProxyCommand=touch/x@host/repo",
        "ssh://-oProxy@example.com/repo",
        "https://user:secret@example.com/repo.git",
        "https://bob@example.com/repo.git",
        "http://bob@example.com/repo.git",
        "ftp://example.com/repo.git",
        "file://",
        "file://host.example.com/repo",
        "repo with spaces",
        "",
    ],
)
def test_rejects_unsafe_repo_urls(repo_url):
    with pytest.raises(ValueError):
        validate_repo_url(repo_url)


@pytest.mark.parametrize(
    "repo_url",
    [
        "https://github.com/databrickslabs/example.git",
        "http://example.com/repo.git",
        "ssh://git@github.com/org/repo.git",
        "git@github.com:org/repo.git",
        "file:///tmp/some/repo",
    ],
)
def test_accepts_supported_repo_urls(repo_url):
    assert validate_repo_url(repo_url) == repo_url


@pytest.mark.parametrize(
    "options,fragment",
    [
        ({"auth_type": "kerberos"}, "auth_type"),
        ({"auth_type": "https_token"}, "requires the 'token'"),
        ({"auth_type": "ssh_key"}, "requires the 'ssh_private_key'"),
        (
            {"auth_type": "ssh_key", "ssh_private_key": "KEY"},
            "ssh_known_hosts is required",
        ),
    ],
)
def test_invalid_auth_options_are_named(options, fragment):
    with pytest.raises(ValueError, match=fragment):
        GitAuth.from_options(options)


def test_https_token_is_not_allowed_over_plain_http(tmp_path):
    auth = GitAuth(auth_type="https_token", token="tok")
    with pytest.raises(ValueError, match="https://"):
        GitRepo("http://example.com/repo.git", auth)


def test_token_is_scoped_to_origin_and_kept_out_of_argv():
    token = "sekrit-token-123"
    auth = GitAuth(auth_type="https_token", username="bob", token=token)
    repo = GitRepo("https://example.com/org/repo.git", auth)
    expected_header = "Authorization: Basic " + base64.b64encode(
        b"bob:sekrit-token-123"
    ).decode("ascii")

    matched = subprocess.run(
        ["git", "config", "--get-urlmatch", "http.extraHeader", "https://example.com/org/x.git"],
        env=repo._env,  # pylint: disable=protected-access
        capture_output=True,
        text=True,
        check=True,
    )
    unrelated = subprocess.run(
        ["git", "config", "--get-urlmatch", "http.extraHeader", "https://other.example.net/x"],
        env=repo._env,  # pylint: disable=protected-access
        capture_output=True,
        text=True,
        check=False,
    )

    assert matched.stdout.strip() == expected_header
    assert unrelated.returncode != 0
    assert not any(token in part for part in repo._argv(["fetch"]))  # pylint: disable=protected-access


def test_error_text_never_contains_the_token():
    token = "another-secret-token-999"
    auth = GitAuth(auth_type="https_token", username="bob", token=token)
    repo = GitRepo("https://127.0.0.1:9/nothing.git", auth)

    with pytest.raises(GitCommandError) as excinfo:
        repo.ensure_fetched()

    message = str(excinfo.value)
    assert token not in message
    assert base64.b64encode(f"bob:{token}".encode()).decode() not in message
    assert repo.redact(f"leaked {token} here") == "leaked *** here"


def test_ssh_key_is_written_0600_and_host_checking_is_strict(tmp_path):
    known_hosts = "example.com ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIFAKE"
    auth = GitAuth.from_options(
        {
            "auth_type": "ssh_key",
            "ssh_private_key": (
                "-----BEGIN OPENSSH " "PRIVATE KEY-----\nAAAA\n-----END OPENSSH " "PRIVATE KEY-----"
            ),
            "ssh_known_hosts": known_hosts,
        }
    )
    repo = GitRepo("git@example.com:org/repo.git", auth)

    ssh_command = repo._env["GIT_SSH_COMMAND"]  # pylint: disable=protected-access
    assert "StrictHostKeyChecking=yes" in ssh_command
    assert "IdentitiesOnly=yes" in ssh_command
    key_path = ssh_command.split("-i ")[1].split(" ")[0].strip("'")
    assert os.stat(key_path).st_mode & 0o777 == 0o600
    assert "PRIVATE KEY" not in " ".join(repo._argv(["fetch"]))  # pylint: disable=protected-access
    key_text = "-----BEGIN OPENSSH " "PRIVATE KEY-----\nAAAA\n-----END OPENSSH " "PRIVATE KEY-----"
    assert "AAAA" not in repo.redact(f"ssh said: {key_text}")


def test_missing_git_binary_is_a_clear_error(monkeypatch):
    monkeypatch.setattr(_git_cli.shutil, "which", lambda name, path=None: None)
    with pytest.raises(RuntimeError, match="needs the 'git' executable"):
        _git_cli._git_binary()  # pylint: disable=protected-access


@pytest.mark.parametrize("value", ["0", "-5", "abc", "1.5"])
def test_bad_batch_size_names_the_option(tmp_path, value):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c1", files={"a": "1"})
    with pytest.raises(ValueError, match="max_records_per_batch"):
        _local_connector().read_table(
            "commits", {}, {"repo_url": _url(repo), "max_records_per_batch": value}
        )


def test_bad_since_and_include_tags_name_the_option(tmp_path):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c1", files={"a": "1"})
    with pytest.raises(ValueError, match="'since'"):
        _local_connector().read_table(
            "commits", {}, {"repo_url": _url(repo), "since": "last tuesday"}
        )
    with pytest.raises(ValueError, match="'include_tags'"):
        _local_connector().read_table(
            "commits", {}, {"repo_url": _url(repo), "include_tags": "maybe"}
        )


def test_missing_repo_url_is_named_and_unknown_table_is_rejected():
    with pytest.raises(ValueError, match="'repo_url' is required"):
        _local_connector().read_table("commits", {}, {})
    with pytest.raises(ValueError, match="Unknown table"):
        _local_connector().read_table_metadata("nope", {})


def test_table_metadata_matches_documented_ingestion_types():
    connector = _local_connector()
    assert connector.read_table_metadata("commits", {})["ingestion_type"] == "cdc"
    assert connector.read_table_metadata("file_changes", {})["primary_keys"] == [
        "repo_url",
        "sha",
        "path",
    ]
    for table in ("refs", "tags", "files"):
        assert connector.read_table_metadata(table, {})["ingestion_type"] == "snapshot"


def test_nested_and_tree_tags_resolve_to_commits_or_are_skipped(tmp_path):
    repo = _init_repo(tmp_path / "r")
    head = _commit(repo, "one", files={"a": "1"})
    _git(repo, "tag", "-a", "v1", "-m", "one tag")
    _git(repo, "tag", "-a", "outer", "-m", "tag of a tag", "v1")
    _git(repo, "tag", "-a", "treetag", "-m", "tree tag", "HEAD^{tree}")

    refs = {
        r["ref_name"]: r
        for r in _local_connector().read_table("refs", {}, {"repo_url": _url(repo)})[0]
    }
    commits, _ = _drain(_local_connector(), "commits", {"repo_url": _url(repo)})

    assert refs["refs/tags/outer"]["peeled_sha"] == head
    assert refs["refs/tags/treetag"]["peeled_sha"] == _git(repo, "rev-parse", "HEAD^{tree}")
    assert [c["sha"] for c in commits] == [head]


def test_connector_instance_sees_commits_pushed_after_its_last_read(tmp_path):
    # A streaming query keeps one connector instance for its whole life.
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "one", files={"a": "1"})
    options = {"repo_url": _url(repo)}
    connector = _local_connector()
    _, offset = _drain(connector, "commits", options)

    later = _commit(repo, "two", files={"b": "2"})
    records, _ = _drain(connector, "commits", options, start=offset)

    assert [r["sha"] for r in records] == [later]


def test_pinned_walk_is_not_shifted_by_commits_pushed_mid_pagination(tmp_path):
    repo = _init_repo(tmp_path / "r")
    shas = [_commit(repo, f"c{i}", files={f"f{i}": "x"}) for i in range(8)]
    options = {"repo_url": _url(repo), "max_records_per_batch": "2"}

    emitted = []
    offset = {}
    # Finish the pinned walk one trigger at a time; each trigger is a new instance.
    iterator, offset = _local_connector().read_table("commits", offset, options)
    emitted.extend(r["sha"] for r in iterator)
    assert "target" in offset
    late = _commit(repo, "pushed mid-walk")
    while "target" in offset:
        iterator, offset = _local_connector().read_table("commits", offset, options)
        emitted.extend(r["sha"] for r in iterator)

    assert sorted(emitted) == sorted(shas)
    assert len(emitted) == len(set(emitted))
    later, _ = _drain(_local_connector(), "commits", options, start=offset)
    assert [r["sha"] for r in later] == [late]


def test_pinned_walk_resumed_in_a_new_process_after_a_mid_walk_push_still_reads_the_late_commit(
    tmp_path,
):
    repo = _init_repo(tmp_path / "r")
    for i in range(8):
        _commit(repo, f"c{i}", files={f"f{i}": "x"})
    options = {"repo_url": _url(repo), "max_records_per_batch": "2"}
    iterator, offset = _local_connector().read_table("commits", {}, options)
    list(iterator)
    assert "target" in offset
    late = _commit(repo, "pushed mid-walk")
    # The pinned walk resumes in a new process, which fetches the late commit. The walk must
    # keep its saved digest so the commit is read once the walk ends.
    _new_process(_url(repo))
    rest, offset = _drain(_local_connector(), "commits", options, start=offset)

    assert late in {r["sha"] for r in rest}
    assert _drain(_local_connector(), "commits", options, start=offset)[0] == []


def test_force_push_mid_walk_keeps_completed_exclusions_after_mirror_loss(tmp_path):
    repo = _init_repo(tmp_path / "r")
    base = _commit(repo, "base", files={"a": "1"})
    options = {"repo_url": _url(repo), "max_records_per_batch": "2"}
    _, offset = _drain(_local_connector(), "commits", options)
    assert list(offset["completed"].values()) == [base]

    for i in range(4):
        _commit(repo, f"n{i}", files={f"n{i}": "x"})
    _, offset = _local_connector().read_table("commits", offset, options)
    assert "target" in offset

    # Rewrite history on top of base, then lose the mirror as a new process would.
    _git(repo, "reset", "-q", "--hard", base)
    rewritten = _commit(repo, "r1", files={"r": "9"})
    shutil.rmtree(_mirror_dir(_url(repo)))

    records, _ = _drain(_local_connector(), "commits", options, start=offset)

    # base was ingested before the pause, so the restarted walk must not emit it again.
    assert [r["sha"] for r in records] == [rewritten]


def test_batch_read_of_history_table_returns_every_commit(tmp_path):
    from databricks.labs.community_connector.sparkpds.lakeflow_datasource import (
        read_whole_table,
    )

    repo = _init_repo(tmp_path / "r")
    shas = [_commit(repo, f"c{i}", files={f"f{i}": "x"}) for i in range(5)]
    options = {"repo_url": _url(repo), "max_records_per_batch": "2"}
    connector = _local_connector()

    assert connector.batch_read_follows_offsets("commits", options)
    for table in ("commits", "file_changes"):
        assert connector.batch_read_follows_offsets(table, options)
        emitted = {r["sha"] for r in read_whole_table(connector, table, options)}
        assert emitted == set(shas), table
    assert not connector.batch_read_follows_offsets("refs", options)


def test_git_stderr_and_argv_never_carry_the_credential(monkeypatch):
    token = "stderr-token-777"
    basic = base64.b64encode(f"bob:{token}".encode()).decode("ascii")
    auth = GitAuth(auth_type="https_token", username="bob", token=token)
    repo = GitRepo("https://example.com/org/repo.git", auth)
    seen_argv = []
    real_run = subprocess.run

    def fake_run(argv, **kwargs):
        seen_argv.append(list(argv))
        if "ls-remote" in argv:
            # Simulate a host that echoes the credential back in its error text.
            return subprocess.CompletedProcess(argv, 128, b"", f"fatal: {token} {basic}".encode())
        return real_run(argv, **kwargs)

    monkeypatch.setattr(_git_cli.subprocess, "run", fake_run)
    with pytest.raises(GitCommandError) as excinfo:
        repo.ensure_fetched()

    message = str(excinfo.value)
    assert token not in message and basic not in message
    assert "***" in message
    assert not any(token in arg or basic in arg for argv in seen_argv for arg in argv)
    assert token not in repr(auth)


def test_git_timeout_raises_a_timeout_error_not_a_raw_exception(monkeypatch):
    repo = GitRepo("https://example.com/org/repo.git", GitAuth())

    def fake_run(argv, **kwargs):
        raise subprocess.TimeoutExpired(argv, 900)

    monkeypatch.setattr(_git_cli.subprocess, "run", fake_run)
    with pytest.raises(GitCommandError, match="timed out"):
        repo.ensure_fetched()


def test_pinned_pages_after_the_first_do_not_fetch_again(tmp_path, monkeypatch):
    repo = _init_repo(tmp_path / "r")
    for i in range(6):
        _commit(repo, f"c{i}", files={f"f{i}": "x"})
    options = {"repo_url": _url(repo), "max_records_per_batch": "2"}
    _, offset = _local_connector().read_table("commits", {}, options)
    assert "target" in offset

    fetches = []
    real_fetch = _git_cli.GitRepo.ensure_fetched

    def counting_fetch(self):
        fetches.append(self.url)
        real_fetch(self)

    monkeypatch.setattr(_git_cli.GitRepo, "ensure_fetched", counting_fetch)
    connector = _local_connector()
    _, offset = connector.read_table("commits", offset, options)

    assert not fetches


def test_consumer_time_between_records_does_not_count_against_the_git_timeout(monkeypatch):
    # The timeout bounds git, not the consumer. Spark writing rows is slower than git here.
    repo = GitRepo("https://example.com/org/repo.git", GitAuth())
    monkeypatch.setattr(_git_cli, "GIT_TIMEOUT_SECONDS", 1.0)
    monkeypatch.setattr(repo, "_ensure_mirror", lambda: None)
    monkeypatch.setattr(repo, "_argv", lambda args: ["sh", "-c", "printf 'a\\0b\\0c\\0d\\0'"])

    records = []
    for record in repo.stream_nul_records(["ls-tree"]):
        time.sleep(0.4)  # four records take 1.6 s, longer than the timeout
        records.append(record)

    assert records == [b"a", b"b", b"c", b"d"]


def test_consumer_time_between_blobs_does_not_count_against_the_git_timeout(
    tmp_path, monkeypatch
):
    source = _init_repo(tmp_path / "src")
    for i in range(4):
        _commit(source, f"blob {i}", files={f"f{i}.txt": f"content {i}"})
    monkeypatch.setattr(_git_cli, "GIT_TIMEOUT_SECONDS", 1.0)
    options = {"repo_url": _url(source), "include_content": "true"}

    rows = []
    for row in _local_connector().read_table("files", {}, options)[0]:
        time.sleep(0.4)  # four rows take 1.6 s, longer than the timeout
        rows.append(row)

    assert sorted(r["path"] for r in rows) == ["f0.txt", "f1.txt", "f2.txt", "f3.txt"]
    assert all(r["content_skipped_reason"] is None for r in rows)


def test_closing_a_stream_early_stops_git_instead_of_waiting_on_it(monkeypatch):
    # More than one 64 KiB read of records, then a stall: the first read returns before EOF,
    # so the consumer can close the stream while git is still running.
    repo = GitRepo("https://example.com/org/repo.git", GitAuth())
    monkeypatch.setattr(repo, "_ensure_mirror", lambda: None)
    producer = (
        "import sys, time; sys.stdout.buffer.write(b'a\\0' * 40000); "
        "sys.stdout.buffer.flush(); time.sleep(30)"
    )
    monkeypatch.setattr(repo, "_argv", lambda args: [sys.executable, "-c", producer])

    stream = repo.stream_nul_records(["ls-tree"])
    assert next(stream) == b"a"
    started = time.monotonic()
    stream.close()

    assert time.monotonic() - started < 5


def test_blob_read_stops_at_the_timeout_with_a_timeout_error(monkeypatch):
    repo = GitRepo("https://example.com/org/repo.git", GitAuth())
    monkeypatch.setattr(_git_cli, "GIT_TIMEOUT_SECONDS", 0.2)
    monkeypatch.setattr(repo, "_ensure_mirror", lambda: None)
    monkeypatch.setattr(repo, "_argv", lambda args: ["sleep", "5"])

    with pytest.raises(GitCommandError, match="cat-file timed out"):
        with repo.blob_reader() as read:
            read("0" * 40)


def test_streaming_git_read_stops_at_the_timeout_with_a_timeout_error(monkeypatch):
    repo = GitRepo("https://example.com/org/repo.git", GitAuth())
    monkeypatch.setattr(_git_cli, "GIT_TIMEOUT_SECONDS", 0.2)
    monkeypatch.setattr(repo, "_argv", lambda args: ["sleep", "5"])

    with pytest.raises(GitCommandError, match="timed out"):
        list(repo.stream_nul_records(["ls-tree"]))


# ----------------------------------------------------------------------
# Credentials go only to base_url, and redirects cannot move them
# ----------------------------------------------------------------------


def test_base_url_is_required_when_credentials_are_set():
    with pytest.raises(ValueError, match="'base_url' is required"):
        GitLakeflowConnect({"auth_type": "https_token", "token": "tok"})


@pytest.mark.parametrize(
    "options, message",
    [
        ({"auth_type": "https_token", "token": "tok", "base_url": "http://github.com"},
         "must be an https://"),
        ({"auth_type": "https_token", "token": "tok", "base_url": "github.com"},
         "must be an https://"),
        ({"auth_type": "ssh_key", "ssh_private_key": "KEY", "ssh_known_hosts": "k",
          "base_url": "https://github.com"}, "when auth_type is ssh_key"),
    ],
)
def test_base_url_must_suit_the_auth_type(options, message):
    with pytest.raises(ValueError, match=message):
        GitLakeflowConnect(options)


@pytest.mark.parametrize(
    "repo_url",
    [
        "https://evil.example.net/org/repo.git",
        "https://github.com.evil.example/org/repo.git",
        "http://github.com/org/repo.git",
        "https://github.com:8443/org/repo.git",
        "file:///tmp/not-the-host",
    ],
)
def test_table_repo_on_another_origin_is_refused_with_credentials(repo_url):
    connector = GitLakeflowConnect(
        {"auth_type": "https_token", "token": "TOKEN-SECRET", "base_url": "https://github.com"}
    )
    with pytest.raises(ValueError, match="must match base_url") as exc:
        connector.read_table("commits", {}, {"repo_url": repo_url})
    assert "TOKEN-SECRET" not in str(exc.value)
    assert connector._repos == {}  # pylint: disable=protected-access


def test_table_repo_on_base_origin_is_read_with_credentials(monkeypatch):
    # No network: refs come from ls-remote, which is stubbed to report no refs.
    monkeypatch.setattr(GitRepo, "remote_refs", lambda self: ([], None, None))
    connector = GitLakeflowConnect(
        {"auth_type": "https_token", "token": "tok", "base_url": "https://github.com"}
    )
    rows, _ = connector.read_table("refs", {}, {"repo_url": "https://github.com/org/repo.git"})
    assert list(rows) == []


def test_ssh_key_connector_refuses_a_table_on_another_host():
    connector = GitLakeflowConnect({
        "auth_type": "ssh_key",
        "ssh_private_key": "KEY",
        "ssh_known_hosts": "github.com ssh-ed25519 AAAA",
        "base_url": "ssh://git@github.com",
    })
    with pytest.raises(ValueError, match="must match base_url"):
        connector.read_table("commits", {}, {"repo_url": "git@evil.example.net:org/repo.git"})


@pytest.mark.parametrize(
    "repo_url, base_url, expected",
    [
        ("git@github.com:org/repo.git", "ssh://github.com", True),
        ("ssh://git@github.com/org/repo.git", "git@github.com", True),
        ("ssh://git@github.com:22/org/repo.git", "ssh://github.com", True),
        ("ssh://git@github.com:2222/org/repo.git", "ssh://github.com", False),
        ("git@evil.example.net:org/repo.git", "ssh://github.com", False),
        # git connects to the text before the first colon, so this is evil.example.
        ("git@evil.example:x@github.com:org/repo.git", "git@github.com", False),
    ],
)
def test_ssh_key_endpoint_is_host_and_port(repo_url, base_url, expected):
    base = base_endpoint_of(base_url, "ssh_key")
    assert same_endpoint(repo_url, base, "ssh_key") is expected


@pytest.mark.parametrize(
    "repo_url, auth",
    [
        ("https://example.com/org/repo.git", GitAuth(auth_type="https_token", token="tok")),
        ("https://example.com/org/repo.git", GitAuth()),
    ],
)
def test_redirects_are_refused_for_every_auth_type(repo_url, auth):
    # A redirect would take git to a host the address check never saw.
    repo = GitRepo(repo_url, auth)
    value = subprocess.run(
        ["git", "config", "--get", "http.followRedirects"],
        env=repo._env,  # pylint: disable=protected-access
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    assert value == "false"


def test_merged_single_file_source_pickles_after_a_read(tmp_path):
    """Spark ships the merged single-file build by value, so everything it reaches must pickle.

    The read runs first so the connector holds the state it builds up (mirrors, temp root).
    """
    from pyspark import cloudpickle  # pylint: disable=import-outside-toplevel

    merged = importlib.import_module(
        "databricks.labs.community_connector.sources.git._generated_git_python_source"
    )
    registered = []
    merged.register_lakeflow_source(
        SimpleNamespace(dataSource=SimpleNamespace(register=registered.append))
    )
    source_cls = registered[0]
    options = {
        "tableName": "commits",
        "repo_url": _url(_build_fixture_repo(tmp_path)),
    }
    instance = source_cls(options)
    first_records, _ = _drain(instance.lakeflow_connect, "commits", options)
    assert first_records

    for obj in (source_cls, instance, instance.lakeflow_connect):
        assert pickle.loads(cloudpickle.dumps(obj)) is not None
    restored = pickle.loads(cloudpickle.dumps(instance))
    restored_records, _ = _drain(restored.lakeflow_connect, "commits", options)
    assert len(restored_records) == len(first_records)


# ----------------------------------------------------------------------
# Mirrors: which repositories are fetched, how much, and when
# ----------------------------------------------------------------------


@pytest.fixture
def git_calls(monkeypatch):
    """Record ``(argv, env)`` of every git process the connector starts."""
    calls = []

    def record(argv, kwargs):
        # The version probe runs once per repository object, not against a mirror.
        if "--version" not in argv:
            calls.append((list(argv), kwargs.get("env") or {}))

    def run(argv, **kwargs):
        record(argv, kwargs)
        return subprocess.run(argv, **kwargs)

    def popen(argv, **kwargs):
        record(argv, kwargs)
        return subprocess.Popen(argv, **kwargs)  # pylint: disable=consider-using-with

    monkeypatch.setattr(
        _git_cli,
        "subprocess",
        SimpleNamespace(
            run=run,
            Popen=popen,
            PIPE=subprocess.PIPE,
            TimeoutExpired=subprocess.TimeoutExpired,
        ),
    )
    return calls


def _verb(argv) -> str:
    """The git subcommand of an argv built by the connector (skips ``--git-dir <path>``)."""
    rest = argv[1:]
    if rest[:1] == ["--git-dir"]:
        rest = rest[2:]
    return rest[0]


def _verbs(calls) -> list:
    return [_verb(argv) for argv, _ in calls]


def _new_process(repo_url: str) -> None:
    """Forget the in-process mirrors and delete their directories, as a new process would."""
    _git_cli._MIRRORS._repos.clear()  # pylint: disable=protected-access
    for kind in (KIND_TREELESS, KIND_FULL, KIND_SNAPSHOT, KIND_REFS):
        shutil.rmtree(_mirror_dir(repo_url, kind=kind), ignore_errors=True)


def _files(repo_url: str, **table_options) -> list:
    options = {"repo_url": repo_url, **table_options}
    records, _ = _local_connector().read_table("files", {}, options)
    return list(records)


def test_unchanged_repo_is_read_with_one_ls_remote_and_no_fetch(tmp_path, git_calls):
    repo = _init_repo(tmp_path / "r")
    for i in range(3):
        _commit(repo, f"c{i}", files={f"f{i}": "x"})
    url = _url(repo)
    options = {"repo_url": url}
    _, offset = _drain(_local_connector(), "commits", options)

    _new_process(url)
    git_calls.clear()
    records, same = _drain(_local_connector(), "commits", options, start=offset)

    assert not records
    assert same == offset
    assert _verbs(git_calls) == ["ls-remote"]
    assert not _mirror_dir(url).exists()


def test_new_process_resumes_from_offset_and_reads_only_new_commits(tmp_path):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c1", files={"a": "1"})
    options = {"repo_url": _url(repo), "max_records_per_batch": "1"}
    _, offset = _drain(_local_connector(), "commits", options)
    new_sha = _commit(repo, "c2", files={"b": "2"})

    _new_process(options["repo_url"])
    records, _ = _drain(_local_connector(), "commits", options, start=offset)

    assert [r["sha"] for r in records] == [new_sha]


def test_refs_are_listed_with_ls_remote_and_nothing_is_cloned(tmp_path, git_calls):
    repo = _build_fixture_repo(tmp_path)
    url = _url(repo)
    _new_process(url)
    git_calls.clear()

    records, _ = _local_connector().read_table("refs", {}, {"repo_url": url})
    refs = {r["ref_name"]: r for r in records}

    assert "refs/heads/feature" in refs and "refs/tags/v1" in refs
    assert _verbs(git_calls) == ["ls-remote"]


def test_commits_use_a_treeless_mirror_and_reads_never_fetch_lazily(tmp_path, git_calls):
    repo = _build_fixture_repo(tmp_path)
    url = _url(repo)
    _new_process(url)
    git_calls.clear()

    records, _ = _drain(_local_connector(), "commits", {"repo_url": url})

    assert len(records) == int(_git(repo, "rev-list", "--all", "--count"))
    fetches = [argv for argv, _ in git_calls if _verb(argv) == "fetch"]
    assert len(fetches) == 1
    assert "--filter=tree:0" in fetches[0]
    mirror = _mirror_dir(url)
    partial = subprocess.run(
        ["git", "--git-dir", str(mirror), "config", "remote.origin.partialclonefilter"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    assert partial == "tree:0"
    for argv, env in git_calls:
        if _verb(argv) not in ("fetch", "ls-remote"):
            assert env.get("GIT_NO_LAZY_FETCH") == "1", argv


def test_file_changes_fetch_every_object_into_a_full_mirror(tmp_path, git_calls):
    repo = _build_fixture_repo(tmp_path)
    url = _url(repo)
    _new_process(url)
    git_calls.clear()

    records, _ = _drain(_local_connector(), "file_changes", {"repo_url": url})

    assert any(r["change_type"] == "R" for r in records)
    fetches = [argv for argv, _ in git_calls if _verb(argv) == "fetch"]
    assert len(fetches) == 1 and "--filter=tree:0" not in fetches[0]
    assert _mirror_dir(url, kind=KIND_FULL).exists()
    assert not _mirror_dir(url, kind=KIND_TREELESS).exists()


def test_full_mirror_serves_commits_without_a_second_clone(tmp_path, git_calls):
    repo = _build_fixture_repo(tmp_path)
    url = _url(repo)
    _new_process(url)
    _drain(_local_connector(), "file_changes", {"repo_url": url})
    git_calls.clear()

    records, _ = _drain(_local_connector(), "commits", {"repo_url": url})

    assert len(records) > 0
    assert "fetch" not in _verbs(git_calls)
    assert not _mirror_dir(url, kind=KIND_TREELESS).exists()


def test_treeless_mirror_fails_fast_instead_of_fetching_a_missing_tree(tmp_path):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c1", files={"a": "1"})
    url = _url(repo)
    mirror = GitRepo(url, GitAuth(), KIND_TREELESS)
    mirror.ensure_fetched()
    tree = _git(repo, "rev-parse", "HEAD^{tree}")

    assert mirror.present_objects([tree]) == set()
    with pytest.raises(GitCommandError):
        mirror._run(["ls-tree", tree])  # pylint: disable=protected-access
    assert mirror.present_objects([tree]) == set()  # still not fetched


def test_pinned_pages_resume_in_a_new_process_with_one_fetch(tmp_path, git_calls):
    repo = _init_repo(tmp_path / "r")
    for i in range(7):
        _commit(repo, f"c{i}", files={f"f{i}": "x"})
    options = {"repo_url": _url(repo), "max_records_per_batch": "2"}
    iterator, offset = _local_connector().read_table("commits", {}, options)
    assert "target" in offset
    emitted = [r["sha"] for r in iterator]

    _new_process(options["repo_url"])
    git_calls.clear()
    connector = _local_connector()
    while "target" in offset:
        iterator, offset = connector.read_table("commits", offset, options)
        emitted.extend(r["sha"] for r in iterator)

    assert len(emitted) == len(set(emitted)) == 7
    # The first page after the restart fetches; the pages of the same walk then reuse it.
    assert _verbs(git_calls).count("fetch") == 1


def test_no_op_check_agrees_with_the_mirror_for_nested_and_tree_tags(tmp_path, git_calls):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "one", files={"a": "1"})
    _git(repo, "tag", "-a", "v1", "-m", "one tag")
    _git(repo, "tag", "-a", "outer", "-m", "tag of a tag", "v1")
    _git(repo, "tag", "-a", "treetag", "-m", "tree tag", "HEAD^{tree}")
    options = {"repo_url": _url(repo)}
    _, offset = _drain(_local_connector(), "commits", options)

    _new_process(options["repo_url"])
    git_calls.clear()
    records, same = _drain(_local_connector(), "commits", options, start=offset)

    assert not records and same == offset
    assert "fetch" not in _verbs(git_calls)


# ----------------------------------------------------------------------
# Files: depth-one fetches and file contents
# ----------------------------------------------------------------------


def test_submodule_entry_in_files_is_listed_without_reading_its_content(tmp_path):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "a file", files={"a.txt": "hello"})
    # A gitlink names a commit in another repository. Its object is not in this mirror.
    gitlink = "1" * 40
    _git(repo, "update-index", "--add", "--cacheinfo", f"160000,{gitlink},sub")
    _git(repo, "commit", "-q", "-m", "add submodule")

    rows = _files(_url(repo), include_content="true")
    by_path = {r["path"]: r for r in rows}

    assert by_path["sub"]["object_type"] == "commit"
    assert by_path["sub"]["size"] is None
    assert by_path["sub"]["content_skipped_reason"] == "not_a_blob"
    assert by_path["a.txt"]["content_skipped_reason"] is None


def test_files_fetch_only_the_resolved_ref_with_depth_one(tmp_path, git_calls):
    repo = _build_fixture_repo(tmp_path)
    url = _url(repo)
    _new_process(url)
    git_calls.clear()

    paths = {r["path"] for r in _files(url, ref="feature")}

    assert "feat.txt" in paths and "main.txt" not in paths
    fetches = [argv for argv, _ in git_calls if _verb(argv) == "fetch"]
    assert len(fetches) == 1
    assert "--depth=1" in fetches[0] and "--filter=tree:0" not in fetches[0]
    snapshot = _mirror_dir(url, kind=KIND_SNAPSHOT)
    assert (snapshot / "shallow").exists()
    assert not _mirror_dir(url, kind=KIND_TREELESS).exists()


def test_files_read_from_a_full_mirror_that_already_has_the_commit(tmp_path, git_calls):
    repo = _build_fixture_repo(tmp_path)
    url = _url(repo)
    _new_process(url)
    _drain(_local_connector(), "file_changes", {"repo_url": url})
    git_calls.clear()

    paths = {r["path"] for r in _files(url)}

    assert "dir/renamed.txt" in paths
    assert "fetch" not in _verbs(git_calls)


def test_files_resolve_a_commit_sha_through_the_full_mirror(tmp_path):
    repo = _build_fixture_repo(tmp_path)
    head = _git(repo, "rev-parse", "main")

    rows = _files(_url(repo), ref=head)

    assert {r["commit_sha"] for r in rows} == {head}
    assert "dir/renamed.txt" in {r["path"] for r in rows}


def test_file_content_is_text_with_hash_and_binary_and_large_files_are_marked(tmp_path):
    repo = _init_repo(tmp_path / "r")
    _commit(
        repo,
        "c",
        files={
            "notes.md": "héllo\n",
            "bin.dat": b"\x00\x01binary",
            "big.txt": "x" * 2000,
            "empty.txt": "",
        },
    )
    rows = {r["path"]: r for r in _files(_url(repo), include_content="true", max_file_bytes="1000")}

    notes = rows["notes.md"]
    assert notes["content"] == "héllo\n"
    assert notes["is_binary"] is False and notes["content_is_lossy"] is False
    assert notes["content_skipped_reason"] is None
    assert notes["content_sha256"] == hashlib.sha256("héllo\n".encode("utf-8")).hexdigest()
    assert rows["bin.dat"]["content"] is None
    assert rows["bin.dat"]["is_binary"] is True
    assert rows["bin.dat"]["content_skipped_reason"] == "binary"
    assert rows["big.txt"]["content"] is None
    assert rows["big.txt"]["is_binary"] is None
    assert rows["big.txt"]["content_skipped_reason"] == "too_large"
    assert rows["big.txt"]["content_sha256"] is None
    assert rows["empty.txt"]["content"] == ""
    assert rows["empty.txt"]["content_sha256"] == hashlib.sha256(b"").hexdigest()


def test_content_columns_stay_null_unless_include_content_is_set(tmp_path):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c", files={"a.txt": "one\n"})

    rows = _files(_url(repo))

    assert rows and all(
        r["content"] is None and r["is_binary"] is None and r["content_skipped_reason"] is None
        for r in rows
    )


def test_invalid_utf8_is_decoded_lossily_and_flagged(tmp_path):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c", files={"latin.txt": b"caf\xe9\n"})

    row = _files(_url(repo), include_content="true")[0]

    assert row["content"] == "caf�\n"
    assert row["content_is_lossy"] is True
    assert row["is_binary"] is False


def test_include_and_exclude_globs_select_the_listed_files(tmp_path):
    repo = _init_repo(tmp_path / "r")
    _commit(
        repo,
        "c",
        files={
            "docs/a.md": "a",
            "docs/deep/b.md": "b",
            "src/x.py": "x",
            "README.md": "r",
        },
    )
    url = _url(repo)

    docs = {r["path"] for r in _files(url, include_paths="docs/**")}
    markdown = {r["path"] for r in _files(url, include_paths="*.md")}
    no_src = {r["path"] for r in _files(url, exclude_paths="src/*")}
    content_docs = {
        r["path"]: r["content"]
        for r in _files(url, include_content="true", include_paths="docs/**,README.md")
    }

    assert docs == {"docs/a.md", "docs/deep/b.md"}
    assert markdown == {"docs/a.md", "docs/deep/b.md", "README.md"}
    assert no_src == {"docs/a.md", "docs/deep/b.md", "README.md"}
    assert content_docs == {"docs/a.md": "a", "docs/deep/b.md": "b", "README.md": "r"}


def test_many_blobs_are_read_through_one_cat_file_process(tmp_path, git_calls):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c", files={f"f{i:03d}.txt": f"body {i}\n" for i in range(300)})
    url = _url(repo)
    _new_process(url)
    git_calls.clear()

    rows = _files(url, include_content="true")

    assert len(rows) == 300
    assert all(r["content"] is not None for r in rows)
    batch_processes = [
        argv for argv, _ in git_calls if _verb(argv) == "cat-file" and "--batch" in argv
    ]
    assert len(batch_processes) == 1


@pytest.mark.parametrize(
    "table_options, option",
    [
        ({"include_content": "maybe"}, "include_content"),
        ({"max_file_bytes": "0"}, "max_file_bytes"),
        ({"max_file_bytes": "big"}, "max_file_bytes"),
        ({"include_paths": " , "}, "include_paths"),
    ],
)
def test_bad_file_content_options_name_the_option(tmp_path, table_options, option):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c", files={"a": "1"})
    with pytest.raises(ValueError, match=option):
        _local_connector().read_table(
            "files", {}, {"repo_url": _url(repo), **table_options}
        )


# ----------------------------------------------------------------------
# Data-integrity regressions
# ----------------------------------------------------------------------


@pytest.mark.parametrize("table", ["commits", "file_changes"])
def test_widening_since_after_a_run_reads_the_older_commits(tmp_path, table):
    repo = _init_repo(tmp_path / "r")
    old = _commit(repo, "old", files={"a": "1"}, when=1_577_836_800)  # 2020-01-01
    new = _commit(repo, "new", files={"b": "2"}, when=1_735_689_600)  # 2025-01-01
    narrow = {"repo_url": _url(repo), "since": "2024-01-01"}
    first, offset = _drain(_local_connector(), table, narrow)
    assert {r["sha"] for r in first} == {new}

    wide = {"repo_url": _url(repo), "since": "2019-01-01"}
    second, _ = _drain(_local_connector(), table, wide, start=offset)

    assert {old, new} <= {r["sha"] for r in second}


@pytest.mark.parametrize("table", ["commits", "file_changes"])
def test_since_does_not_stop_at_an_older_commit_behind_a_skewed_date(tmp_path, table):
    repo = _init_repo(tmp_path / "r")
    # Linear history: the root is 2022, its child is dated 2018 (clock skew), the tip is 2023.
    in_range_root = _commit(repo, "c2022", files={"a": "1"}, when=1_654_041_600)
    skewed = _commit(repo, "c2018", files={"b": "2"}, when=1_514_764_800)
    tip = _commit(repo, "c2023", files={"c": "3"}, when=1_672_531_200)
    options = {"repo_url": _url(repo), "since": "2021-01-01", "max_records_per_batch": "1"}

    records, _ = _drain(_local_connector(), table, options)

    shas = {r["sha"] for r in records}
    assert in_range_root in shas
    assert tip in shas
    assert skewed not in shas


def test_widening_branches_and_tags_after_a_run_reads_the_new_history(tmp_path):
    repo = _init_repo(tmp_path / "r")
    main = _commit(repo, "main", files={"m": "1"})
    _git(repo, "checkout", "-q", "-b", "feature")
    feature = _commit(repo, "feature", files={"f": "2"})
    _git(repo, "checkout", "-q", "main")
    _git(repo, "tag", "-a", "t1", "-m", "tag", feature)
    _git(repo, "branch", "-D", "feature")

    first, offset = _drain(
        _local_connector(),
        "commits",
        {"repo_url": _url(repo), "branches": "main", "include_tags": "false"},
    )
    assert {r["sha"] for r in first} == {main}
    assert offset["selection"]["branches"] == ["main"]
    assert offset["selection"]["include_tags"] is False

    second, _ = _drain(
        _local_connector(),
        "commits",
        {"repo_url": _url(repo), "branches": "main", "include_tags": "true"},
        start=offset,
    )
    assert feature in {r["sha"] for r in second}


def test_file_changes_page_over_commits_that_have_no_file_changes(tmp_path):
    repo = _init_repo(tmp_path / "r")
    first = _commit(repo, "files", files={"a": "1"})
    _commit(repo, "empty 1")
    _commit(repo, "empty 2")
    last = _commit(repo, "files again", files={"b": "2"})

    records, _ = _drain(
        _local_connector(),
        "file_changes",
        {"repo_url": _url(repo), "max_records_per_batch": "1"},
    )

    assert {(r["sha"], r["path"]) for r in records} == {(first, "a"), (last, "b")}


def test_file_at_max_file_bytes_is_read_and_one_byte_more_is_skipped(tmp_path):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "sizes", files={"at.txt": "x" * 10, "over.txt": "x" * 11})

    by_path = {
        r["path"]: r
        for r in _files(_url(repo), include_content="true", max_file_bytes="10")
    }

    assert by_path["at.txt"]["content"] == "x" * 10
    assert by_path["over.txt"]["content"] is None
    assert by_path["over.txt"]["content_skipped_reason"] == "too_large"


def test_path_escape_keeps_a_literal_backslash_apart_from_an_invalid_byte():
    byte_path = b"x\xff"
    backslash_path = b"x\\xff"

    assert _path(byte_path) == "x\\xff"
    assert _path(backslash_path) == "x\\\\xff"
    assert _path(byte_path) != _path(backslash_path)


def test_two_paths_that_escape_alike_in_one_commit_are_both_kept(tmp_path):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "seed", files={"seed.txt": "s"})
    # A file whose name is the invalid byte 0xff, and one whose name is a literal backslash.
    (repo / os.fsdecode(b"x\xff")).write_bytes(b"A\n")
    second = _commit(repo, "two files", files={"x\\xff": "B\n"})

    records, _ = _drain(_local_connector(), "file_changes", {"repo_url": _url(repo)})
    paths = [r["path"] for r in records if r["sha"] == second]
    files = {r["path"] for r in _files(_url(repo))}

    assert len(paths) == 2
    assert set(paths) == {"x\\xff", "x\\\\xff"}
    assert len(files) == 3  # seed.txt and the two names


def test_a_path_listed_twice_in_one_commit_is_an_error_not_a_dropped_row():
    sha = "a" * 40
    header = b"\x1e" + f"{sha}\x1f\x1f1700000000".encode("ascii")
    entry = b":100644 100644 " + b"b" * 40 + b" " + b"c" * 40 + b" M"
    raw = header + b"\0" + entry + b"\0a\0" + entry + b"\0a\0"

    with pytest.raises(ValueError, match="more than once"):
        parse_change_records(raw, "repo")


@pytest.mark.parametrize("seconds", ["253402300800", "-62135596801"])
def test_timestamps_outside_years_1_to_9999_are_null(seconds):
    assert epoch_to_iso(seconds) is None


def test_timestamps_at_the_edges_of_years_1_to_9999_are_kept():
    assert epoch_to_iso("-62135596800") == "0001-01-01T00:00:00+00:00"
    assert epoch_to_iso("253402300799") == "9999-12-31T23:59:59+00:00"


@pytest.mark.parametrize("table", ["commits", "file_changes"])
def test_commit_dated_after_year_9999_is_read_with_null_committer_at(tmp_path, table):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "ok", files={"a": "1"}, when=1_577_836_800)
    future = _commit(repo, "future", files={"b": "2"}, when=253_402_300_800)

    records, _ = _drain(_local_connector(), table, {"repo_url": _url(repo)})

    dated = {r["sha"]: r["committer_at"] for r in records if r["sha"] == future}
    assert dated == {future: None}
    assert _local_connector().get_table_schema(table, {})["committer_at"].nullable
    assert {r["committer_at"] for r in records if r["sha"] != future} == {
        "2020-01-01T00:00:00+00:00"
    }


def test_annotated_tag_recreated_on_the_same_commit_refreshes_tags(tmp_path):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c1", files={"a": "1"})
    _git(repo, "tag", "-a", "v1", "-m", "first message")
    connector = _local_connector()
    first, _ = connector.read_table("tags", {}, {"repo_url": _url(repo)})
    assert [t["message"].strip() for t in first] == ["first message"]

    _git(repo, "tag", "-f", "-a", "v1", "-m", "second message", "HEAD")
    second, _ = _local_connector().read_table("tags", {}, {"repo_url": _url(repo)})
    tags = list(second)

    assert [t["message"].strip() for t in tags] == ["second message"]
    assert tags[0]["target_sha"] == _git(repo, "rev-parse", "v1")


@pytest.mark.parametrize(
    "repo_url",
    [
        "git@evil.example:x@github.com:org/repo.git",
        "git@github.com:org@evil.example/repo.git",
        "git@github.com:org/repo:name.git",
        "git@github.com:org/a@b.git",
    ],
)
def test_scp_url_with_an_extra_at_or_colon_is_rejected(repo_url):
    with pytest.raises(ValueError):
        validate_repo_url(repo_url)


def test_scp_endpoint_is_the_host_git_connects_to():
    # git reads the host as the text before the first colon, after the user.
    assert endpoint_of("git@evil.example:x@github.com:org/repo.git") == (
        "ssh",
        "evil.example",
        22,
    )


def test_scp_base_url_cannot_name_a_host_past_an_at_sign():
    with pytest.raises(ValueError):
        GitLakeflowConnect(
            {
                "auth_type": "ssh_key",
                "ssh_private_key": "KEY",
                "ssh_known_hosts": "github.com ssh-ed25519 AAAA",
                "base_url": "git@evil.example:x@github.com",
            }
        )


@pytest.mark.parametrize("since", ["1900-01-01", "1969-06-01T00:00:00Z"])
def test_since_before_1970_is_refused_instead_of_misread(tmp_path, since):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c1", files={"a": "1"})

    with pytest.raises(ValueError, match="'since'"):
        _local_connector().read_table(
            "commits", {}, {"repo_url": _url(repo), "since": since}
        )


def test_identity_names_with_unit_separator_keep_their_fields(tmp_path):
    repo = _init_repo(tmp_path / "r")
    weird = "a\x1f1000\x1fb"
    dates = {"GIT_AUTHOR_DATE": "@1577836800 +0000", "GIT_COMMITTER_DATE": "@1577836800 +0000"}
    (repo / "f").write_text("1")
    _git(repo, "add", "-A")
    _git(
        repo,
        "commit",
        "-q",
        "-m",
        "msg",
        env={**dates, "GIT_AUTHOR_NAME": weird, "GIT_COMMITTER_NAME": weird},
    )
    _git(
        repo,
        "commit",
        "-q",
        "--allow-empty",
        "--allow-empty-message",
        "-m",
        "",
        env={**dates, "GIT_AUTHOR_NAME": "plain", "GIT_COMMITTER_NAME": "plain"},
    )

    records, _ = _drain(_local_connector(), "commits", {"repo_url": _url(repo)})
    by_name = {r["author_name"]: r for r in records}

    assert set(by_name) == {weird, "plain"}
    assert by_name[weird]["committer_name"] == weird
    assert by_name[weird]["author_email"] == "author@example.com"
    assert by_name[weird]["committer_at"] == "2020-01-01T00:00:00+00:00"
    assert by_name[weird]["subject"] == "msg"
    assert by_name["plain"]["subject"] == ""
    assert by_name["plain"]["committer_at"] == "2020-01-01T00:00:00+00:00"


@pytest.mark.parametrize(
    "repo_url",
    [
        "ssh://github.com?@evil.example/org/repo.git",
        "ssh://github.com#@evil.example/org/repo.git",
        "git://example.com/repo.git?x",
        "https://github.com/org/repo.git#frag",
    ],
)
def test_repo_url_with_query_or_fragment_is_rejected(repo_url):
    with pytest.raises(ValueError):
        validate_repo_url(repo_url)


def test_base_url_with_query_or_fragment_is_rejected():
    with pytest.raises(ValueError):
        GitLakeflowConnect(
            {
                "auth_type": "ssh_key",
                "ssh_private_key": "KEY",
                "ssh_known_hosts": "github.com ssh-ed25519 AAAA",
                "base_url": "ssh://github.com?@evil.example",
            }
        )


def test_repointed_table_reads_the_same_history_from_its_new_url(tmp_path):
    origin = _init_repo(tmp_path / "origin")
    first = _commit(origin, "c1", files={"a": "1"})
    second = _commit(origin, "c2", files={"b": "2"})
    copy = tmp_path / "copy"
    _git(tmp_path, "clone", "-q", _url(origin), str(copy))

    before, offset = _drain(_local_connector(), "commits", {"repo_url": _url(origin)})
    assert {r["sha"] for r in before} == {first, second}

    after, _ = _drain(_local_connector(), "commits", {"repo_url": _url(copy)}, start=offset)

    assert {r["sha"] for r in after} == {first, second}
    assert {r["repo_url"] for r in after} == {_url(copy)}


def test_tag_name_that_is_not_utf8_is_an_error_not_a_collision(tmp_path):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c1", files={"a": "1"})
    _commit(repo, "c2", files={"b": "2"})
    # Git accepts any byte in a ref name. The name is the invalid byte 0xff, which
    # decodes to nothing valid, so two such names would collide once replaced.
    _git(repo, "tag", os.fsdecode(b"t\xff"), "HEAD~1")

    with pytest.raises(ValueError, match="UTF-8"):
        _local_connector().read_table("refs", {}, {"repo_url": _url(repo)})


def test_output_that_ends_mid_record_is_an_error_not_a_partial_row(tmp_path, monkeypatch):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c1", files={"a": "1"})
    mirror = GitRepo(_url(repo), GitAuth(), KIND_FULL)
    mirror._ensure_mirror()  # pylint: disable=protected-access
    monkeypatch.setattr(mirror, "_argv", lambda args: ["printf", "truncated"])

    with pytest.raises(GitCommandError, match="middle of a record"):
        list(mirror.stream_nul_records(["ls-tree"]))


def test_mirror_whose_setup_failed_partway_is_set_up_again_on_the_next_read(tmp_path, monkeypatch):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c1", files={"a": "1"})
    url = _url(repo)
    real_config = GitRepo._config
    failed_once = []

    def fail_first_config(self, *args):
        if not failed_once:
            failed_once.append(True)
            raise GitCommandError("simulated failure while configuring the mirror")
        return real_config(self, *args)

    monkeypatch.setattr(GitRepo, "_config", fail_first_config)
    with pytest.raises(GitCommandError):
        _local_connector().read_table("commits", {}, {"repo_url": url})
    monkeypatch.setattr(GitRepo, "_config", real_config)

    records, _ = _drain(_local_connector(), "commits", {"repo_url": url})
    assert len(records) == 1


def test_failed_git_exit_is_reported_before_a_cut_short_record(tmp_path, monkeypatch):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c1", files={"a": "1"})
    mirror = GitRepo(_url(repo), GitAuth(), KIND_FULL)
    mirror._ensure_mirror()  # pylint: disable=protected-access
    monkeypatch.setattr(mirror, "_argv", lambda args: ["sh", "-c", "printf truncated; exit 3"])

    with pytest.raises(GitCommandError, match="exit 3"):
        list(mirror.stream_nul_records(["ls-tree"]))


def test_selection_with_no_branches_left_keeps_the_exclusion_set(tmp_path):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "main", files={"m": "1"})
    _git(repo, "checkout", "-q", "-b", "side")
    side = _commit(repo, "side", files={"s": "2"})
    _git(repo, "checkout", "-q", "main")
    options = {"repo_url": _url(repo), "branches": "side", "include_tags": "false"}
    _, offset = _drain(_local_connector(), "commits", options)
    assert offset["completed"] == {"refs/heads/side": side}
    _git(repo, "branch", "-D", "side")

    records, offset_after = _drain(_local_connector(), "commits", options, start=offset)

    assert records == []
    # The walk read `side` before it was deleted; an empty selection must not forget that.
    assert offset_after["completed"] == {"refs/heads/side": side}


def test_files_listing_longer_than_one_read_matches_git_ls_tree(tmp_path):
    repo = _init_repo(tmp_path / "r")
    long_name = "n" * 120
    files = {f"d{i // 100}/{long_name}-{i:05d}.txt": "x" for i in range(2000)}
    _commit(repo, "many files", files=files)
    # ls-tree output is about 400 KB here, several 64 KiB reads, so records straddle reads.
    expected = set(_git(repo, "ls-tree", "-r", "--name-only", "HEAD").splitlines())

    got = {r["path"] for r in _files(_url(repo))}

    assert len(expected) == 2000
    assert got == expected


def test_rebuilt_mirror_keeps_its_partial_clone_setting(tmp_path, monkeypatch):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c1", files={"a": "1"})
    url = _url(repo)
    real_config = GitRepo._config
    failed_once = []

    def fail_first_config(self, *args):
        if not failed_once:
            failed_once.append(True)
            raise GitCommandError("simulated failure while configuring the mirror")
        return real_config(self, *args)

    monkeypatch.setattr(GitRepo, "_config", fail_first_config)
    with pytest.raises(GitCommandError):
        _local_connector().read_table("commits", {}, {"repo_url": url})
    monkeypatch.setattr(GitRepo, "_config", real_config)

    _drain(_local_connector(), "commits", {"repo_url": url})

    assert _git(_mirror_dir(url), "config", "remote.origin.partialclonefilter") == "tree:0"


@pytest.mark.parametrize("table", ["commits", "file_changes"])
def test_since_includes_a_commit_dated_exactly_at_the_bound(tmp_path, table):
    repo = _init_repo(tmp_path / "r")
    bound = 1_704_067_200  # 2024-01-01T00:00:00Z
    just_before = _commit(repo, "one second before", files={"a": "1"}, when=bound - 1)
    at_bound = _commit(repo, "at the bound", files={"b": "2"}, when=bound)
    _commit(repo, "after", files={"c": "3"}, when=bound + 3600)

    records, _ = _drain(
        _local_connector(),
        table,
        {"repo_url": _url(repo), "since": "2024-01-01T00:00:00Z"},
    )

    shas = {r["sha"] for r in records}
    assert at_bound in shas
    assert just_before not in shas


def test_transient_git_failure_while_peeling_a_tag_is_an_error_not_unpeelable(tmp_path, monkeypatch):
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c1", files={"a": "1"})
    _git(repo, "tag", "-a", "nested", "-m", "nested")
    mirror = GitRepo(_url(repo), GitAuth(), KIND_FULL)
    mirror._ensure_mirror()  # pylint: disable=protected-access
    real_run = GitRepo._run

    def busy_on_rev_parse(self, args, stdin=None, lazy=False):
        if args[:1] == ["rev-parse"]:
            # 128 is git's fatal-error code, not the "does not resolve" exit of rev-parse.
            raise GitCommandError("git rev-parse failed (exit 128): index.lock busy", 128)
        return real_run(self, args, stdin=stdin, lazy=lazy)

    monkeypatch.setattr(GitRepo, "_run", busy_on_rev_parse)
    with pytest.raises(GitCommandError, match="index.lock busy"):
        mirror.peel("refs/tags/nested")


# ----------------------------------------------------------------------
# Local repositories: refused unless the connection allows them
# ----------------------------------------------------------------------


@pytest.mark.parametrize("table", ["commits", "file_changes", "refs", "tags", "files"])
def test_file_url_is_refused_without_the_test_switch(tmp_path, monkeypatch, table):
    monkeypatch.delenv(LOCAL_REPOS_TEST_ENV)
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c1", files={"a": "1"})
    connector = GitLakeflowConnect({})

    with pytest.raises(ValueError, match="names a repository on this machine"):
        connector.read_table(table, {}, {"repo_url": _url(repo)})
    assert connector._repos == {}  # pylint: disable=protected-access


def test_allow_local_repos_option_has_no_effect(tmp_path, monkeypatch):
    # The option is gone. Any value set under that name, on the connection or in a table,
    # leaves local repositories refused: only the process environment can allow them.
    monkeypatch.delenv(LOCAL_REPOS_TEST_ENV)
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c1", files={"a": "1"})
    options = {"repo_url": _url(repo), "allow_local_repos": "true"}

    for connection in (
        {},
        {"allow_local_repos": "true"},
        {"allow_local_repos": "false"},
        {"allow_local_repos": "maybe"},
    ):
        with pytest.raises(ValueError, match="names a repository on this machine"):
            GitLakeflowConnect(connection).read_table("commits", {}, options)


def test_local_repos_switch_allows_local_repos(tmp_path):
    repo = _init_repo(tmp_path / "r")
    shas = [_commit(repo, "c1", files={"a": "1"}), _commit(repo, "c2", files={"b": "2"})]

    records, _ = _drain(GitLakeflowConnect({}), "commits", {"repo_url": _url(repo)})

    assert sorted(r["sha"] for r in records) == sorted(shas)


@pytest.mark.parametrize(
    "value, allowed", [("1", True), ("", False), ("0", False), ("true", False)]
)
def test_local_repos_switch_is_on_only_for_one(monkeypatch, value, allowed):
    monkeypatch.setenv(LOCAL_REPOS_TEST_ENV, value)
    assert local_repos_allowed() is allowed


def test_local_repos_switch_is_off_when_unset(monkeypatch):
    monkeypatch.delenv(LOCAL_REPOS_TEST_ENV)
    assert local_repos_allowed() is False


def test_default_connector_is_refused_after_a_local_connector_read_the_same_repo(
    tmp_path, monkeypatch
):
    # The mirrors are shared by every connector in the process, so the refusal must come
    # before a cached mirror is reused.
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "c1", files={"a": "1"})
    options = {"repo_url": _url(repo)}
    _drain(_local_connector(), "commits", options)

    monkeypatch.delenv(LOCAL_REPOS_TEST_ENV)
    refused = GitLakeflowConnect({})
    with pytest.raises(ValueError, match="names a repository on this machine"):
        refused.read_table("commits", {}, options)
    assert refused._repos == {}  # pylint: disable=protected-access


@pytest.mark.parametrize(
    "repo_url",
    [
        "file:///tmp/x/repo",
        "ssh://git@localhost/org/repo.git",
        "git@localhost:org/repo.git",
        "https://localhost:8443/org/repo.git",
        "https://127.0.0.1/repo.git",
        "http://127.0.0.2/repo.git",
        "ssh://git@app.localhost/repo.git",
        # Forms the resolver reads as loopback or this machine without DNS.
        "https://0.0.0.0/repo.git",
        "https://2130706433/repo.git",
        "https://127.1/repo.git",
        "https://0x7f000001/repo.git",
        "http://127.0.0.1./repo.git",
        "https://localhost./repo.git",
        "https://LOCALHOST/repo.git",
        "git@127.1:org/repo.git",
        # Link-local and cloud metadata addresses.
        "http://169.254.169.254/latest",
        "https://[fe80::1]/repo.git",
        "http://[fd00:ec2::254]/latest",
        "http://100.100.100.200/latest",
    ],
)
def test_local_urls_are_recognised(repo_url):
    assert is_local_repo(repo_url)


@pytest.mark.parametrize(
    "repo_url",
    [
        "https://github.com/org/repo.git",
        "git@github.com:org/repo.git",
        "ssh://git@10.0.0.5/repo.git",
        "https://192.168.1.20/repo.git",
    ],
)
def test_remote_urls_are_not_local(repo_url):
    assert not is_local_repo(repo_url)


def test_loopback_host_is_refused_without_the_test_switch(monkeypatch):
    monkeypatch.delenv(LOCAL_REPOS_TEST_ENV)
    with pytest.raises(ValueError, match="names a repository on this machine"):
        GitLakeflowConnect({}).read_table(
            "commits", {}, {"repo_url": "ssh://git@localhost/org/repo.git"}
        )


@pytest.mark.parametrize(
    "options, repo_url",
    [
        (
            {
                "auth_type": "ssh_key",
                "ssh_private_key": "SSH-SECRET-KEY",
                "ssh_known_hosts": "localhost ssh-ed25519 KNOWN-HOSTS-SECRET",
                "base_url": "ssh://git@localhost",
            },
            "ssh://git@localhost/org/PATH-SECRET.git",
        ),
        (
            {
                "auth_type": "https_token",
                "token": "TOKEN-SECRET",
                "base_url": "https://localhost:8443",
            },
            "https://localhost:8443/org/PATH-SECRET.git",
        ),
    ],
)
def test_local_refusal_does_not_echo_secrets(options, repo_url, monkeypatch):
    monkeypatch.delenv(LOCAL_REPOS_TEST_ENV)
    connector = GitLakeflowConnect(options)

    with pytest.raises(ValueError, match="names a repository on this machine") as exc:
        connector.read_table("commits", {}, {"repo_url": repo_url})

    for secret in ("TOKEN-SECRET", "SSH-SECRET-KEY", "KNOWN-HOSTS-SECRET", "PATH-SECRET"):
        assert secret not in str(exc.value)


def test_spec_has_no_local_repos_option_and_requires_base_url_with_credentials():
    spec_path = Path(_git_cli.__file__).parent / "connector_spec.yaml"
    spec = yaml.safe_load(spec_path.read_text(encoding="utf-8"))

    allowlist = {item.strip() for item in spec["external_options_allowlist"].split(",")}
    common = {p["name"] for p in spec["connection"].get("parameters", [])}
    assert "allow_local_repos" not in common
    assert "allow_local_repos" not in allowlist
    methods = {
        m["name"]: {p["name"]: p for p in m["parameters"]}
        for m in spec["connection"]["auth_methods"]
    }
    for params in methods.values():
        assert "allow_local_repos" not in params
    # Credentials go only to base_url, so a method that sends one must require it.
    assert methods["none"]["base_url"]["required"] is False
    for credential_method in ("https_token", "ssh_key"):
        assert methods[credential_method]["base_url"]["required"] is True


def test_empty_tags_and_empty_tree_are_empty_results_not_errors(tmp_path):
    # A repository with no tags, and a commit with an empty tree, are healthy reads that
    # return no rows. Only an error raises.
    repo = _init_repo(tmp_path / "r")
    _commit(repo, "no files, no tags")
    options = {"repo_url": _url(repo)}

    tags, _ = _local_connector().read_table("tags", {}, options)
    files, _ = _local_connector().read_table("files", {}, options)

    assert list(tags) == []
    assert list(files) == []


# ----------------------------------------------------------------------
# address checks, pinning and hostile-server input
# ----------------------------------------------------------------------


def _fake_resolver(monkeypatch, answers):
    """Make DNS answer from ``answers`` (host -> addresses), so no test needs the network."""

    def getaddrinfo(host, port, *args, **kwargs):  # pylint: disable=unused-argument
        if host not in answers:
            raise socket.gaierror(-2, "Name or service not known")
        return [
            (socket.AF_INET6 if ":" in address else socket.AF_INET, 1, 6, "", (address, port))
            for address in answers[host]
        ]

    monkeypatch.setattr(_git_cli.socket, "getaddrinfo", getaddrinfo)


def test_git_scheme_is_refused():
    with pytest.raises(ValueError, match="scheme 'git' is not allowed"):
        validate_repo_url("git://example.com/repo.git")


@pytest.mark.parametrize(
    "answers",
    [
        ["127.0.0.1"],
        ["::1"],
        ["0.0.0.0"],
        ["169.254.169.254"],
        ["::ffff:127.0.0.1"],
        # One local answer among public ones is enough to refuse the name.
        ["93.184.216.34", "127.0.0.1"],
    ],
)
def test_name_resolving_to_a_forbidden_address_is_refused(monkeypatch, answers):
    _fake_resolver(monkeypatch, {"rebind.example.com": answers})
    with pytest.raises(ValueError, match="names a repository on this machine or a link-local"):
        resolve_endpoint("https://rebind.example.com/repo.git")


def test_unresolvable_name_is_a_clear_error(monkeypatch):
    _fake_resolver(monkeypatch, {})
    with pytest.raises(ValueError, match="could not resolve https://nowhere.example.com"):
        resolve_endpoint("https://nowhere.example.com/repo.git")


def test_private_addresses_are_allowed(monkeypatch):
    # Self-hosted git servers live on private ranges.
    _fake_resolver(monkeypatch, {"git.corp.example": ["10.1.2.3"]})
    assert resolve_endpoint("ssh://git@git.corp.example/r.git")[3] == [
        _git_cli.ipaddress.ip_address("10.1.2.3")
    ]


def test_network_commands_check_the_address_before_git_runs(monkeypatch):
    monkeypatch.delenv(LOCAL_REPOS_TEST_ENV)
    _fake_resolver(monkeypatch, {"rebind.example.com": ["127.0.0.1"]})
    repo = GitRepo("https://rebind.example.com/repo.git", GitAuth())
    calls = []
    real_run = _git_cli.subprocess.run

    def recording_run(argv, *args, **kwargs):
        calls.append(argv)
        return real_run(argv, *args, **kwargs)

    monkeypatch.setattr(_git_cli.subprocess, "run", recording_run)

    with pytest.raises(ValueError, match="names a repository on this machine"):
        repo.remote_refs()
    with pytest.raises(ValueError, match="names a repository on this machine"):
        repo.ensure_fetched(remote=([], None, None), force=True)
    assert not [argv for argv in calls if "ls-remote" in argv or "fetch" in argv]


def test_http_connections_are_pinned_to_the_checked_addresses(monkeypatch):
    monkeypatch.delenv(LOCAL_REPOS_TEST_ENV)
    _fake_resolver(monkeypatch, {"example.com": ["93.184.216.34", "2606:2800:220:1::1"]})
    repo = GitRepo("https://example.com/org/repo.git", GitAuth(auth_type="https_token", token="t"))
    env = repo._network_env(repo._env)  # pylint: disable=protected-access

    def config(key):
        return subprocess.run(
            ["git", "config", "--get-all", key], env=env, capture_output=True, text=True, check=True
        ).stdout.strip()

    assert config("http.curloptResolve") == "example.com:443:[2606:2800:220:1::1],93.184.216.34"
    # The pin is added to the auth settings, not in place of them.
    assert config("http.followRedirects") == "false"
    assert config("http.https://example.com/.extraHeader").startswith("Authorization: Basic ")


def test_file_protocol_is_off_outside_the_test_switch(monkeypatch):
    monkeypatch.delenv(LOCAL_REPOS_TEST_ENV)
    repo = GitRepo("https://example.com/org/repo.git", GitAuth())
    protocols = repo._env["GIT_ALLOW_PROTOCOL"]  # pylint: disable=protected-access
    assert protocols.split(":") == ["https", "http", "ssh"]


@pytest.mark.parametrize(
    "auth",
    [
        GitAuth(),
        GitAuth(auth_type="ssh_key", ssh_private_key="k\n", ssh_known_hosts="h ssh-ed25519 A"),
    ],
)
def test_ssh_ignores_the_host_ssh_config_and_the_account_keys(auth):
    # The system ssh_config could set a ProxyCommand, and ssh finds the account's keys and
    # known_hosts through passwd, not HOME.
    url = "git@example.com:org/repo.git" if auth.auth_type == "ssh_key" else "https://e.com/r"
    ssh = GitRepo(url, auth)._env["GIT_SSH_COMMAND"]  # pylint: disable=protected-access
    assert ssh.startswith(
        f"ssh -F {os.devnull} -o BatchMode=yes -o IdentitiesOnly=yes -o IdentityAgent=none "
        f"-o GlobalKnownHostsFile={os.devnull}"
    )
    if auth.auth_type == "ssh_key":
        assert "StrictHostKeyChecking=yes" in ssh
    else:
        assert "IdentityFile=none" in ssh and "PubkeyAuthentication=no" in ssh


@pytest.mark.parametrize(
    "repo_url", ["git@github.com:org/repo.git", "ssh://git@github.com/org/repo.git"]
)
def test_ssh_url_without_an_ssh_key_is_refused(repo_url):
    with pytest.raises(ValueError, match="an ssh repo_url requires auth_type 'ssh_key'"):
        GitRepo(repo_url, GitAuth())


@pytest.mark.parametrize("value", ["false", "true", "no"])
def test_host_key_checking_cannot_be_turned_off(value):
    # A table option can supply any key the connection leaves unset, so no switch exists.
    with pytest.raises(ValueError, match="ssh_known_hosts is required"):
        GitAuth.from_options(
            {"auth_type": "ssh_key", "ssh_private_key": "K", "ssh_strict_host_key_checking": value}
        )
    auth = GitAuth.from_options(
        {
            "auth_type": "ssh_key",
            "ssh_private_key": "K",
            "ssh_known_hosts": "h ssh-ed25519 A",
            "ssh_strict_host_key_checking": value,
        }
    )
    ssh = GitRepo("git@h:o/r.git", auth)._env["GIT_SSH_COMMAND"]  # pylint: disable=protected-access
    assert "StrictHostKeyChecking=yes" in ssh and "StrictHostKeyChecking=no" not in ssh


def test_this_machines_own_addresses_are_refused(monkeypatch):
    # A service bound to 0.0.0.0 answers on the interface address and through the gateway.
    _fake_resolver(monkeypatch, {"node.example": ["10.0.0.5"], "gw.example": ["172.17.0.1"]})
    own = {_git_cli.ipaddress.ip_address(a) for a in ("10.0.0.5", "172.17.0.1")}
    monkeypatch.setattr(_git_cli, "local_addresses", lambda: own)
    for host in ("node.example", "gw.example"):
        with pytest.raises(ValueError, match="names a repository on this machine"):
            resolve_endpoint(f"http://{host}:18556/r")


def test_local_addresses_reads_interfaces_and_gateways(monkeypatch):
    files = {
        "/proc/net/fib_trie": [
            "Main:",
            "  +-- 0.0.0.0/0 3 0 5",
            "     |-- 10.0.0.5",
            "        /32 host LOCAL",
            "     |-- 10.0.0.255",
            "        /32 link BROADCAST",
        ],
        "/proc/net/if_inet6": ["fe800000000000000000000000000001 02 40 20 80  eth0"],
        "/proc/net/route": [
            "Iface\tDestination\tGateway",
            "eth0\t00000000\t0100000A\t0003",
            "eth0\t0000000A\t00000000\t0001",
        ],
    }
    monkeypatch.setattr(_git_cli, "_proc_lines", lambda path: files.get(path, []))
    monkeypatch.setattr(_git_cli.socket, "gethostname", lambda: "no-such-host.invalid")
    _fake_resolver(monkeypatch, {})
    found = {str(a) for a in _git_cli.local_addresses()}
    assert found == {"10.0.0.5", "fe80::1", "10.0.0.1"}


def test_server_text_in_errors_is_limited():
    text = clean_error_text("\n".join(["remote: " + "B" * 500] * 9 + ["fatal: not found"]))
    remote = [line for line in text.split("\n") if line.startswith("remote:")]
    assert len(remote) == 5 and all(len(line) <= 205 for line in remote)
    assert "4 more lines from the server not shown" in text and "fatal: not found" in text


@pytest.mark.parametrize(
    "line",
    [
        "--output=/tmp/x\trefs/heads/main",
        "-p\tHEAD",
        "not-a-sha\trefs/tags/v1",
        "ABCDEF0123456789ABCDEF0123456789ABCDEF01\trefs/heads/main",
    ],
)
def test_ls_remote_line_without_an_object_name_is_refused(line):
    # The remote writes these lines, and the shas reach git's argv.
    with pytest.raises(ValueError, match="does not start with an object name"):
        parse_ls_remote(line + "\n")


@pytest.mark.parametrize("bad", ["--all", "-p", "HEAD", "a" * 39, ""])
def test_object_names_are_checked_before_they_reach_git(bad):
    repo = GitRepo("https://example.com/org/repo.git", GitAuth())
    with pytest.raises(ValueError, match="expected a git object name"):
        repo.has_commit(bad)
    with pytest.raises(ValueError, match="expected a git object name"):
        repo.log([], ["a" * 40], [bad], 0, 10)
    with pytest.raises(ValueError, match="expected a git object name"):
        repo.log([], [bad], [], 0, 10)


def test_error_text_from_the_remote_is_cleaned():
    raw = "remote: \x1b[2J\x1b]0;pwned\x07fake\r\nline two\tok\x9b" + "x" * 5000
    text = clean_error_text(raw)
    assert "\x1b" not in text and "\x07" not in text and "\r" not in text and "\x9b" not in text
    assert "\nline two\tok" in text
    assert text.endswith(" ... (truncated)") and len(text) < 4100


def test_git_is_found_in_system_directories_when_path_leaves_them_out(monkeypatch):
    # Some Spark worker processes start with a PATH that has no /usr/bin.
    if not os.access("/usr/bin/git", os.X_OK):
        pytest.skip("needs /usr/bin/git")
    monkeypatch.setenv("PATH", "/nonexistent")
    assert _git_cli._git_binary() == "/usr/bin/git"  # pylint: disable=protected-access
    repo = GitRepo("https://example.com/org/repo.git", GitAuth())
    assert "/usr/bin" in repo._env["PATH"].split(os.pathsep)  # pylint: disable=protected-access
