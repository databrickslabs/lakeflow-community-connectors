"""
Tests for tools/scripts/build_wheelhouse.py gating logic.

The script is loaded by file path (tools/ isn't an installed package) and its
PROJECT_ROOT/SOURCES_DIR/WHEELHOUSE_DIR constants are pointed at a temporary
git repo, so changed_since / check_version_bump / process run against real
git state with build_wheel stubbed — no `python -m build` invocations.
"""

import argparse
import importlib.util
import io
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parents[3] / "tools/scripts/build_wheelhouse.py"
_spec = importlib.util.spec_from_file_location("build_wheelhouse", _SCRIPT)
build_wheelhouse = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(build_wheelhouse)

bw = build_wheelhouse

PYPROJECT = """[project]
name = "lakeflow-community-connectors-{name}"
version = "{version}"
dependencies = [
    "lakeflow-community-connectors{range}",
]
"""


def wheel_bytes(content: bytes) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("pkg/code.py", content)
    return buf.getvalue()


@pytest.fixture
def repo(tmp_path, monkeypatch):
    for args in (
        ("init", "-q"),
        ("config", "user.email", "test@example.com"),
        ("config", "user.name", "Test"),
    ):
        subprocess.run(["git", *args], cwd=tmp_path, check=True, capture_output=True)
    monkeypatch.setattr(bw, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(
        bw, "SOURCES_DIR", tmp_path / "src/databricks/labs/community_connector/sources"
    )
    monkeypatch.setattr(bw, "WHEELHOUSE_DIR", tmp_path / "wheelhouse")
    return tmp_path


def write_source(root, name="x", version="1.0.0", dep_range=">=0.1.0,<1.0", code="VALUE = 1\n"):
    pkg = bw.SOURCES_DIR / name
    pkg.mkdir(parents=True, exist_ok=True)
    (pkg / "pyproject.toml").write_text(
        PYPROJECT.format(name=name, version=version, range=dep_range)
    )
    (pkg / "code.py").write_text(code)
    (pkg / "version-change-log.md").write_text(f"## {version} — 2026-12-08 - MINOR\n")
    return pkg


def stub_build(monkeypatch, contents: bytes):
    def fake(target, outdir, no_isolation):
        wheel = outdir / bw.expected_wheel_name(bw.pyproject_path(target).read_text())
        wheel.write_bytes(contents)
        return wheel

    monkeypatch.setattr(bw, "build_wheel", fake)


def run_process(target, base=None, check=False, dry_run=False):
    args = argparse.Namespace(
        check=check, dry_run=dry_run, base=base, no_isolation=True, sources=[target]
    )
    return bw.process(target, args)


def published_wheel(root, target="x"):
    wheels = list((bw.WHEELHOUSE_DIR / target).glob("*.whl"))
    assert len(wheels) == 1
    return wheels[0]


def test_unbumped_change_keeps_published_wheel(repo, monkeypatch):
    write_source(repo)
    published = bw.WHEELHOUSE_DIR / "x"
    published.mkdir(parents=True)
    (published / "lakeflow_community_connectors_x-1.0.0-py3-none-any.whl").write_bytes(
        wheel_bytes(b"old")
    )
    subprocess.run(["git", "add", "-A"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-qm", "base"], cwd=repo, check=True, capture_output=True)

    write_source(repo, code="VALUE = 2\n")
    stub_build(monkeypatch, wheel_bytes(b"new"))

    assert run_process("x", base="HEAD") == []
    assert published_wheel(repo).read_bytes() == wheel_bytes(b"old")


def test_bumped_change_rebuilds_wheel(repo, monkeypatch):
    write_source(repo)
    published = bw.WHEELHOUSE_DIR / "x"
    published.mkdir(parents=True)
    (published / "lakeflow_community_connectors_x-1.0.0-py3-none-any.whl").write_bytes(
        wheel_bytes(b"old")
    )
    subprocess.run(["git", "add", "-A"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-qm", "base"], cwd=repo, check=True, capture_output=True)

    write_source(repo, version="1.1.0", code="VALUE = 2\n")
    stub_build(monkeypatch, wheel_bytes(b"new"))

    assert run_process("x", base="HEAD") == []
    assert published_wheel(repo).read_bytes() == wheel_bytes(b"new")


def test_unchanged_package_is_not_flagged(repo, monkeypatch):
    write_source(repo)
    published = bw.WHEELHOUSE_DIR / "x"
    published.mkdir(parents=True)
    (published / "lakeflow_community_connectors_x-1.0.0-py3-none-any.whl").write_bytes(
        wheel_bytes(b"same")
    )
    subprocess.run(["git", "add", "-A"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-qm", "base"], cwd=repo, check=True, capture_output=True)
    stub_build(monkeypatch, wheel_bytes(b"same"))

    assert run_process("x", base="HEAD", dry_run=True) == []


def test_dry_run_flags_unbumped_change(repo, monkeypatch):
    write_source(repo)
    published = bw.WHEELHOUSE_DIR / "x"
    published.mkdir(parents=True)
    (published / "lakeflow_community_connectors_x-1.0.0-py3-none-any.whl").write_bytes(
        wheel_bytes(b"old")
    )
    subprocess.run(["git", "add", "-A"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-qm", "base"], cwd=repo, check=True, capture_output=True)

    write_source(repo, code="VALUE = 2\n")
    stub_build(monkeypatch, wheel_bytes(b"new"))

    errors = run_process("x", base="HEAD", dry_run=True)
    assert len(errors) == 1
    assert "bump `version`" in errors[0]


def test_downgrade_is_an_error(repo, monkeypatch):
    write_source(repo, version="1.1.0")
    published = bw.WHEELHOUSE_DIR / "x"
    published.mkdir(parents=True)
    (published / "lakeflow_community_connectors_x-1.1.0-py3-none-any.whl").write_bytes(
        wheel_bytes(b"newer")
    )
    subprocess.run(["git", "add", "-A"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-qm", "base"], cwd=repo, check=True, capture_output=True)

    write_source(repo, version="1.0.0")
    stub_build(monkeypatch, wheel_bytes(b"older"))

    errors = run_process("x", base="HEAD", dry_run=True)
    assert len(errors) == 1
    assert "never reused or downgraded" in errors[0]
    # Write mode keeps the published (newer) wheel instead of replacing it.
    assert run_process("x", base="HEAD") == []
    assert published_wheel(repo).read_bytes() == wheel_bytes(b"newer")


def test_change_log_mismatch_is_reported(repo):
    write_source(repo)
    (bw.SOURCES_DIR / "x/version-change-log.md").write_text("## 0.1.0 — 2026-12-08 - MINOR\n")
    errors = bw.check_change_log("x")
    assert len(errors) == 1
    assert "newest entry is 0.1.0" in errors[0]


def test_framework_range_excluding_version_is_an_error(repo):
    (bw.PROJECT_ROOT / "pyproject.toml").write_text(
        '[project]\nname = "lakeflow-community-connectors"\nversion = "1.0.0"\n'
    )
    write_source(repo, dep_range=">=0.1.0,<1.0")
    errors = bw.check_framework_compatibility(["x"])
    assert len(errors) == 1
    assert "requires lakeflow-community-connectors>=0.1.0,<1.0" in errors[0]


def test_framework_range_containing_version_passes(repo):
    (bw.PROJECT_ROOT / "pyproject.toml").write_text(
        '[project]\nname = "lakeflow-community-connectors"\nversion = "0.2.0"\n'
    )
    write_source(repo, dep_range=">=0.1.0,<1.0")
    assert bw.check_framework_compatibility(["x"]) == []


def test_framework_wheel_is_not_written_when_ranges_exclude_it(repo, monkeypatch):
    (bw.PROJECT_ROOT / "pyproject.toml").write_text(
        '[project]\nname = "lakeflow-community-connectors"\nversion = "1.0.0"\n'
    )
    write_source(repo, dep_range=">=0.1.0,<1.0")
    stub_build(monkeypatch, wheel_bytes(b"framework"))
    monkeypatch.setattr(sys, "argv", ["build_wheelhouse.py", "_framework"])

    assert bw.main() == 1
    # Write mode must not publish a framework wheel the connectors can't resolve with.
    assert not (bw.WHEELHOUSE_DIR / bw.FRAMEWORK).exists()
