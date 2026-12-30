"""Tests for the clean-build and orphan-member helpers in tools/scripts/build_wheelhouse.py."""

import importlib.util
import io
import zipfile
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[3] / "tools" / "scripts" / "build_wheelhouse.py"
_spec = importlib.util.spec_from_file_location("build_wheelhouse", SCRIPT)
build_wheelhouse = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(build_wheelhouse)


def _wheel(members):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, data in members.items():
            zf.writestr(name, data)
    return buf.getvalue()


def test_clean_build_artifacts_removes_stale_build_output(tmp_path):
    stale = tmp_path / "build" / "lib" / "pkg" / "old-notes.md"
    stale.parent.mkdir(parents=True)
    stale.write_text("left over from another branch")
    (tmp_path / "pkg.egg-info").mkdir()
    (tmp_path / "src" / "pkg.egg-info").mkdir(parents=True)
    (tmp_path / "keep.py").write_text("x = 1\n")

    build_wheelhouse.clean_build_artifacts(tmp_path)

    assert not (tmp_path / "build").exists()
    assert not (tmp_path / "pkg.egg-info").exists()
    assert not (tmp_path / "src" / "pkg.egg-info").exists()
    assert (tmp_path / "keep.py").exists()


def test_clean_build_artifacts_without_build_output_is_a_no_op(tmp_path):
    build_wheelhouse.clean_build_artifacts(tmp_path)
    assert list(tmp_path.iterdir()) == []


def test_members_without_source_finds_files_missing_from_src(tmp_path, monkeypatch):
    monkeypatch.setattr(build_wheelhouse, "PROJECT_ROOT", tmp_path)
    pkg = tmp_path / "src" / "databricks" / "acme"
    pkg.mkdir(parents=True)
    (pkg / "acme.py").write_text("")
    (pkg / "README.md").write_text("")
    wheel = _wheel(
        {
            "databricks/acme/acme.py": b"",
            "databricks/acme/README.md": b"",
            "databricks/acme/version-change-log.md": b"stale",
            "acme-0.1.0.dist-info/METADATA": b"",
        }
    )

    assert build_wheelhouse.members_without_source(wheel) == [
        "databricks/acme/version-change-log.md"
    ]


def test_members_without_source_is_empty_for_a_clean_wheel(tmp_path, monkeypatch):
    monkeypatch.setattr(build_wheelhouse, "PROJECT_ROOT", tmp_path)
    pkg = tmp_path / "src" / "databricks" / "acme"
    pkg.mkdir(parents=True)
    (pkg / "acme.py").write_text("")
    wheel = _wheel({"databricks/acme/acme.py": b"", "acme-0.1.0.dist-info/RECORD": b""})

    assert build_wheelhouse.members_without_source(wheel) == []
