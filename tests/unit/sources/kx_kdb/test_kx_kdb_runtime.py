"""Tests for KDB-X / PyKX runtime setup."""

from __future__ import annotations

import base64
import hashlib
import os
import shutil
import stat
import subprocess
import sys
import types
import zipfile
from pathlib import Path, PurePosixPath

import pytest

from databricks.labs.community_connector.sources.kx_kdb import runtime as runtime_mod
from databricks.labs.community_connector.sources.kx_kdb.runtime import (
    ARM_OFFLINE_BUNDLE_NAME,
    DEFAULT_OFFLINE_BUNDLE_NAME,
    KDBX_LICENSE_FILE_PATH_OPTION,
    KDBX_OFFLINE_BUNDLE_PATH_OPTION,
    KDBX_OFFLINE_BUNDLE_SHA256_OPTION,
    PYKX_REQUIREMENT,
    UNSUPPORTED_BOOTSTRAP_OPTIONS,
    PyKxRuntimeConfig,
    build_runtime_config,
    normalize_license_directory,
)

_LICENSE = b"license-bytes"
_LICENSE_B64 = base64.b64encode(_LICENSE).decode("ascii")

# ---------------------------------------------------------------------------
# Shared fixtures and helpers
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _reset_runtime_state(monkeypatch, tmp_path):
    """Keep module caches and process environment from leaking between tests."""
    runtime_mod._PREPARED_RUNTIME_KEYS.clear()
    runtime_mod._RUNTIME_HOMES.clear()
    runtime_mod._LOADED_RUNTIME.clear()
    monkeypatch.setenv(runtime_mod._RUNTIME_ROOT_ENV, str(tmp_path / "runtime-root"))
    monkeypatch.setattr(runtime_mod, "_VOLUMES_MOUNT", PurePosixPath(tmp_path / "Volumes"))
    for name in ("HOME", "QLIC", "QHOME", "PYKX_LICENSED", "PATH", "PYTHONPATH"):
        if name in os.environ:
            monkeypatch.setenv(name, os.environ[name])
        else:
            monkeypatch.delenv(name, raising=False)
    yield
    runtime_mod._PREPARED_RUNTIME_KEYS.clear()
    runtime_mod._RUNTIME_HOMES.clear()
    runtime_mod._LOADED_RUNTIME.clear()


class _SubprocessRecorder:
    """Drop-in replacement for ``subprocess.run`` that records and replays."""

    def __init__(self, results):
        self._results = list(results)
        self.calls: list[dict] = []

    def __call__(self, args, **kwargs):
        rc, stdout, stderr = self._results.pop(0)
        self.calls.append({"args": list(args), **kwargs})
        return subprocess.CompletedProcess(args, rc, stdout=stdout, stderr=stderr)


def _volume_root(tmp_path) -> Path:
    """Return the root of the test's UC Volume under the patched mount."""
    return tmp_path / "Volumes" / "main" / "kx" / "files"


def _volume(tmp_path, *, license_file: str = "") -> Path:
    """Return a license directory inside the test's UC Volume, with ``license_file``."""
    keys = _volume_root(tmp_path) / "keys"
    keys.mkdir(parents=True, exist_ok=True)
    if license_file:
        (keys / license_file).write_bytes(b"license")
    return keys


def _make_bundle(path: Path, *, with_installer: bool = True) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w") as archive:
        if with_installer:
            archive.writestr("install_kdb.sh", "#!/bin/bash\necho stub\n")
        archive.writestr("notes.txt", "bundle stub")
    return path


def _offline_config(tmp_path, **overrides) -> PyKxRuntimeConfig:
    bundle = _make_bundle(_volume_root(tmp_path) / "kdbx" / DEFAULT_OFFLINE_BUNDLE_NAME)
    values = {
        "license_directory": str(_volume(tmp_path)),
        "license_b64": _LICENSE_B64,
        "offline_bundle_path": str(bundle),
    }
    values.update(overrides)
    values.setdefault("offline_bundle_sha256", _digest(values["offline_bundle_path"]))
    return PyKxRuntimeConfig(**values)


def _digest(path) -> str | None:
    """Return the SHA-256 of ``path``, or None if it is not a file."""
    path = Path(str(path))
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None


# ---------------------------------------------------------------------------
# build_runtime_config
# ---------------------------------------------------------------------------


def test_normalize_license_directory_accepts_folder_or_file_path(tmp_path):
    keys = _volume(tmp_path)
    (keys / "kc.lic").write_bytes(_LICENSE)
    dotted = _volume_root(tmp_path) / "keys.prod"
    dotted.mkdir()

    assert normalize_license_directory(f"{keys}/") == str(keys)
    assert normalize_license_directory(str(keys / "kc.lic")) == str(keys)
    assert normalize_license_directory(str(dotted)) == str(dotted)


def test_bundle_probe_is_off_when_the_license_path_is_not_in_a_uc_volume(tmp_path):
    keys = tmp_path / "keys"
    keys.mkdir()
    (keys / "kc.lic").write_bytes(_LICENSE)
    _make_bundle(keys / DEFAULT_OFFLINE_BUNDLE_NAME)

    config = build_runtime_config({"license_volume_path": str(keys)})

    assert config.offline_bundle_path is None and config.uses_offline_bundle is False


def test_without_a_bundle_the_runtime_must_be_preinstalled():
    config = build_runtime_config({"license_volume_path": "/Volumes/main/kx/files/keys/"})

    assert config.license_directory == "/Volumes/main/kx/files/keys"
    assert config.uses_offline_bundle is False
    assert config.license_b64 is None
    assert config.offline_bundle_path is None


@pytest.mark.parametrize("option", UNSUPPORTED_BOOTSTRAP_OPTIONS)
def test_removed_bootstrap_options_are_rejected_without_echoing_values(option):
    with pytest.raises(ValueError, match="are not supported") as excinfo:
        build_runtime_config(
            {"license_volume_path": "/Volumes/main/kx/files/keys", option: "SENTINEL-VALUE"}
        )

    assert option in str(excinfo.value)
    assert "SENTINEL-VALUE" not in str(excinfo.value)


def test_explicit_license_file_is_read_without_a_bundle(tmp_path):
    keys = _volume(tmp_path)
    (keys / "kc.lic").write_bytes(_LICENSE)

    config = build_runtime_config(
        {
            "license_volume_path": str(keys),
            KDBX_LICENSE_FILE_PATH_OPTION: str(keys / "kc.lic"),
        }
    )

    assert config.license_b64 == _LICENSE_B64
    assert config.uses_offline_bundle is False


def test_missing_explicit_license_file_is_an_error(tmp_path):
    keys = _volume(tmp_path)

    with pytest.raises(ValueError, match="No KX license file"):
        build_runtime_config(
            {
                "license_volume_path": str(keys),
                KDBX_LICENSE_FILE_PATH_OPTION: str(keys / "kc.lic"),
            }
        )


def test_explicit_bundle_pins_its_identity_and_reads_the_license_directory(tmp_path):
    keys = _volume(tmp_path)
    (keys / "kc.lic").write_bytes(_LICENSE)
    bundle = _make_bundle(_volume_root(tmp_path) / "bundles" / "custom.zip")

    config = build_runtime_config(
        {
            "license_volume_path": str(keys),
            KDBX_OFFLINE_BUNDLE_PATH_OPTION: str(bundle),
            KDBX_OFFLINE_BUNDLE_SHA256_OPTION: _digest(bundle),
        }
    )

    assert config.uses_offline_bundle is True
    assert config.offline_bundle_path == str(bundle)
    assert config.offline_bundle_sha256 == _digest(bundle)
    assert config.license_b64 == _LICENSE_B64
    assert config.license_file_name == "kc.lic"


def test_bundle_without_a_license_is_an_error(tmp_path):
    keys = _volume(tmp_path)
    bundle = _make_bundle(keys / DEFAULT_OFFLINE_BUNDLE_NAME)

    with pytest.raises(ValueError, match="No KX license file"):
        build_runtime_config(
            {"license_volume_path": str(keys), KDBX_OFFLINE_BUNDLE_SHA256_OPTION: _digest(bundle)}
        )


def test_a_bundle_without_its_sha256_is_rejected(tmp_path):
    keys = _volume(tmp_path)
    (keys / "kc.lic").write_bytes(_LICENSE)
    _make_bundle(keys / DEFAULT_OFFLINE_BUNDLE_NAME)

    with pytest.raises(ValueError, match="kdbx_offline_bundle_sha256 is required"):
        build_runtime_config({"license_volume_path": str(keys)})


def test_an_install_without_a_pinned_digest_is_refused(tmp_path):
    config = _offline_config(tmp_path, offline_bundle_sha256=None)
    workdir = tmp_path / "work"
    workdir.mkdir()

    with pytest.raises(RuntimeError, match="no pinned kdbx_offline_bundle_sha256"):
        runtime_mod._localize_offline_bundle(config, workdir)


def test_bundle_is_probed_next_to_the_license_directory(tmp_path):
    keys = _volume(tmp_path)
    (keys / "kc.lic").write_bytes(_LICENSE)
    bundle = _make_bundle(keys / DEFAULT_OFFLINE_BUNDLE_NAME)

    config = build_runtime_config(
        {"license_volume_path": str(keys), KDBX_OFFLINE_BUNDLE_SHA256_OPTION: _digest(bundle)}
    )

    assert config.offline_bundle_path == str(bundle)


def test_bundle_is_probed_in_the_sibling_kdbx_directory(tmp_path):
    keys = _volume(tmp_path)
    (keys / "kc.lic").write_bytes(_LICENSE)
    bundle = _make_bundle(_volume_root(tmp_path) / "kdbx" / DEFAULT_OFFLINE_BUNDLE_NAME)

    config = build_runtime_config(
        {"license_volume_path": str(keys), KDBX_OFFLINE_BUNDLE_SHA256_OPTION: _digest(bundle)}
    )

    assert config.offline_bundle_path == str(bundle)


def test_bundle_probe_stays_inside_the_license_volume(monkeypatch):
    monkeypatch.setattr(runtime_mod, "_VOLUMES_MOUNT", PurePosixPath("/Volumes"))
    candidates = runtime_mod._offline_bundle_candidates(Path("/Volumes/main/kx/files"))
    root = runtime_mod._license_volume_root("/Volumes/main/kx/files")

    inside = [str(path) for path in candidates if runtime_mod._volume_contains(root, str(path))]

    assert inside and all(path.startswith("/Volumes/main/kx/files/") for path in inside)
    assert any(str(path).startswith("/Volumes/main/kx/kdbx/") for path in candidates)


def test_probe_prefers_the_arm_bundle_on_arm64(monkeypatch, tmp_path):
    keys = _volume(tmp_path)
    _make_bundle(_volume_root(tmp_path) / "kdbx" / DEFAULT_OFFLINE_BUNDLE_NAME)
    arm_bundle = _make_bundle(_volume_root(tmp_path) / "kdbx" / ARM_OFFLINE_BUNDLE_NAME)
    monkeypatch.setattr(runtime_mod.platform, "machine", lambda: "aarch64")

    assert runtime_mod._probe_offline_bundle(str(keys)) == str(arm_bundle)


def test_probe_swallows_filesystem_errors(monkeypatch, tmp_path):
    def _raise(self):
        raise OSError("permission denied")

    monkeypatch.setattr(Path, "is_file", _raise)
    assert runtime_mod._probe_offline_bundle(str(_volume(tmp_path))) == ""


def test_sha256_option_is_validated(tmp_path):
    keys = _volume(tmp_path)
    (keys / "kc.lic").write_bytes(_LICENSE)
    bundle = _make_bundle(keys / DEFAULT_OFFLINE_BUNDLE_NAME)
    digest = hashlib.sha256(bundle.read_bytes()).hexdigest()

    config = build_runtime_config(
        {"license_volume_path": str(keys), KDBX_OFFLINE_BUNDLE_SHA256_OPTION: digest.upper()}
    )
    assert config.offline_bundle_sha256 == digest

    with pytest.raises(ValueError, match="64"):
        build_runtime_config(
            {"license_volume_path": str(keys), KDBX_OFFLINE_BUNDLE_SHA256_OPTION: "abc"}
        )


def test_sha256_without_a_bundle_is_an_error(tmp_path):
    with pytest.raises(ValueError, match="no offline KDB-X bundle"):
        build_runtime_config(
            {
                "license_volume_path": str(_volume(tmp_path)),
                KDBX_OFFLINE_BUNDLE_SHA256_OPTION: "0" * 64,
            }
        )


def test_k4_license_file_selects_the_k4_license_name(tmp_path):
    keys = _volume(tmp_path)
    (keys / "k4.lic").write_bytes(_LICENSE)
    bundle = _make_bundle(keys / DEFAULT_OFFLINE_BUNDLE_NAME)

    config = build_runtime_config(
        {"license_volume_path": str(keys), KDBX_OFFLINE_BUNDLE_SHA256_OPTION: _digest(bundle)}
    )

    assert config.license_file_name == "k4.lic"


def test_unknown_license_kind_is_rejected():
    with pytest.raises(ValueError, match="kdbx_license_kind"):
        build_runtime_config({"license_volume_path": "/tmp/lic", "kdbx_license_kind": "personal"})


# ---------------------------------------------------------------------------
# prepare_pykx
# ---------------------------------------------------------------------------


def _stub_import(monkeypatch, *, missing: bool = False):
    imports: list[str] = []
    fake_pykx = types.SimpleNamespace(__name__="pykx")
    monkeypatch.delitem(sys.modules, "pykx", raising=False)

    def _import_module(name):
        imports.append(name)
        if missing:
            error = ModuleNotFoundError("No module named 'pykx'")
            error.name = "pykx"
            raise error
        return fake_pykx

    monkeypatch.setattr(runtime_mod.importlib, "import_module", _import_module)
    return fake_pykx, imports


def test_preinstalled_runtime_imports_pykx_without_installing(monkeypatch, tmp_path):
    fake_pykx, imports = _stub_import(monkeypatch)
    monkeypatch.setattr(runtime_mod, "_install_once", lambda *_: pytest.fail("no install"))
    keys = _volume(tmp_path, license_file="kc.lic")

    result = runtime_mod.prepare_pykx(PyKxRuntimeConfig(license_directory=str(keys)))

    assert result is fake_pykx
    assert imports == ["pykx"]
    assert os.environ["QLIC"] == str(keys)
    assert os.environ["PYKX_LICENSED"] == "true"
    assert not (tmp_path / "runtime-root").exists()


def test_offline_runtime_installs_and_sets_the_environment_once_per_process(monkeypatch, tmp_path):
    _stub_import(monkeypatch)
    installs: list[Path] = []
    applies: list[Path | None] = []
    monkeypatch.setattr(runtime_mod, "_install_once", lambda _config, home: installs.append(home))
    original_apply = runtime_mod._apply_pykx_environment
    monkeypatch.setattr(
        runtime_mod,
        "_apply_pykx_environment",
        lambda config, home: applies.append(home) or original_apply(config, home),
    )
    config = _offline_config(tmp_path)

    runtime_mod.prepare_pykx(config)
    runtime_mod.prepare_pykx(config)

    assert len(installs) == 1
    assert applies == installs


def test_home_points_at_the_install_only_while_pykx_is_imported(monkeypatch, tmp_path):
    monkeypatch.setattr(runtime_mod, "_install_once", lambda *_: None)
    monkeypatch.setenv("HOME", "/root")
    monkeypatch.delitem(sys.modules, "pykx", raising=False)
    homes_at_import = []

    def _import_module(name):
        homes_at_import.append(os.environ["HOME"])
        return types.SimpleNamespace(__name__=name)

    monkeypatch.setattr(runtime_mod.importlib, "import_module", _import_module)
    config = _offline_config(tmp_path)

    runtime_mod.prepare_pykx(config)

    assert homes_at_import == [str(runtime_mod._runtime_home(config))]
    assert os.environ["HOME"] == "/root"


def test_home_is_restored_when_the_import_fails(monkeypatch, tmp_path):
    monkeypatch.setattr(runtime_mod, "_install_once", lambda *_: None)
    monkeypatch.setenv("HOME", "/root")
    monkeypatch.delitem(sys.modules, "pykx", raising=False)

    def _import_module(_name):
        raise RuntimeError("Failed to initialize embedded q")

    monkeypatch.setattr(runtime_mod.importlib, "import_module", _import_module)

    with pytest.raises(RuntimeError, match="embedded q"):
        runtime_mod.prepare_pykx(_offline_config(tmp_path))
    assert os.environ["HOME"] == "/root"


def test_preinstalled_runtime_keeps_home(monkeypatch, tmp_path):
    _stub_import(monkeypatch)
    monkeypatch.setenv("HOME", "/home/user")

    keys = _volume(tmp_path, license_file="kc.lic")
    runtime_mod.prepare_pykx(PyKxRuntimeConfig(license_directory=str(keys)))

    assert os.environ["HOME"] == "/home/user"


def test_missing_pykx_names_the_pipeline_requirement(monkeypatch, tmp_path):
    _stub_import(monkeypatch, missing=True)
    monkeypatch.setattr(runtime_mod.subprocess, "run", _SubprocessRecorder([]))

    keys = _volume(tmp_path, license_file="k4.lic")
    with pytest.raises(RuntimeError, match=PYKX_REQUIREMENT.replace(".", r"\.")):
        runtime_mod.prepare_pykx(PyKxRuntimeConfig(license_directory=str(keys)))


def test_a_license_directory_without_a_license_fails_before_pykx_starts(monkeypatch, tmp_path):
    _, imports = _stub_import(monkeypatch)
    monkeypatch.delenv("QLIC", raising=False)

    with pytest.raises(RuntimeError, match="No KX license file .* license_volume_path"):
        runtime_mod.prepare_pykx(PyKxRuntimeConfig(license_directory=str(_volume(tmp_path))))
    assert imports == []
    assert "QLIC" not in os.environ


def test_missing_pykx_outside_a_volume_says_the_license_path_must_be_in_one(monkeypatch, tmp_path):
    _stub_import(monkeypatch, missing=True)
    keys = tmp_path / "keys"
    keys.mkdir()
    (keys / "kc.lic").write_bytes(b"license")

    with pytest.raises(RuntimeError, match="is not inside a Unity Catalog Volume"):
        runtime_mod.prepare_pykx(PyKxRuntimeConfig(license_directory=str(keys)))


def test_a_second_runtime_in_the_same_process_raises(monkeypatch, tmp_path):
    fake_pykx, _ = _stub_import(monkeypatch)
    keys = _volume(tmp_path, license_file="kc.lic")
    runtime_mod.prepare_pykx(PyKxRuntimeConfig(license_directory=str(keys)))
    monkeypatch.setitem(sys.modules, "pykx", fake_pykx)
    qlic = os.environ["QLIC"]
    other = _volume_root(tmp_path) / "other"
    other.mkdir()
    (other / "kc.lic").write_bytes(b"another license")

    with pytest.raises(RuntimeError, match="already loaded in this Python process"):
        runtime_mod.prepare_pykx(PyKxRuntimeConfig(license_directory=str(other)))
    assert os.environ["QLIC"] == qlic
    # The same runtime keeps working.
    assert runtime_mod.prepare_pykx(PyKxRuntimeConfig(license_directory=str(keys))) is fake_pykx


def test_without_staged_wheels_a_missing_pykx_raises_and_installs_nothing(monkeypatch, tmp_path):
    _stub_import(monkeypatch, missing=True)
    monkeypatch.setattr(runtime_mod, "_install_once", lambda *_: None)
    recorder = _SubprocessRecorder([])
    monkeypatch.setattr(runtime_mod.subprocess, "run", recorder)

    with pytest.raises(RuntimeError, match="stage the wheels of pykx==4.0.0b5, toml"):
        runtime_mod.prepare_pykx(_offline_config(tmp_path))
    assert recorder.calls == []


def test_pykx_wheels_are_found_next_to_the_license_directory_inside_the_volume(tmp_path):
    keys = _volume(tmp_path)
    (keys / "kc.lic").write_bytes(_LICENSE)
    wheels = _volume_root(tmp_path) / "pykx"
    wheels.mkdir()

    config = build_runtime_config({"license_volume_path": str(keys)})
    assert config.pykx_wheel_directory == str(wheels)

    outside = tmp_path / "keys"
    (tmp_path / "pykx").mkdir()
    outside.mkdir()
    assert build_runtime_config({"license_volume_path": str(outside)}).pykx_wheel_directory is None


def _stub_import_missing_until_installed(monkeypatch):
    fake_pykx = types.SimpleNamespace(__name__="pykx")
    monkeypatch.delitem(sys.modules, "pykx", raising=False)
    # Drop a real install's directory, so the test also runs where PyKX was installed.
    monkeypatch.setattr(sys, "path", [entry for entry in sys.path if not entry.endswith("pykx_pkgs")])

    def _import_module(name):
        if not any(entry.endswith("pykx_pkgs") for entry in sys.path):
            error = ModuleNotFoundError("No module named 'pykx'")
            error.name = "pykx"
            raise error
        return fake_pykx

    monkeypatch.setattr(runtime_mod.importlib, "import_module", _import_module)
    return fake_pykx


def _wheel_config(tmp_path, monkeypatch, *, extra=()):
    """Stage fake pykx, toml and dill wheels and pin their digests."""
    wheels = _volume_root(tmp_path) / "pykx"
    wheels.mkdir(parents=True, exist_ok=True)
    pinned = []
    for requirement in ("pykx==4.0.0b5", "toml==0.10.2", "dill==0.4.1"):
        name = requirement.replace("==", "-") + "-py3-none-any.whl"
        (wheels / name).write_bytes(name.encode())
        pinned.append((requirement, (hashlib.sha256(name.encode()).hexdigest(),)))
    for name, content in extra:
        (wheels / name).write_bytes(content)
    monkeypatch.setattr(runtime_mod, "PYKX_WHEEL_REQUIREMENTS", tuple(pinned))
    return _offline_config(tmp_path, pykx_wheel_directory=str(wheels))


class _FakePip:
    """Fake ``subprocess.run`` for pip: records each call and what it could install."""

    def __init__(self, results):
        self._results = list(results)
        self.calls: list[dict] = []

    def __call__(self, args, **kwargs):
        rc, stdout, stderr = self._results.pop(0)
        links = Path(args[args.index("--find-links") + 1])
        self.calls.append(
            {
                "args": list(args),
                "offered": sorted(p.name for p in links.iterdir()),
                "requirements": Path(args[args.index("-r") + 1]).read_text().splitlines(),
                **kwargs,
            }
        )
        if rc == 0:
            (Path(args[args.index("--target") + 1]) / "pykx").mkdir(parents=True)
        return subprocess.CompletedProcess(args, rc, stdout=stdout, stderr=stderr)


def test_staged_pykx_wheels_install_once_per_node_without_an_index(monkeypatch, tmp_path):
    fake_pykx = _stub_import_missing_until_installed(monkeypatch)
    monkeypatch.setattr(runtime_mod, "_install_once", lambda *_: None)
    monkeypatch.setenv("PYTHONPATH", "/databricks/jars/protected.jar")
    monkeypatch.setenv("PYTHONHOME", "/databricks/python")
    monkeypatch.setenv("PIP_INDEX_URL", "https://index.example/simple")
    monkeypatch.setenv("PIP_FIND_LINKS", "/tmp/other-wheels")
    monkeypatch.setenv("KDB_LICENSE_B64", _LICENSE_B64)
    pip = _FakePip([(0, "", "")])
    monkeypatch.setattr(runtime_mod.subprocess, "run", pip)
    config = _wheel_config(tmp_path, monkeypatch)

    assert runtime_mod.prepare_pykx(config) is fake_pykx
    # A second Python worker on the same node.
    runtime_mod._PREPARED_RUNTIME_KEYS.clear()
    runtime_mod._RUNTIME_HOMES.clear()
    monkeypatch.setattr(sys, "path", [p for p in sys.path if not p.endswith("pykx_pkgs")])
    assert runtime_mod.prepare_pykx(config) is fake_pykx

    assert len(pip.calls) == 1
    call = pip.calls[0]
    args = call["args"]
    home = runtime_mod._runtime_home(config)
    assert args[:4] == [sys.executable, "-I", "-m", "pip"]
    for flag in ("--no-index", "--no-deps", "--only-binary=:all:", "--require-hashes"):
        assert flag in args
    # pip reads owner-only local copies, never the Volume directory itself.
    assert args[args.index("--find-links") + 1] == str(home / runtime_mod._PYKX_WHEEL_WORKDIR)
    assert not (home / runtime_mod._PYKX_WHEEL_WORKDIR).exists()
    assert len(call["offered"]) == 3
    assert args[args.index("--target") + 1] == str(home / "pykx_pkgs")
    assert [line.split()[0] for line in call["requirements"]] == [
        requirement for requirement, _ in runtime_mod.PYKX_WHEEL_REQUIREMENTS
    ]
    assert all(" --hash=sha256:" in line for line in call["requirements"])
    env = call["env"]
    assert env["PIP_CONFIG_FILE"] == os.devnull
    # The same allow-list as install_kdb.sh, so nothing else reaches pip.
    assert set(env) <= runtime_mod._INSTALLER_ENV_ALLOWLIST | {"HOME", "TERM", "PIP_CONFIG_FILE"}
    # Named, so the test fails if one of them is ever added to the allow-list.
    for name in ("PIP_INDEX_URL", "PIP_FIND_LINKS", "PYTHONPATH", "PYTHONHOME", "KDB_LICENSE_B64"):
        assert name not in env
    assert env["HOME"] == str(home)
    assert _LICENSE_B64 not in env.values()
    assert "--no-cache-dir" in args
    assert call["stdin"] is subprocess.DEVNULL
    target = str(home / "pykx_pkgs")
    assert sys.path[-1] == target
    # PyKX imports itself in a child process while it initializes embedded q.
    assert os.environ["PYTHONPATH"] == f"/databricks/jars/protected.jar{os.pathsep}{target}"


def test_staged_wheels_with_an_unpinned_digest_are_never_offered_to_pip(
    monkeypatch, tmp_path, caplog
):
    _stub_import_missing_until_installed(monkeypatch)
    monkeypatch.setattr(runtime_mod, "_install_once", lambda *_: None)
    pip = _FakePip([(0, "", "")])
    monkeypatch.setattr(runtime_mod.subprocess, "run", pip)
    config = _wheel_config(
        tmp_path,
        monkeypatch,
        extra=[
            ("pykx-4.0.0b5-cp312-cp312-manylinux2014_aarch64.whl", b"tampered"),
            ("numpy-2.0.0-py3-none-any.whl", b"unrelated"),
        ],
    )

    with caplog.at_level("WARNING"):
        runtime_mod.prepare_pykx(config)

    assert pip.calls[0]["offered"] == [
        "dill-0.4.1-py3-none-any.whl",
        "pykx-4.0.0b5-py3-none-any.whl",
        "toml-0.10.2-py3-none-any.whl",
    ]
    assert "skip_unpinned_wheel file=pykx-4.0.0b5-cp312" in caplog.text


def test_a_pykx_install_missing_from_disk_is_installed_again(monkeypatch, tmp_path):
    _stub_import_missing_until_installed(monkeypatch)
    monkeypatch.setattr(runtime_mod, "_install_once", lambda *_: None)
    pip = _FakePip([(0, "", ""), (0, "", "")])
    monkeypatch.setattr(runtime_mod.subprocess, "run", pip)
    config = _wheel_config(tmp_path, monkeypatch)
    runtime_mod.prepare_pykx(config)
    home = runtime_mod._runtime_home(config)

    shutil.rmtree(home / "pykx_pkgs")
    runtime_mod._PREPARED_RUNTIME_KEYS.clear()
    monkeypatch.setattr(sys, "path", [p for p in sys.path if not p.endswith("pykx_pkgs")])
    runtime_mod.prepare_pykx(config)

    assert len(pip.calls) == 2


def test_changing_the_pinned_wheels_changes_the_install_directory(monkeypatch, tmp_path):
    config = _wheel_config(tmp_path, monkeypatch)
    before = runtime_mod._runtime_key(config)

    monkeypatch.setattr(
        runtime_mod,
        "PYKX_WHEEL_REQUIREMENTS",
        (("pykx==4.0.1", ("0" * 64,)), *runtime_mod.PYKX_WHEEL_REQUIREMENTS[1:]),
    )

    assert runtime_mod._runtime_key(config) != before


def test_a_failed_pykx_wheel_install_is_reported_and_retried(monkeypatch, tmp_path):
    _stub_import_missing_until_installed(monkeypatch)
    monkeypatch.setattr(runtime_mod, "_install_once", lambda *_: None)
    pip = _FakePip([(1, "", "hash mismatch"), (0, "", "")])
    monkeypatch.setattr(runtime_mod.subprocess, "run", pip)
    config = _wheel_config(tmp_path, monkeypatch)

    with pytest.raises(RuntimeError, match="Failed to install pykx==4.0.0b5.*hash mismatch"):
        runtime_mod.prepare_pykx(config)
    runtime_mod.prepare_pykx(config)

    assert len(pip.calls) == 2


def test_a_missing_license_file_fails_early():
    with pytest.raises(ValueError, match="does not exist"):
        normalize_license_directory("/Volumes/main/kx/files/keys/kc.lic")


def test_failed_install_is_retried_on_the_next_call(monkeypatch, tmp_path):
    _stub_import(monkeypatch)
    attempts = []

    def _install(_config, _home):
        attempts.append(1)
        if len(attempts) == 1:
            raise RuntimeError("install failed")

    monkeypatch.setattr(runtime_mod, "_install_once", _install)
    config = _offline_config(tmp_path)

    with pytest.raises(RuntimeError, match="install failed"):
        runtime_mod.prepare_pykx(config)
    runtime_mod.prepare_pykx(config)

    assert len(attempts) == 2


# ---------------------------------------------------------------------------
# Runtime home and once-per-node install
# ---------------------------------------------------------------------------


def test_runtime_home_is_shared_per_configuration_and_owner_only(tmp_path):
    config = _offline_config(tmp_path)
    first = runtime_mod._runtime_home(config)
    runtime_mod._RUNTIME_HOMES.clear()
    again = runtime_mod._runtime_home(config)
    other_license = runtime_mod._runtime_home(
        PyKxRuntimeConfig(**{**config.__dict__, "license_b64": "b3RoZXI="})
    )
    other_bundle = runtime_mod._runtime_home(
        PyKxRuntimeConfig(**{**config.__dict__, "offline_bundle_sha256": "0" * 64})
    )

    assert first == again
    assert len({first, other_license, other_bundle}) == 3
    assert first.parent == tmp_path / "runtime-root"
    assert first.name.startswith(f"kdbx-{os.getuid()}-")
    assert stat.S_IMODE(first.stat().st_mode) == 0o700


@pytest.mark.parametrize("unsafe", ["group_writable", "symlink"])
def test_runtime_home_falls_back_to_a_private_directory(monkeypatch, tmp_path, unsafe):
    config = _offline_config(tmp_path)
    shared = (
        tmp_path / "runtime-root" / f"kdbx-{os.getuid()}-{runtime_mod._runtime_key(config)[:16]}"
    )
    shared.parent.mkdir(parents=True)
    if unsafe == "symlink":
        target = tmp_path / "elsewhere"
        target.mkdir(mode=0o700)
        shared.symlink_to(target, target_is_directory=True)
    else:
        shared.mkdir()
        shared.chmod(0o770)
    private = tmp_path / "private"
    monkeypatch.setattr(runtime_mod.tempfile, "mkdtemp", lambda prefix: str(private))

    assert runtime_mod._runtime_home(config) == private


def test_install_once_installs_once_per_node(monkeypatch, tmp_path):
    installs = []
    monkeypatch.setattr(
        runtime_mod, "_install_kdbx_offline", lambda _config, home: installs.append(home)
    )
    config = _offline_config(tmp_path)
    home = runtime_mod._runtime_home(config)

    runtime_mod._install_once(config, home)
    # A second Python worker on the same node.
    runtime_mod._RUNTIME_HOMES.clear()
    runtime_mod._install_once(config, runtime_mod._runtime_home(config))

    assert installs == [home]
    assert (home / runtime_mod._INSTALL_MARKER).is_file()
    assert (home / ".install.lock").is_file()


@pytest.mark.parametrize("which", ["kdbx", "pykx"])
def test_a_process_waiting_on_the_lock_sees_the_marker_written_meanwhile(
    monkeypatch, tmp_path, which
):
    import fcntl
    import threading

    installs = []
    monkeypatch.setattr(
        runtime_mod, "_install_kdbx_offline", lambda _config, home: installs.append(home)
    )
    monkeypatch.setattr(
        runtime_mod,
        "_run_pip_wheel_install",
        lambda _config, home, _wheels, _target: installs.append(home),
    )
    monkeypatch.setattr(sys, "path", list(sys.path))
    waiting = threading.Event()
    real_sleep = runtime_mod.time.sleep

    def _sleep(_seconds):
        waiting.set()
        real_sleep(0.01)

    monkeypatch.setattr(runtime_mod.time, "sleep", _sleep)
    config = _wheel_config(tmp_path, monkeypatch)
    home = runtime_mod._runtime_home(config)
    install, marker = {
        "kdbx": (runtime_mod._install_once, runtime_mod._INSTALL_MARKER),
        "pykx": (runtime_mod._install_pykx_wheels, runtime_mod._PYKX_MARKER),
    }[which]
    holder = os.open(home / ".install.lock", os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(holder, fcntl.LOCK_EX)
    worker = threading.Thread(target=install, args=(config, home))
    try:
        worker.start()
        assert waiting.wait(timeout=10), "the worker never waited on the node lock"
        # Another process completes its install while this one waits.
        (home / "pykx_pkgs" / "pykx").mkdir(parents=True)
        (home / marker).write_text("installed\n", encoding="utf-8")
    finally:
        os.close(holder)
    worker.join(timeout=10)

    assert not worker.is_alive()
    assert installs == []


def test_install_once_discards_a_partial_install(monkeypatch, tmp_path):
    config = _offline_config(tmp_path)
    home = runtime_mod._runtime_home(config)
    (home / ".kx" / "bin").mkdir(parents=True)
    (home / ".kx" / "bin" / "stale").write_text("partial")
    seen = []
    monkeypatch.setattr(
        runtime_mod,
        "_install_kdbx_offline",
        lambda _config, home: seen.append(sorted(p.name for p in (home / ".kx").iterdir())),
    )

    runtime_mod._install_once(config, home)

    assert seen == [[]]


def test_node_lock_times_out_while_another_process_holds_it(tmp_path):
    import fcntl

    home = runtime_mod._runtime_home(_offline_config(tmp_path))
    holder = os.open(home / ".install.lock", os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(holder, fcntl.LOCK_EX)
    try:
        with pytest.raises(TimeoutError, match="another process on this node"):
            with runtime_mod._node_lock(home, timeout=0):
                pass
    finally:
        os.close(holder)

    with runtime_mod._node_lock(home, timeout=0):
        pass


def test_offline_install_discards_a_stale_work_directory(monkeypatch, tmp_path):
    monkeypatch.setattr(runtime_mod.subprocess, "run", _SubprocessRecorder([(0, "", "")]))
    config = _offline_config(tmp_path)
    home = runtime_mod._runtime_home(config)
    stale = home / runtime_mod._INSTALL_WORKDIR / "bundle" / "leftover"
    stale.parent.mkdir(parents=True)
    stale.write_text("from a killed install")

    runtime_mod._install_kdbx_offline(config, home)

    assert not (home / runtime_mod._INSTALL_WORKDIR).exists()


def test_license_is_replaced_atomically(monkeypatch, tmp_path):
    config = _offline_config(tmp_path)
    home = runtime_mod._runtime_home(config)
    license_file = home / "qlic" / "kc.lic"
    license_file.parent.mkdir(mode=0o700)
    license_file.write_bytes(b"old license")
    replaced = []
    original_replace = runtime_mod.os.replace
    monkeypatch.setattr(
        runtime_mod.os,
        "replace",
        lambda src, dst: replaced.append((Path(src).name, Path(dst))) or original_replace(src, dst),
    )

    runtime_mod._materialize_license(config, home)

    assert replaced == [(f".kc.lic.{os.getpid()}.tmp", license_file)]
    assert license_file.read_bytes() == _LICENSE
    assert stat.S_IMODE(license_file.stat().st_mode) == 0o600
    assert sorted(p.name for p in license_file.parent.iterdir()) == ["kc.lic"]


def test_failed_install_leaves_no_marker(monkeypatch, tmp_path):
    config = _offline_config(tmp_path)
    home = runtime_mod._runtime_home(config)

    def _fail(_config, _home):
        raise RuntimeError("boom")

    monkeypatch.setattr(runtime_mod, "_install_kdbx_offline", _fail)

    with pytest.raises(RuntimeError, match="boom"):
        runtime_mod._install_once(config, home)
    assert not (home / runtime_mod._INSTALL_MARKER).exists()


# ---------------------------------------------------------------------------
# Offline install
# ---------------------------------------------------------------------------


def test_offline_install_runs_the_bundle_installer(monkeypatch, tmp_path):
    monkeypatch.setenv("TERM", "unknown")
    recorder = _SubprocessRecorder([(0, "ok", "")])
    monkeypatch.setattr(runtime_mod.subprocess, "run", recorder)
    config = _offline_config(tmp_path)
    home = runtime_mod._runtime_home(config)

    runtime_mod._install_kdbx_offline(config, home)

    call = recorder.calls[0]
    assert call["args"][0] == "bash"
    assert Path(call["args"][1]).name == "install_kdb.sh"
    # `-y` keeps install_kdb.sh from waiting on a prompt no one will answer.
    assert call["args"][2:4] == ["--offline", "-y"]
    assert call["args"][-2:] == ["--b64lic", _LICENSE_B64]
    assert call["env"]["HOME"] == str(home)
    # An inherited TERM=unknown makes tput inside install_kdb.sh abort.
    assert call["env"]["TERM"] == "dumb"
    assert call["timeout"] == 1200
    assert call["stdin"] is subprocess.DEVNULL
    assert list(home.iterdir()) == []


def test_offline_install_reports_installer_failures(monkeypatch, tmp_path):
    recorder = _SubprocessRecorder([(7, "stdout-trail", "stderr-trail")])
    monkeypatch.setattr(runtime_mod.subprocess, "run", recorder)
    config = _offline_config(tmp_path)

    with pytest.raises(
        RuntimeError, match=r"install_kdb.sh --offline failed.*stdout-trail.*stderr-trail"
    ):
        runtime_mod._install_kdbx_offline(config, runtime_mod._runtime_home(config))


def test_offline_install_requires_the_installer_in_the_bundle(tmp_path):
    bundle = _make_bundle(
        _volume_root(tmp_path) / "kdbx" / "no-installer.zip", with_installer=False
    )
    config = _offline_config(tmp_path, offline_bundle_path=str(bundle))

    with pytest.raises(RuntimeError, match="install_kdb.sh"):
        runtime_mod._install_kdbx_offline(config, runtime_mod._runtime_home(config))


def test_offline_install_rejects_an_invalid_zip(tmp_path):
    bogus = _volume_root(tmp_path) / "kdbx" / "bogus.zip"
    bogus.parent.mkdir(parents=True)
    bogus.write_text("not a zip")
    config = _offline_config(tmp_path, offline_bundle_path=str(bogus))

    with pytest.raises(RuntimeError, match="not a valid zip"):
        runtime_mod._install_kdbx_offline(config, runtime_mod._runtime_home(config))


def test_missing_bundle_cannot_be_localized(monkeypatch, tmp_path):
    monkeypatch.setattr(
        runtime_mod, "_copy_with_dbutils", lambda *_: (_ for _ in ()).throw(RuntimeError("no"))
    )
    config = _offline_config(
        tmp_path,
        offline_bundle_path=str(_volume_root(tmp_path) / "missing.zip"),
    )

    with pytest.raises(RuntimeError, match="could not be localized"):
        runtime_mod._localize_offline_bundle(config, tmp_path)


def test_a_bundle_replaced_after_its_digest_was_pinned_is_rejected(tmp_path):
    config = _offline_config(tmp_path)
    Path(config.offline_bundle_path).write_bytes(b"replaced bundle")
    workdir = tmp_path / "work"
    workdir.mkdir()

    with pytest.raises(RuntimeError, match="does not match kdbx_offline_bundle_sha256") as err:
        runtime_mod._localize_offline_bundle(config, workdir)
    actual = hashlib.sha256(b"replaced bundle").hexdigest()
    assert f"SHA-256 {actual} and 15 bytes, expected {config.offline_bundle_sha256}" in str(
        err.value
    )


def test_a_failed_install_is_logged(monkeypatch, tmp_path, caplog):
    home = tmp_path / "home"
    home.mkdir(mode=0o700)

    def install():
        raise RuntimeError("boom")

    with caplog.at_level("ERROR"), pytest.raises(RuntimeError, match="boom"):
        runtime_mod._once_per_node(home, ".marker", "KDB_X_INSTALL", install)
    assert "KDB_X_INSTALL event=install_failed" in caplog.text
    assert not (home / ".marker").exists()


def test_bundle_sha256_is_verified(tmp_path):
    config = _offline_config(tmp_path)
    digest = hashlib.sha256(Path(config.offline_bundle_path).read_bytes()).hexdigest()
    target = tmp_path / "copy"
    target.mkdir()

    good = _offline_config(tmp_path, offline_bundle_sha256=digest)
    assert runtime_mod._localize_offline_bundle(good, target).is_file()

    bad = _offline_config(tmp_path, offline_bundle_sha256="0" * 64)
    with pytest.raises(RuntimeError, match=KDBX_OFFLINE_BUNDLE_SHA256_OPTION):
        runtime_mod._localize_offline_bundle(bad, tmp_path)


def test_bundle_falls_back_to_dbutils_when_fuse_is_not_visible(monkeypatch, tmp_path):
    source = "/Volumes/main/kx/files/kdbx/l64-bundle.zip"
    reference = _make_bundle(tmp_path / "reference" / "l64-bundle.zip")
    copied = []

    def fake_copy(src, dst):
        copied.append((src, dst))
        Path(dst.removeprefix("file:")).write_bytes(reference.read_bytes())

    monkeypatch.setattr(runtime_mod, "_copy_with_dbutils", fake_copy)
    config = PyKxRuntimeConfig(
        license_directory="/Volumes/main/kx/files/keys",
        license_b64=_LICENSE_B64,
        offline_bundle_path=source,
        offline_bundle_sha256=_digest(reference),
    )
    local = tmp_path / "local"
    local.mkdir()

    localized = runtime_mod._localize_offline_bundle(config, local)

    assert localized == local / "l64-bundle.zip"
    assert copied == [(f"file:{source}", f"file:{localized}")]


# ---------------------------------------------------------------------------
# _apply_pykx_environment
# ---------------------------------------------------------------------------


def test_environment_sets_only_qlic_qhome_and_pykx_values(monkeypatch, tmp_path):
    config = _offline_config(tmp_path)
    home = runtime_mod._runtime_home(config)
    (home / ".kx" / "bin").mkdir(parents=True)
    monkeypatch.setenv("HOME", "/home/user")
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    chdir_calls: list[str] = []
    monkeypatch.setattr(runtime_mod.os, "chdir", chdir_calls.append)

    runtime_mod._apply_pykx_environment(config, home)
    runtime_mod._apply_pykx_environment(config, home)

    assert os.environ["HOME"] == "/home/user"
    assert os.environ["QLIC"] == str(home / "qlic")
    assert os.environ["QHOME"] == str(home / ".kx")
    assert os.environ["PYKX_LICENSED"] == "true"
    assert os.environ["PATH"] == f"{home / '.kx' / 'bin'}:/usr/bin:/bin"
    assert (home / "qlic" / "kc.lic").read_bytes() == _LICENSE
    assert chdir_calls == []


def test_preinstalled_environment_points_qlic_at_the_license_directory(monkeypatch, tmp_path):
    keys = _volume(tmp_path)
    monkeypatch.setenv("QHOME", "/opt/kx")
    monkeypatch.setenv("PATH", "/usr/bin")

    runtime_mod._apply_pykx_environment(PyKxRuntimeConfig(license_directory=str(keys)), None)

    assert os.environ["QLIC"] == str(keys)
    assert os.environ["QHOME"] == "/opt/kx"
    assert os.environ["PATH"] == "/usr/bin"


# ---------------------------------------------------------------------------
# _dbutils
# ---------------------------------------------------------------------------


def test_dbutils_prefers_the_databricks_runtime(monkeypatch):
    runtime_dbutils = object()
    monkeypatch.setitem(
        sys.modules, "databricks.sdk.runtime", types.SimpleNamespace(dbutils=runtime_dbutils)
    )

    assert runtime_mod._dbutils() is runtime_dbutils


@pytest.mark.parametrize("session_lookup", ["active", "builder"])
def test_dbutils_falls_back_to_the_spark_session(monkeypatch, session_lookup):
    monkeypatch.setitem(sys.modules, "databricks.sdk.runtime", None)
    spark = object()

    class _FakeDBUtils:
        def __init__(self, session):
            self.session = session

    class _Builder:
        @staticmethod
        def getOrCreate():
            return spark

    class _FakeSparkSession:
        builder = _Builder()

        @staticmethod
        def getActiveSession():
            return spark if session_lookup == "active" else None

    monkeypatch.setitem(sys.modules, "pyspark.dbutils", types.SimpleNamespace(DBUtils=_FakeDBUtils))
    monkeypatch.setitem(
        sys.modules, "pyspark.sql", types.SimpleNamespace(SparkSession=_FakeSparkSession)
    )

    assert runtime_mod._dbutils().session is spark


def test_dbutils_raises_when_no_helper_is_available(monkeypatch):
    monkeypatch.setitem(sys.modules, "databricks.sdk.runtime", None)
    monkeypatch.setitem(sys.modules, "pyspark.dbutils", None)

    with pytest.raises(RuntimeError, match="dbutils is not available"):
        runtime_mod._dbutils()


def test_dbutils_raises_when_no_spark_session_can_start(monkeypatch):
    monkeypatch.setitem(sys.modules, "databricks.sdk.runtime", None)

    class _Builder:
        @staticmethod
        def getOrCreate():
            raise RuntimeError("no cluster")

    class _FakeSparkSession:
        builder = _Builder()

        @staticmethod
        def getActiveSession():
            return None

    monkeypatch.setitem(sys.modules, "pyspark.dbutils", types.SimpleNamespace(DBUtils=object))
    monkeypatch.setitem(
        sys.modules, "pyspark.sql", types.SimpleNamespace(SparkSession=_FakeSparkSession)
    )

    with pytest.raises(RuntimeError, match="dbutils is not available") as excinfo:
        runtime_mod._dbutils()
    assert "no cluster" in str(excinfo.value.__cause__)


# ---------------------------------------------------------------------------
# _command_tail
# ---------------------------------------------------------------------------


def test_command_tail_handles_empty_input():
    assert runtime_mod._command_tail("") == ""
    assert runtime_mod._command_tail(None) == ""  # type: ignore[arg-type]


def test_command_tail_truncates_long_input_to_limit():
    truncated = runtime_mod._command_tail("x" * 5000, limit=200)
    assert truncated == "x" * 200
