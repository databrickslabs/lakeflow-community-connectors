"""KDB-X / PyKX runtime setup from files in the connection's license Volume.

This module installs packages and runs subprocesses at read time because the
framework cannot yet give a connector a native runtime. It is a stopgap for
kx_kdb only; other connectors should not copy it. The README section "Exit
condition for the installer path" lists when each part is removed (#361, #378).
"""

from __future__ import annotations

import base64
import contextlib
import dataclasses
import fcntl
import hashlib
import importlib
import logging
import os
import platform
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import zipfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from databricks.labs.community_connector.sources.kx_kdb.process_local import (
    ProcessLocalDict,
    ProcessLocalLock,
    ProcessLocalSet,
)

logger = logging.getLogger(__name__)

PYKX_REQUIREMENT = "pykx==4.0.0b5"
# Wheels for processes that run without the pipeline environment, such as the
# managed-ingestion analysis worker: PyKX, plus the two PyKX dependencies the
# Databricks Runtime image lacks. pip accepts only files with the SHA-256
# digests that PyPI publishes for these releases.
PYKX_WHEEL_DIRECTORY_NAME = "pykx"
PYKX_WHEEL_REQUIREMENTS = (
    (
        PYKX_REQUIREMENT,
        (
            "cf874651e5c82be38591bdda79a28b2eefc22930d94268bad2ae53ff6f3b3fdd",
            "5fc209360b2295fb05b1127653e9622e01dfb0a6171268aab94d9fb896c2eca8",
            "15936b5b7f75cc3633d3e07d62fe1a00c27309e6a70773ae96c3169e1837dc31",
            "23cb53898f2f7ced86c9e89a052f9f408ae01861331d89ea375dcf1c2b2b3ea7",
            "abd32cbe757ec35b23bafb60919646d82a2cf40090f58d5a1feece082649789f",
            "21f3504dc725eca99f308c22e2885c77381f0b17fb3ef165312967a4d4b6b6a6",
            "646015c2ffb9a88490f188ac5af3e43e39a0a4e0058b90817f0d820378ed3a8f",
            "49c5cb8e71ecc454bbd9879d0a9d80de13a7657bc84db75931abd085690c0c5a",
        ),
    ),
    ("toml==0.10.2", ("806143ae5bfb6a3c6e736a764057db0e6a0e05e338b5630894a5f779cabb4f9b",)),
    ("dill==0.4.1", ("1e1ce33e978ae97fcfcff5638477032b801c46c7c65cf717f95fbc2248f79a9d",)),
)
DEFAULT_OFFLINE_BUNDLE_NAME = "l64-bundle.zip"
ARM_OFFLINE_BUNDLE_NAME = "l64arm-bundle.zip"

KDBX_LICENSE_FILE_PATH_OPTION = "kdbx_license_file_path"
KDBX_LICENSE_KIND_OPTION = "kdbx_license_kind"
KDBX_OFFLINE_BUNDLE_PATH_OPTION = "kdbx_offline_bundle_path"
KDBX_OFFLINE_BUNDLE_SHA256_OPTION = "kdbx_offline_bundle_sha256"
# Online-install and secret-scope options that this connector does not support.
# A pipeline could fill them when the connection leaves them unset, so they are
# rejected instead of ignored.
UNSUPPORTED_BOOTSTRAP_OPTIONS = (
    "kdbx_install_mode",
    "kdbx_install_bearer_token",
    "kdbx_license_b64",
    "kdbx_secret_scope",
    "kdbx_install_bearer_secret_key",
    "kdbx_license_b64_secret_key",
    "pykx_install_spec",
)

_RUNTIME_LOCK = ProcessLocalLock()
_PREPARED_RUNTIME_KEYS: set[str] = ProcessLocalSet()
_RUNTIME_HOMES: dict[str, Path] = ProcessLocalDict()
# Runtime key of the PyKX module loaded in this process: embedded q starts once
# per process, with the license and KDB-X build it found at import.
_LOADED_RUNTIME: dict[str, str] = ProcessLocalDict()
_RUNTIME_ROOT_ENV = "KDBX_RUNTIME_ROOT"
_INSTALL_MARKER = ".kdbx-installed"
_PYKX_MARKER = ".pykx-installed"
_PYKX_WHEEL_WORKDIR = ".pykx-wheels"
_INSTALL_WORKDIR = ".install-work"
_SUBPROCESS_TIMEOUT_SECONDS = 1200
# Longer than one install, so a waiting process fails only if the installing
# process is stuck outside its own subprocess timeout.
_NODE_LOCK_TIMEOUT_SECONDS = _SUBPROCESS_TIMEOUT_SECONDS + 300
_LICENSE_FILE_NAMES = ("kc.lic", "k4.lic", "kx.lic")
_LICENSE_KIND_FILE_NAMES = {"kc": "kc.lic", "k4": "k4.lic"}
# install_kdb.sh writes kc.lic for --b64lic and k4.lic for --k4b64lic.
_INSTALLER_LICENSE_FLAGS = {"kc.lic": "--b64lic", "k4.lic": "--k4b64lic"}
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_REDACTED = "[REDACTED]"
# Unity Catalog Volumes are mounted at /Volumes/<catalog>/<schema>/<volume>.
_VOLUMES_MOUNT = PurePosixPath("/Volumes")
# install_kdb.sh is third-party code; it gets only what it needs.
_INSTALLER_ENV_ALLOWLIST = frozenset(
    {
        "PATH",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "TMPDIR",
        "USER",
        "LOGNAME",
        "SHELL",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
        "http_proxy",
        "https_proxy",
        "no_proxy",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "CURL_CA_BUNDLE",
    }
)


@dataclass(frozen=True)
class PyKxRuntimeConfig:
    """Runtime configuration required to initialize PyKX safely.

    Every node installs the bundle only if its copy matches
    ``offline_bundle_sha256``, so all nodes install the same file. ``pykx_wheel_directory``
    holds the PyKX wheels for processes that cannot import PyKX.
    """

    license_directory: str
    license_b64: str | None = dataclasses.field(default=None, repr=False)
    license_file_name: str = "kc.lic"
    offline_bundle_path: str | None = None
    offline_bundle_sha256: str | None = None
    pykx_wheel_directory: str | None = None

    @property
    def uses_offline_bundle(self) -> bool:
        return bool(self.offline_bundle_path and self.license_b64)

    @property
    def secrets(self) -> tuple[str, ...]:
        return (self.license_b64,) if self.license_b64 else ()


def normalize_license_directory(value: str) -> str:
    """Normalize a file-or-directory license path to the containing directory."""
    candidate = Path(str(value).strip())
    try:
        is_file = candidate.is_file()
    except OSError:
        is_file = False
    if not is_file and candidate.suffix == ".lic":
        raise ValueError(f"License file {str(value).strip()!r} does not exist or cannot be read.")
    return str(candidate.parent if is_file else candidate)


def build_runtime_config(options: dict[str, str]) -> PyKxRuntimeConfig:
    """Build the runtime config from connector options.

    KDB-X is installed only from an offline bundle inside the Unity Catalog
    Volume of ``license_volume_path``: ``kdbx_offline_bundle_path``, or a
    bundle found next to the license directory. The license is read from
    ``kdbx_license_file_path`` or the license directory in that Volume. PyKX
    comes from the pipeline environment; a process without it installs the
    pinned wheels from a ``pykx`` directory next to the license directory in
    that Volume. Without a bundle, KDB-X must be in the pipeline environment,
    and ``QLIC`` points at the license directory.
    """
    present = [key for key in UNSUPPORTED_BOOTSTRAP_OPTIONS if key in options]
    if present:
        raise ValueError(
            f"KX KDB options {present} are not supported. KDB-X is installed only "
            "from an offline bundle in the license_volume_path Volume, or must "
            "already be in the pipeline environment."
        )

    license_directory = normalize_license_directory(str(options.get("license_volume_path", "")))
    license_kind = _license_kind(options)
    license_path = _within_license_volume(
        str(options.get(KDBX_LICENSE_FILE_PATH_OPTION, "")).strip(),
        license_directory,
        KDBX_LICENSE_FILE_PATH_OPTION,
    )
    bundle_path = _within_license_volume(
        str(options.get(KDBX_OFFLINE_BUNDLE_PATH_OPTION, "")).strip(),
        license_directory,
        KDBX_OFFLINE_BUNDLE_PATH_OPTION,
    ) or _probe_offline_bundle(license_directory)
    expected_sha256 = _sha256_option(options)
    if expected_sha256 and not bundle_path:
        raise ValueError(
            f"{KDBX_OFFLINE_BUNDLE_SHA256_OPTION} is set, but no offline KDB-X bundle "
            "was found in the license_volume_path Volume."
        )
    if bundle_path and not expected_sha256:
        raise ValueError(
            f"{KDBX_OFFLINE_BUNDLE_SHA256_OPTION} is required with an offline KDB-X bundle "
            f"({bundle_path!r}), because its install_kdb.sh runs on every node. Set it on "
            "the connection to the bundle's SHA-256, for example from `sha256sum <bundle>`."
        )

    license_b64, detected_license_name = "", None
    if license_path or bundle_path:
        license_source = license_path or license_directory
        license_b64, detected_license_name = _read_license_file(license_source)
        if not license_b64:
            raise ValueError(
                f"No KX license file (kc.lic or k4.lic) was found at {license_source!r}."
            )

    return PyKxRuntimeConfig(
        license_directory=license_directory,
        license_b64=license_b64 or None,
        license_file_name=_license_file_name(license_kind, detected_license_name),
        offline_bundle_path=bundle_path or None,
        offline_bundle_sha256=expected_sha256,
        pykx_wheel_directory=_probe_pykx_wheel_directory(license_directory),
    )


def _within_license_volume(path: str, license_directory: str, option: str) -> str:
    """Require a bootstrap file to sit in the license directory's UC Volume.

    The connector cannot tell connection keys from table keys, so bootstrap
    files are limited to the Volume the connection owner chose for
    ``license_volume_path``.
    """
    if not path:
        return path
    root = _license_volume_root(license_directory)
    if root is None:
        raise ValueError(
            f"{option} needs license_volume_path inside a Unity Catalog Volume "
            "(/Volumes/<catalog>/<schema>/<volume>/...)."
        )
    if not _volume_contains(root, path):
        raise ValueError(
            f"{option} must be inside {root}, the Unity Catalog Volume of license_volume_path."
        )
    return path


def _volume_contains(root: PurePosixPath, path: str) -> bool:
    candidate = PurePosixPath(_fuse_path(path))
    return (
        candidate.is_absolute()
        and ".." not in candidate.parts
        and (candidate == root or root in candidate.parents)
    )


def _fuse_path(path: str) -> str:
    return str(path).removeprefix("dbfs:")


def _license_volume_root(license_directory: str) -> PurePosixPath | None:
    if not license_directory or license_directory == ".":
        return None
    directory = PurePosixPath(_fuse_path(license_directory))
    if ".." in directory.parts:
        return None
    try:
        relative = directory.relative_to(_VOLUMES_MOUNT)
    except ValueError:
        return None
    if len(relative.parts) < 3:
        return None
    return _VOLUMES_MOUNT.joinpath(*relative.parts[:3])


def _license_kind(options: dict[str, str]) -> str | None:
    value = str(options.get(KDBX_LICENSE_KIND_OPTION, "")).strip().lower()
    if not value:
        return None
    if value not in _LICENSE_KIND_FILE_NAMES:
        raise ValueError(
            f"Unsupported {KDBX_LICENSE_KIND_OPTION} {value!r}. Expected 'k4' for a "
            "commercial k4.lic license or 'kc' for a kc.lic license."
        )
    return value


def _license_file_name(license_kind: str | None, detected_name: str | None) -> str:
    if license_kind:
        return _LICENSE_KIND_FILE_NAMES[license_kind]
    if detected_name == "k4.lic":
        return "k4.lic"
    return "kc.lic"


def _find_license_file(directory: Path, *, skip_unreadable: bool = False) -> Path | None:
    """Return the first known license file in ``directory``, or None.

    ``skip_unreadable`` treats a name that the mount cannot stat as absent.
    """
    for file_name in _LICENSE_FILE_NAMES:
        license_file = directory / file_name
        try:
            if license_file.is_file():
                return license_file
        except OSError:
            if not skip_unreadable:
                raise
    return None


def _read_license_file(path: str) -> tuple[str, str | None]:
    """Return the base64 license and its file name when it is a known license name."""
    if not path:
        return "", None
    candidate = Path(_fuse_path(path))
    if candidate.is_dir():
        license_file = _find_license_file(candidate)
        if license_file is None:
            return "", None
        return base64.b64encode(license_file.read_bytes()).decode("ascii"), license_file.name
    if candidate.is_file():
        name = candidate.name if candidate.name in _LICENSE_FILE_NAMES else None
        return base64.b64encode(candidate.read_bytes()).decode("ascii"), name
    return "", None


def _sha256_option(options: dict[str, str]) -> str | None:
    value = str(options.get(KDBX_OFFLINE_BUNDLE_SHA256_OPTION, "")).strip().lower()
    if not value:
        return None
    if not _SHA256_RE.fullmatch(value):
        raise ValueError(
            f"{KDBX_OFFLINE_BUNDLE_SHA256_OPTION} must be a SHA-256 digest of 64 "
            "hexadecimal characters."
        )
    return value


def _probe_offline_bundle(license_directory: str) -> str:
    """Look for a staged KDB-X bundle next to the license directory.

    Probed in order, keeping only paths inside the license Volume:
      - ``<license_directory>/<bundle>``
      - ``<license_directory>/../kdbx/<bundle>``
    where ``<bundle>`` is the ARM64 bundle first on ARM64 hosts. Returns the
    first existing file path, or an empty string.
    """
    root = _license_volume_root(license_directory)
    if root is None:
        return ""
    for candidate in _offline_bundle_candidates(Path(license_directory)):
        if not _volume_contains(root, str(candidate)):
            continue
        try:
            if candidate.is_file():
                return str(candidate)
        except OSError:
            continue
    return ""


def _probe_pykx_wheel_directory(license_directory: str) -> str | None:
    """Return ``<license_directory>/pykx`` or ``<license_directory>/../pykx`` in the Volume."""
    root = _license_volume_root(license_directory)
    if root is None:
        return None
    base = Path(license_directory)
    for candidate in (base / PYKX_WHEEL_DIRECTORY_NAME, base.parent / PYKX_WHEEL_DIRECTORY_NAME):
        if not _volume_contains(root, str(candidate)):
            continue
        try:
            if candidate.is_dir():
                return str(candidate)
        except OSError:
            continue
    return None


def _offline_bundle_candidates(base: Path) -> tuple[Path, ...]:
    return tuple(
        candidate
        for bundle_name in _offline_bundle_names_for_platform()
        for candidate in (
            base / bundle_name,
            base.parent / "kdbx" / bundle_name,
        )
    )


def _offline_bundle_names_for_platform() -> tuple[str, ...]:
    machine = platform.machine().lower()
    if machine in {"aarch64", "arm64"}:
        return (ARM_OFFLINE_BUNDLE_NAME, DEFAULT_OFFLINE_BUNDLE_NAME)
    return (DEFAULT_OFFLINE_BUNDLE_NAME,)


def _runtime_key(config: PyKxRuntimeConfig) -> str:
    """Return a digest identifying one runtime configuration without keeping secrets."""
    digest = hashlib.sha256()
    for value in (
        config.license_directory,
        config.license_b64 or "",
        config.license_file_name,
        config.offline_bundle_path or "",
        config.offline_bundle_sha256 or "",
        config.pykx_wheel_directory or "",
        repr(PYKX_WHEEL_REQUIREMENTS) if config.pykx_wheel_directory else "",
    ):
        digest.update(value.encode("utf-8"))
        digest.update(b"\0")
    return digest.hexdigest()


def prepare_pykx(config: PyKxRuntimeConfig):
    """Install KDB-X if configured, set the license environment, and import PyKX."""
    runtime_key = _runtime_key(config)
    with _RUNTIME_LOCK:
        loaded_key = _LOADED_RUNTIME.get("key")
        if loaded_key is not None and loaded_key != runtime_key and "pykx" in sys.modules:
            # Checked before the environment changes: QLIC, QHOME and PATH must
            # keep describing the runtime that is already loaded.
            raise RuntimeError(
                "PyKX is already loaded in this Python process with another KX license "
                "or KDB-X build. One process runs one KDB-X runtime, so all KX KDB "
                "connections used by one pipeline must share license_volume_path, "
                "the license file and the offline bundle."
            )
        if runtime_key not in _PREPARED_RUNTIME_KEYS:
            if not config.license_b64:
                _require_license_in_directory(config.license_directory)
            home = (
                _runtime_home(config) if config.uses_offline_bundle or config.license_b64 else None
            )
            if config.uses_offline_bundle:
                _install_once(config, home)
            _apply_pykx_environment(config, home)
            _PREPARED_RUNTIME_KEYS.add(runtime_key)
        install_home = _runtime_home(config) if config.uses_offline_bundle else None
        with _home_during_import(install_home):
            module = _import_pykx(config)
        _LOADED_RUNTIME.setdefault("key", runtime_key)
        return module


def _require_license_in_directory(license_directory: str) -> None:
    """Fail early when ``QLIC`` would point at a directory without a KX license.

    Without it, PyKX fails later with a q license error that names no option.
    """
    if _find_license_file(Path(_fuse_path(license_directory)), skip_unreadable=True):
        return
    raise RuntimeError(
        f"No KX license file ({', '.join(_LICENSE_FILE_NAMES)}) was found in "
        f"license_volume_path {license_directory!r}. Put the license in that directory, "
        "or set kdbx_license_file_path to the license file in the same Volume."
    )


@contextlib.contextmanager
def _home_during_import(home: Path | None):
    """Point ``HOME`` at the KDB-X install while PyKX starts, then restore it.

    Embedded q reads ``$HOME/.kx/config`` at startup, and the process ``HOME``
    may not be readable (``/root`` for serverless workers).
    """
    if home is None:
        yield
        return
    original = os.environ.get("HOME")
    os.environ["HOME"] = str(home)
    try:
        yield
    finally:
        if original is None:
            os.environ.pop("HOME", None)
        else:
            os.environ["HOME"] = original


def _import_pykx(config: PyKxRuntimeConfig):
    if "pykx" in sys.modules:
        return sys.modules["pykx"]
    importlib.invalidate_caches()
    try:
        return importlib.import_module("pykx")
    except ModuleNotFoundError as exc:
        if exc.name != "pykx":
            raise
        if not config.pykx_wheel_directory:
            volume_note = (
                f" license_volume_path {config.license_directory!r} is not inside a Unity "
                "Catalog Volume (/Volumes/<catalog>/<schema>/<volume>/...), so no "
                f"'{PYKX_WHEEL_DIRECTORY_NAME}' directory was looked for; move it into one."
                if _license_volume_root(config.license_directory) is None
                else ""
            )
            raise RuntimeError(
                f"PyKX is not installed in this Python process ({sys.executable}). The "
                f"connector wheel depends on {PYKX_REQUIREMENT!r}. Managed-ingestion "
                "analysis workers run the connector without the pipeline environment; "
                f"for them, stage the wheels of {_wheel_requirement_names()} in a "
                f"'{PYKX_WHEEL_DIRECTORY_NAME}' directory next to the license directory "
                f"in the license_volume_path Volume.{volume_note}"
            ) from exc
    _install_pykx_wheels(config, _runtime_home(config))
    importlib.invalidate_caches()
    return importlib.import_module("pykx")


def _wheel_requirement_names() -> str:
    return ", ".join(requirement for requirement, _ in PYKX_WHEEL_REQUIREMENTS)


def _install_pykx_wheels(config: PyKxRuntimeConfig, home: Path) -> None:
    """Install the pinned PyKX wheels into ``home`` once per node and make them importable."""
    target = home / "pykx_pkgs"

    def install() -> None:
        workdir = home / _PYKX_WHEEL_WORKDIR
        for leftover in (target, workdir):
            if leftover.exists():
                # Left by an install that did not finish.
                shutil.rmtree(leftover)
        workdir.mkdir(mode=0o700)
        try:
            _copy_pinned_wheels(config, workdir)
            _run_pip_wheel_install(config, home, workdir, target)
        finally:
            shutil.rmtree(workdir, ignore_errors=True)

    _once_per_node(
        home,
        _PYKX_MARKER,
        "PYKX_INSTALL",
        install,
        installed=lambda: (target / "pykx").is_dir(),
    )
    # Appended, so the runtime's own numpy and pandas keep precedence.
    if str(target) not in sys.path:
        sys.path.append(str(target))
    # PyKX initializes embedded q by importing itself in a child Python
    # process, which sees only PYTHONPATH, not this process's sys.path.
    current = os.environ.get("PYTHONPATH", "")
    entries = current.split(os.pathsep) if current else []
    if str(target) not in entries:
        os.environ["PYTHONPATH"] = os.pathsep.join([*entries, str(target)])


def _copy_pinned_wheels(config: PyKxRuntimeConfig, workdir: Path) -> None:
    """Copy the staged wheels into ``workdir`` and keep only files with a pinned digest.

    pip then reads only these owner-only copies, so a wheel replaced in the
    Volume after its digest was checked cannot be installed.
    """
    source = Path(_fuse_path(config.pykx_wheel_directory or ""))
    prefixes = tuple(
        requirement.replace("==", "-") + "-" for requirement, _ in PYKX_WHEEL_REQUIREMENTS
    )
    pinned = {digest for _, digests in PYKX_WHEEL_REQUIREMENTS for digest in digests}
    try:
        entries = sorted(source.iterdir())
    except OSError as exc:
        raise RuntimeError(
            f"Cannot list the PyKX wheel directory {config.pykx_wheel_directory!r}: "
            f"{type(exc).__name__}: {exc}"
        ) from exc
    for entry in entries:
        if not (entry.name.startswith(prefixes) and entry.name.endswith(".whl")):
            continue
        if not _path_is_file(entry):
            continue
        local = workdir / entry.name
        shutil.copyfile(entry, local)
        if _file_sha256(local) not in pinned:
            local.unlink()
            logger.warning(
                "PYKX_INSTALL event=skip_unpinned_wheel file=%s reason=digest not pinned",
                entry.name,
            )


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _run_pip_wheel_install(
    config: PyKxRuntimeConfig, home: Path, wheels: Path, target: Path
) -> None:
    requirements = home / "pykx-requirements.txt"
    requirements.write_text(
        "".join(
            f"{requirement} " + " ".join(f"--hash=sha256:{digest}" for digest in digests) + "\n"
            for requirement, digests in PYKX_WHEEL_REQUIREMENTS
        ),
        encoding="utf-8",
    )
    command = [
        sys.executable,
        "-I",
        "-m",
        "pip",
        "install",
        "--quiet",
        "--no-index",
        "--no-deps",
        "--only-binary=:all:",
        "--require-hashes",
        "--ignore-installed",
        "--no-cache-dir",
        "--find-links",
        str(wheels),
        "--target",
        str(target),
        "-r",
        str(requirements),
    ]
    # Same allow-list as install_kdb.sh; no pip configuration file can add an
    # index or other wheel locations.
    env = {**_installer_env(home), "PIP_CONFIG_FILE": os.devnull}
    label = f"PyKX wheel install from {config.pykx_wheel_directory!r}"
    result = _run_subprocess(
        command, config=config, label=label, timeout=_SUBPROCESS_TIMEOUT_SECONDS, env=env
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"Failed to install {_wheel_requirement_names()} from "
            f"{config.pykx_wheel_directory!r}. stdout tail: "
            f"{_command_tail(result.stdout, secrets=config.secrets)}. stderr tail: "
            f"{_command_tail(result.stderr, secrets=config.secrets)}"
        )


def _runtime_home(config: PyKxRuntimeConfig) -> Path:
    """Return the directory that holds this configuration's KDB-X install.

    The directory is shared by every Python process of the same user on a node,
    so KDB-X is installed once per node. It is used only when it is an
    owner-only directory that is not a symbolic link; otherwise a private
    temporary directory is used.
    """
    runtime_key = _runtime_key(config)
    cached = _RUNTIME_HOMES.get(runtime_key)
    if cached is not None:
        return cached
    root = Path(os.environ.get(_RUNTIME_ROOT_ENV, "").strip() or tempfile.gettempdir())
    home = _owned_directory(root / f"kdbx-{os.getuid()}-{runtime_key[:16]}")
    if home is None:
        home = Path(tempfile.mkdtemp(prefix="kdbx-home-"))
        logger.warning(
            "KDB_X_INSTALL event=private_home reason=shared directory is not owner-only home=%s",
            home,
        )
    _RUNTIME_HOMES[runtime_key] = home
    return home


def _owned_directory(path: Path) -> Path | None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with contextlib.suppress(FileExistsError):
            path.mkdir(mode=0o700)
        info = os.lstat(path)
    except OSError:
        return None
    if (
        not stat.S_ISDIR(info.st_mode)
        or info.st_uid != os.getuid()
        or stat.S_IMODE(info.st_mode) & 0o077
    ):
        return None
    return path


@contextlib.contextmanager
def _node_lock(home: Path, timeout: float = _NODE_LOCK_TIMEOUT_SECONDS):
    descriptor = os.open(
        home / ".install.lock",
        os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0),
        0o600,
    )
    try:
        deadline = time.monotonic() + timeout
        while True:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        f"Timed out after {timeout:.0f}s waiting for another process on "
                        f"this node to finish installing into {home}."
                    ) from None
                time.sleep(1)
        yield
    finally:
        os.close(descriptor)


def _once_per_node(home: Path, marker_name: str, label: str, install, installed=None) -> None:
    """Run ``install`` under the node lock unless a process on the node already did.

    ``installed`` optionally checks that a completed install is still on disk.
    """
    marker = home / marker_name
    with _node_lock(home):
        if marker.is_file() and (installed is None or installed()):
            logger.info("%s event=reuse home=%s", label, home)
            return
        marker.unlink(missing_ok=True)
        started = time.perf_counter()
        try:
            install()
        except Exception as exc:
            logger.error(
                "%s event=install_failed home=%s duration_ms=%s error=%s",
                label,
                home,
                round((time.perf_counter() - started) * 1000),
                type(exc).__name__,
            )
            raise
        marker.write_text("installed\n", encoding="utf-8")
        logger.info(
            "%s event=install home=%s duration_ms=%s",
            label,
            home,
            round((time.perf_counter() - started) * 1000),
        )


def _install_once(config: PyKxRuntimeConfig, home: Path) -> None:
    """Install KDB-X into ``home`` unless another process on the node already did."""

    def install() -> None:
        kx_dir = home / ".kx"
        if kx_dir.exists():
            # Left by an install that did not finish.
            shutil.rmtree(kx_dir)
        # The installer picks "$HOME/.kx" and aborts in non-interactive mode
        # if it cannot create that directory.
        kx_dir.mkdir(mode=0o700)
        _install_kdbx_offline(config, home)

    _once_per_node(home, _INSTALL_MARKER, "KDB_X_INSTALL", install)


def _install_kdbx_offline(config: PyKxRuntimeConfig, home: Path) -> None:
    """Install KDB-X from the staged offline bundle (no network access)."""
    workdir = home / _INSTALL_WORKDIR
    if workdir.exists():
        # Left by an install whose process was killed.
        shutil.rmtree(workdir)
    workdir.mkdir(mode=0o700)
    try:
        bundle_path = _localize_offline_bundle(config, workdir)
        extract_dir = workdir / "bundle"
        extract_dir.mkdir()
        _extract_offline_bundle(bundle_path, extract_dir)

        installer_path = extract_dir / "install_kdb.sh"
        if not installer_path.is_file():
            raise RuntimeError(
                f"Offline KDB-X bundle at {config.offline_bundle_path!r} does not contain "
                "install_kdb.sh."
            )
        installer_path.chmod(0o755)
        _run_installer(config, installer_path, home, cwd=str(extract_dir))
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


def _run_installer(
    config: PyKxRuntimeConfig,
    installer_path: Path,
    home: Path,
    *,
    cwd: str,
) -> None:
    # Without `-y` the script falls into interactive mode and hangs on its
    # first prompt. With `-y`, install_kdb.sh takes the license only from
    # --b64lic/--k4b64lic and validates it; it reads stdin only in interactive
    # mode, together with menu answers (KDB-X 5.0 bundle).
    args = ["bash", str(installer_path), "--offline", "-y", *_installer_license_args(config)]
    label = "install_kdb.sh --offline"
    install = _run_subprocess(
        args,
        config=config,
        label=label,
        timeout=_SUBPROCESS_TIMEOUT_SECONDS,
        cwd=cwd,
        env=_installer_env(home),
    )
    if install.returncode != 0:
        raise RuntimeError(
            f"{label} failed with rc={install.returncode}. stdout tail: "
            f"{_command_tail(install.stdout, secrets=config.secrets)}. stderr tail: "
            f"{_command_tail(install.stderr, secrets=config.secrets)}"
        )


def _run_subprocess(
    args: list[str],
    *,
    config: PyKxRuntimeConfig,
    label: str,
    timeout: int,
    **kwargs,
) -> subprocess.CompletedProcess:
    """Run a bootstrap command without an interactive stdin or secret-bearing errors."""
    # install_kdb.sh prompts for missing optional bundle components even
    # with -y; an inherited open stdin would block it until the timeout.
    kwargs.setdefault("stdin", subprocess.DEVNULL)
    # The only two callers: pip installs the hash-pinned PyKX wheels for a
    # process without PyKX (#361), and install_kdb.sh installs KDB-X from the
    # offline bundle. Both are bootstrap steps that go away with #361 and #378.
    try:
        return subprocess.run(
            args,
            capture_output=True,
            text=True,
            errors="replace",
            timeout=timeout,
            check=False,
            **kwargs,
        )
    except subprocess.TimeoutExpired as exc:
        # TimeoutExpired repeats argv, which includes the license; raise
        # outside this block so the new error keeps no reference to it.
        timed_out = (_decode(exc.stdout), _decode(exc.stderr))
    raise RuntimeError(
        f"{label} timed out after {timeout} seconds. stdout tail: "
        f"{_command_tail(timed_out[0], secrets=config.secrets)}. stderr tail: "
        f"{_command_tail(timed_out[1], secrets=config.secrets)}"
    )


def _decode(value) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return str(value or "")


def _installer_license_args(config: PyKxRuntimeConfig) -> list[str]:
    flag = _INSTALLER_LICENSE_FLAGS.get(config.license_file_name, "--b64lic")
    return [flag, config.license_b64 or ""]


def _installer_env(home: Path) -> dict[str, str]:
    env = {key: value for key, value in os.environ.items() if key in _INSTALLER_ENV_ALLOWLIST}
    # TERM overrides values such as "unknown" that break tput in the script.
    env.update({"HOME": str(home), "TERM": "dumb"})
    return env


def _extract_offline_bundle(bundle_path: Path, target: Path) -> None:
    try:
        with zipfile.ZipFile(bundle_path) as archive:
            members = archive.infolist()
            for member in members:
                if not _is_safe_bundle_member(member):
                    raise RuntimeError(
                        f"Offline KDB-X bundle at {str(bundle_path)!r} contains an unsafe "
                        f"member {member.filename!r}."
                    )
            archive.extractall(target, members)
    except zipfile.BadZipFile as exc:
        raise RuntimeError(
            f"Offline KDB-X bundle at {str(bundle_path)!r} is not a valid zip."
        ) from exc


def _is_safe_bundle_member(member: zipfile.ZipInfo) -> bool:
    name = member.filename
    if not name or "\\" in name or name.startswith("/"):
        return False
    if ".." in PurePosixPath(name).parts:
        return False
    return not stat.S_ISLNK(member.external_attr >> 16)


def _localize_offline_bundle(config: PyKxRuntimeConfig, target_dir: Path) -> Path:
    """Copy the offline bundle to local storage and check it is the pinned file."""
    source = str(config.offline_bundle_path or "").strip()
    if not source:
        raise RuntimeError("Offline KDB-X install bundle path is empty.")
    source_path = Path(_fuse_path(source))
    local_path = target_dir / source_path.name

    errors = []
    try:
        if _path_is_file(source_path):
            shutil.copyfile(source_path, local_path)
    except OSError as exc:
        errors.append(f"direct copy: {type(exc).__name__}: {exc}")
    if not _path_is_file(local_path):
        for src_uri in _dbutils_source_uris(source):
            try:
                _copy_with_dbutils(src_uri, f"file:{local_path}")
            except Exception as exc:
                errors.append(f"{src_uri}: {exc}")
                continue
            if _path_is_file(local_path):
                break
    if not _path_is_file(local_path):
        raise RuntimeError(
            f"Offline KDB-X install bundle could not be localized from {source!r}. "
            f"source status: {_bundle_path_status(source_path)}. "
            f"attempts: {'; '.join(errors) if errors else 'none'}"
        )
    _verify_local_bundle(config, local_path)
    return local_path


def _verify_local_bundle(config: PyKxRuntimeConfig, local_path: Path) -> None:
    if not config.offline_bundle_sha256:
        raise RuntimeError(
            f"Offline KDB-X bundle {config.offline_bundle_path!r} has no pinned "
            f"{KDBX_OFFLINE_BUNDLE_SHA256_OPTION}; it is not installed."
        )
    actual = _file_sha256(local_path)
    if actual != config.offline_bundle_sha256:
        raise RuntimeError(
            f"Offline KDB-X bundle {config.offline_bundle_path!r} does not match "
            f"{KDBX_OFFLINE_BUNDLE_SHA256_OPTION}: its copy on this node has SHA-256 "
            f"{actual} and {local_path.stat().st_size} bytes, expected "
            f"{config.offline_bundle_sha256}. A copy that is still being uploaded, or a "
            "different bundle, gives this error."
        )


def _bundle_path_status(path: Path) -> str:
    try:
        return f"{path}: exists={path.exists()} is_file={path.is_file()}"
    except OSError as exc:
        return f"{path}: error={type(exc).__name__}: {exc}"


def _path_is_file(path: Path) -> bool:
    try:
        return path.is_file()
    except OSError:
        return False


def _dbutils_source_uris(source: str) -> tuple[str, ...]:
    if source.startswith("dbfs:") or source.startswith("file:"):
        return (source,)
    if source.startswith("/"):
        return (f"file:{source}", source)
    return (source,)


def _copy_with_dbutils(src: str, dst: str) -> None:
    _dbutils().fs.cp(src, dst, True)


def _dbutils():
    """Return ``dbutils`` from the Databricks runtime or the current Spark session."""
    try:
        from databricks.sdk.runtime import (  # pylint: disable=import-error,no-name-in-module
            dbutils as runtime_dbutils,
        )

        return runtime_dbutils
    except Exception:
        pass

    try:
        from pyspark.dbutils import DBUtils  # pylint: disable=import-error,no-name-in-module
        from pyspark.sql import SparkSession

        spark = SparkSession.getActiveSession()
        if spark is None:
            spark = SparkSession.builder.getOrCreate()  # pylint: disable=no-member
        return DBUtils(spark)
    except Exception as exc:
        raise RuntimeError("dbutils is not available in this Python process.") from exc


def _apply_pykx_environment(config: PyKxRuntimeConfig, home: Path | None) -> None:
    """Set only the variables PyKX reads at import: QLIC, QHOME, and PYKX_*."""
    os.environ["QLIC"] = _resolve_qlic_dir(config, home)
    os.environ["PYKX_LICENSED"] = "true"
    if home is not None and config.uses_offline_bundle:
        kx_home = home / ".kx"
        os.environ["QHOME"] = str(kx_home)
        _prepend_path(kx_home / "bin")


def _prepend_path(directory: Path) -> None:
    if not directory.is_dir():
        return
    current = os.environ.get("PATH", "")
    entries = current.split(os.pathsep) if current else []
    if str(directory) in entries:
        return
    os.environ["PATH"] = os.pathsep.join([str(directory), *entries])


def _resolve_qlic_dir(config: PyKxRuntimeConfig, home: Path | None) -> str:
    if config.license_b64 and home is not None:
        return str(_materialize_license(config, home))
    return config.license_directory or "."


def _materialize_license(config: PyKxRuntimeConfig, home: Path) -> Path:
    """Write the decoded license to an owner-only file under the runtime home."""
    target = home / "qlic"
    target.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(target, 0o700)
    license_path = target / config.license_file_name
    content = base64.b64decode(config.license_b64 or "")
    if _owner_only_file_with_content(license_path, content):
        return target
    # Other processes on the node may be importing PyKX with this license, so
    # the file is replaced atomically instead of truncated in place.
    staged = target / f".{config.license_file_name}.{os.getpid()}.tmp"
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
    descriptor = os.open(staged, flags, 0o600)
    with os.fdopen(descriptor, "wb") as handle:
        handle.write(content)
    os.chmod(staged, 0o600)
    os.replace(staged, license_path)
    return target


def _owner_only_file_with_content(path: Path, content: bytes) -> bool:
    try:
        info = os.lstat(path)
    except FileNotFoundError:
        return False
    if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600:
        return False
    return info.st_size == len(content) and path.read_bytes() == content


def _command_tail(value: str, limit: int = 1200, *, secrets: tuple[str, ...] = ()) -> str:
    text = str(value or "")
    for secret in secrets:
        if secret:
            text = text.replace(secret, _REDACTED)
    text = text.strip()
    if len(text) <= limit:
        return text
    return text[-limit:]
