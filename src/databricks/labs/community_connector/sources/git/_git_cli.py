"""Hardened wrapper around the ``git`` CLI.

Every git call goes through :class:`GitRepo`. Arguments are passed as a list
(never through a shell), the repository URL is validated before it reaches git,
credentials travel in the environment rather than in argv or in the URL, and
error text is redacted before it is raised.
"""

import atexit
import base64
import hashlib
import ipaddress
import json
import logging
import os
import re
import shlex
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterator, Optional
from urllib.parse import urlsplit

from databricks.labs.community_connector.sources.git._parsing import (
    decode_ref_text,
    parse_ref_records,
)

# git:// is not offered: it is unauthenticated and unencrypted, and its connection cannot be
# pinned to the checked address the way http and https are (see GitRepo._network_env).
ALLOWED_SCHEMES = ("https", "http", "ssh", "file")
_NETWORK_SCHEMES = ("https", "http", "ssh")
_DEFAULT_PORTS = {"https": 443, "http": 80, "ssh": 22}
AUTH_TYPES = ("none", "https_token", "ssh_key")
GIT_TIMEOUT_SECONDS = 900
# 2.31 added ``--diff-merges`` and ``GIT_CONFIG_COUNT``; 2.44 added ``GIT_NO_LAZY_FETCH``,
# which partial clones rely on to fail fast instead of fetching objects one by one.
MIN_GIT_VERSION = (2, 44)

_GIT_VERSION_RE = re.compile(r"git version (\d+)\.(\d+)")
# scp-style "[user@]host:path". git takes the host to be the text before the first colon, so
# the path after it may not hold another "@" or ":". Such a URL would name one host to this
# check and another to git.
_SCP_LIKE_URL = re.compile(
    r"^(?:[A-Za-z0-9_][A-Za-z0-9._-]*@)?[A-Za-z0-9][A-Za-z0-9._-]*:[^@:\s]+$"
)
_SCP_HOST_ONLY = re.compile(r"^(?:[A-Za-z0-9_][A-Za-z0-9._-]*@)?[A-Za-z0-9][A-Za-z0-9._-]*$")
_PLAIN_USER = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9._-]*$")
# A sha1 or sha256 object name. Shas from the remote or an offset reach git's argv and stdin.
_SHA_RE = re.compile(r"^[0-9a-f]{40}(?:[0-9a-f]{24})?$")
# Error text from git includes lines the remote server sent, so it is cleaned before it is raised.
_MAX_ERROR_CHARS = 4000
# Cloud metadata and host-agent services that are not on a link-local address.
_METADATA_ADDRESSES = frozenset(
    ipaddress.ip_address(a) for a in ("fd00:ec2::254", "100.100.100.200", "168.63.129.16")
)
# A server can send any text as "remote:" lines, and git puts a text/plain error body there,
# so only a few short ones are kept.
_REMOTE_LINE_PREFIX = "remote:"
_MAX_REMOTE_LINES = 5
_MAX_REMOTE_LINE_CHARS = 200

_LOGGER = logging.getLogger(__name__)


class _ProcessLock:
    """A re-entrant lock that pickles as a new, unlocked lock.

    Spark pickles the connector by value in the merged single-file build, and a bare
    ``threading.RLock`` cannot be pickled.
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()

    def __enter__(self) -> "_ProcessLock":
        self._lock.acquire()
        return self

    def __exit__(self, *exc_info) -> None:
        self._lock.release()

    def __reduce__(self):
        return (_ProcessLock, ())


class _ProcessRoot:
    """Holds this process's private scratch directory. Pickles as an empty holder."""

    def __init__(self) -> None:
        self.path: Optional[Path] = None

    def __reduce__(self):
        return (_ProcessRoot, ())


_ROOT_LOCK = _ProcessLock()
_FETCH_LOCK = _ProcessLock()
_ROOT = _ProcessRoot()


class GitCommandError(RuntimeError):
    """A git command failed. The message has credentials redacted.

    ``returncode`` is git's exit status, or None when the command never reported one
    (a timeout). Callers that treat one status as an expected answer check it.
    """

    def __init__(self, message: str, returncode: Optional[int] = None) -> None:
        super().__init__(message)
        self.returncode = returncode


def _process_root() -> Path:
    """Private 0700 directory for this process: mirrors, ssh key files, and HOME for git."""
    with _ROOT_LOCK:
        if _ROOT.path is None or not _ROOT.path.exists():
            _ROOT.path = Path(tempfile.mkdtemp(prefix="lakeflow-git-"))
            atexit.register(shutil.rmtree, str(_ROOT.path), True)
        return _ROOT.path


# Root-owned system directories searched after PATH. Some Spark worker processes (the streaming
# source runner on some runtimes) start with a PATH that leaves these out.
_SYSTEM_BIN_DIRS = ("/usr/bin", "/usr/local/bin", "/bin")


def _search_path() -> str:
    """PATH with the system directories appended, for git and for the ssh that git starts."""
    entries = [e for e in os.environ.get("PATH", os.defpath).split(os.pathsep) if e]
    return os.pathsep.join(entries + [d for d in _SYSTEM_BIN_DIRS if d not in entries])


def _git_binary() -> str:
    path = shutil.which("git", path=_search_path())
    if path is None:
        raise RuntimeError(
            "The git connector needs the 'git' executable, but it is not on PATH "
            f"({os.environ.get('PATH', '')!r}) or in {', '.join(_SYSTEM_BIN_DIRS)}. "
            "Install git on the cluster or host and retry."
        )
    version_out = subprocess.run(
        [path, "--version"], capture_output=True, text=True, check=False, timeout=60
    ).stdout
    match = _GIT_VERSION_RE.search(version_out)
    if match is None or (int(match.group(1)), int(match.group(2))) < MIN_GIT_VERSION:
        raise RuntimeError(
            f"The git connector needs git {MIN_GIT_VERSION[0]}.{MIN_GIT_VERSION[1]} or newer; "
            f"found: {version_out.strip() or 'unknown'}"
        )
    return path


def validate_repo_url(repo_url: str) -> str:
    """Accept only the URL forms the connector supports, and reject option injection."""
    if not repo_url or not repo_url.strip():
        raise ValueError("table option 'repo_url' is required")
    if any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in repo_url):
        raise ValueError("repo_url must not contain whitespace or control characters")
    if repo_url.startswith("-"):
        raise ValueError(f"repo_url must not start with '-': {repo_url!r}")
    if "?" in repo_url or "#" in repo_url:
        # urlsplit ends the authority at ? and #, while git and ssh read on, so a host
        # check on the split URL can name a different host from the one git connects to.
        raise ValueError("repo_url must not contain '?' or '#'")

    if "://" not in repo_url:
        if _SCP_LIKE_URL.match(repo_url):
            return repo_url
        raise ValueError(
            "repo_url must be an https://, http:// or ssh:// URL, "
            "or an ssh form such as git@host:org/repo.git (the path after the colon may not "
            "contain '@' or ':'; use an ssh:// URL for those)"
        )

    parts = urlsplit(repo_url)
    scheme = parts.scheme.lower()
    if scheme not in ALLOWED_SCHEMES:
        raise ValueError(
            f"repo_url scheme {scheme!r} is not allowed; use one of {', '.join(ALLOWED_SCHEMES)}"
        )
    if scheme == "file":
        if parts.netloc not in ("", "localhost") or parts.path in ("", "/"):
            raise ValueError("file repo_url must be file:///absolute/path to a repository")
        return repo_url

    _ = parts.port  # raises ValueError for a malformed port
    if not parts.hostname or not parts.hostname[0].isalnum():
        raise ValueError(f"repo_url has no valid host: {repo_url!r}")
    if "@" in parts.netloc:
        userinfo = parts.netloc.rpartition("@")[0]
        # Credentials in the URL would be echoed in errors and process lists.
        if scheme in ("http", "https") or ":" in userinfo or not _PLAIN_USER.match(userinfo):
            raise ValueError(
                "repo_url must not embed credentials; set auth_type and its connection parameters"
            )
    return repo_url


def _scp_host(url: str) -> str:
    """The host of an scp-style URL as git reads it: after the user, before the first colon."""
    return url.partition(":")[0].rpartition("@")[2]


def endpoint_of(url: str) -> tuple:
    """(scheme, host, port) that a repository or base URL names.

    scp-style (user@host:path) and ssh:// URLs name an ssh endpoint, on port 22 unless a
    port is given.
    """
    if "://" not in url:
        return ("ssh", _scp_host(url).lower(), 22)
    parts = urlsplit(url)
    scheme = parts.scheme.lower()
    if scheme == "ssh":
        return ("ssh", parts.hostname, parts.port or 22)
    return scheme, parts.hostname, parts.port


# Test-only switch for the local-repository guard. A pipeline cannot set process environment
# variables, so no connection or table option can turn the guard off. It is read at call time
# so a test can set and clear it.
LOCAL_REPOS_TEST_ENV = "LAKEFLOW_GIT_ALLOW_LOCAL_REPOS"


def local_repos_allowed() -> bool:
    return os.environ.get(LOCAL_REPOS_TEST_ENV) == "1"


def is_forbidden_address(address) -> bool:
    """True for an address on this machine or its link: loopback, unspecified (0.0.0.0 reaches
    this machine), link-local (cloud metadata), multicast, reserved, or a cloud metadata service.

    Private ranges are allowed, because self-hosted git servers live on them.
    """
    if isinstance(address, ipaddress.IPv6Address):
        embedded = address.ipv4_mapped or address.sixtofour
        if embedded is not None and is_forbidden_address(embedded):
            return True
    return (
        address.is_loopback
        or address.is_unspecified
        or address.is_link_local
        or address.is_multicast
        or address.is_reserved
        or address in _METADATA_ADDRESSES
    )


def _proc_lines(path: str) -> list:
    try:
        with open(path, encoding="ascii", errors="replace") as handle:
            return handle.read().splitlines()
    except OSError:
        return []


def local_addresses() -> set:
    """Addresses of this machine's interfaces and of its default gateways (Linux), best effort.

    A service bound to 0.0.0.0 answers on every interface address, not only on loopback, and
    the gateway of a container is the host that runs it.
    """
    found = set()
    trie = _proc_lines("/proc/net/fib_trie")
    for index, line in enumerate(trie[1:], start=1):
        if line.strip().endswith("host LOCAL"):
            found.add(trie[index - 1].strip().lstrip("|-+ ").strip())
    for line in _proc_lines("/proc/net/if_inet6"):
        fields = line.split()
        if fields and len(fields[0]) == 32:
            found.add(":".join(fields[0][i : i + 4] for i in range(0, 32, 4)))
    for line in _proc_lines("/proc/net/route")[1:]:
        fields = line.split()
        if len(fields) > 2 and fields[2] != "00000000":
            try:
                found.add(str(ipaddress.IPv4Address(bytes.fromhex(fields[2])[::-1])))
            except ValueError:
                pass
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None):
            found.add(info[4][0].split("%")[0])
    except OSError:
        pass
    addresses = set()
    for text in found:
        try:
            addresses.add(ipaddress.ip_address(text))
        except ValueError:
            pass
    return addresses


def _literal_address(host: str):
    """The address a host names without DNS, in any form the resolver accepts, or None.

    ``inet_aton`` reads the legacy IPv4 forms (``127.1``, ``2130706433``, ``0x7f000001``)
    that curl and ssh also accept.
    """
    try:
        return ipaddress.ip_address(host)
    except ValueError:
        pass
    try:
        return ipaddress.IPv4Address(socket.inet_aton(host))
    except OSError:
        return None


def is_local_repo(repo_url: str) -> bool:
    """True when the URL names this machine without a DNS lookup.

    That is a file:// URL, a localhost name, or a literal forbidden address (see
    :func:`is_forbidden_address`). Names that resolve to one are refused by
    :func:`resolve_endpoint`, before git connects.
    """
    scheme, host, _ = endpoint_of(repo_url)
    if scheme == "file":
        return True
    if not host:
        return False
    host = host.rstrip(".").lower()
    if host == "localhost" or host.endswith(".localhost"):
        return True
    address = _literal_address(host)
    return address is not None and is_forbidden_address(address)


def resolve_endpoint(repo_url: str) -> tuple:
    """``(scheme, host, port, addresses)`` of a network URL, refusing forbidden addresses.

    Every address the name resolves to is checked, so a name with one public and one local
    address is refused.
    """
    scheme, host, port = endpoint_of(repo_url)
    if scheme not in _NETWORK_SCHEMES or not host:
        raise ValueError(
            f"repo_url is not a network URL: {describe_endpoint((scheme, host, port))}"
        )
    port = port or _DEFAULT_PORTS[scheme]
    try:
        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except (OSError, UnicodeError) as error:
        raise ValueError(
            f"could not resolve {describe_endpoint((scheme, host, port))}: {error}"
        ) from None
    addresses = sorted({ipaddress.ip_address(info[4][0].split("%")[0]) for info in infos}, key=str)
    own = local_addresses()
    if not addresses or any(is_forbidden_address(a) or a in own for a in addresses):
        raise ValueError(
            "table option 'repo_url' names a repository on this machine or a link-local "
            f"address ({describe_endpoint((scheme, host, port))} resolves to one), which is "
            "refused. Local repositories are not read in production."
        )
    return scheme, host, port, addresses


def require_sha(value: str) -> str:
    if not isinstance(value, str) or not _SHA_RE.match(value):
        raise ValueError(f"expected a git object name, got {value!r}")
    return value


def clean_error_text(text: str) -> str:
    """Error text with control characters replaced and its length capped.

    It holds lines the remote server sent, which could carry terminal escapes or flood a log.
    """
    cleaned = "".join(
        "?" if (ord(ch) < 0x20 and ch not in "\n\t") or 0x7F <= ord(ch) <= 0x9F else ch
        for ch in text
    )
    lines, remote_lines = [], 0
    for line in cleaned.split("\n"):
        if line.startswith(_REMOTE_LINE_PREFIX):
            remote_lines += 1
            if remote_lines > _MAX_REMOTE_LINES:
                continue
            if len(line) > _MAX_REMOTE_LINE_CHARS:
                line = line[:_MAX_REMOTE_LINE_CHARS] + " ..."
        lines.append(line)
    if remote_lines > _MAX_REMOTE_LINES:
        lines.append(f"({remote_lines - _MAX_REMOTE_LINES} more lines from the server not shown)")
    cleaned = "\n".join(lines)
    if len(cleaned) > _MAX_ERROR_CHARS:
        cleaned = cleaned[:_MAX_ERROR_CHARS] + " ... (truncated)"
    return cleaned


def base_endpoint_of(base_url: str, auth_type: str) -> tuple:
    """The endpoint that receives the credentials: an https origin, or an ssh host and port."""
    text = base_url.strip()
    if "?" in text or "#" in text:
        raise ValueError("base_url must not contain '?' or '#'")
    if auth_type == "https_token":
        parts = urlsplit(text)
        if parts.scheme.lower() != "https" or not parts.hostname:
            raise ValueError(
                "base_url must be an https:// URL, for example https://github.com, when "
                "auth_type is https_token"
            )
        return endpoint_of(text)
    if ("://" in text and urlsplit(text).scheme.lower() != "ssh") or (
        "://" not in text and not _SCP_HOST_ONLY.match(text)
    ):
        raise ValueError(
            "base_url must be an ssh:// URL or an ssh host such as git@github.com when "
            "auth_type is ssh_key"
        )
    endpoint = endpoint_of(text)
    if not endpoint[1]:
        raise ValueError("base_url does not name a host when auth_type is ssh_key")
    return endpoint


def describe_endpoint(endpoint: tuple) -> str:
    """Scheme, host and port of an endpoint, for error messages. Never includes a path."""
    scheme, host, port = endpoint
    if host is None:
        return f"{scheme}:// (no host)"
    if scheme == "ssh":
        return f"ssh host {host} port {port}"
    return f"{scheme}://{host}" + (f":{port}" if port else "")


def same_endpoint(repo_url: str, base: tuple, auth_type: str) -> bool:
    endpoint = endpoint_of(repo_url)
    if auth_type == "ssh_key":
        # The key is offered only to ssh hosts, so the scheme is not part of the match.
        return endpoint[1:] == base[1:]
    return endpoint == base


def parse_bool_option(value: Optional[str], name: str, default: bool) -> bool:
    if value is None or value.strip() == "":
        return default
    lowered = value.strip().lower()
    if lowered in ("true", "false"):
        return lowered == "true"
    raise ValueError(f"'{name}' must be 'true' or 'false', got {value!r}")


@dataclass(frozen=True)
class GitAuth:
    """Connection-level credentials. ``token`` and ``ssh_private_key`` are secrets."""

    auth_type: str = "none"
    username: str = ""
    token: str = field(default="", repr=False)
    ssh_private_key: str = field(default="", repr=False)
    ssh_known_hosts: str = ""

    @classmethod
    def from_options(cls, options: dict) -> "GitAuth":
        auth_type = (options.get("auth_type") or "none").strip().lower()
        if auth_type not in AUTH_TYPES:
            raise ValueError(
                f"auth_type {auth_type!r} is not supported; use one of {', '.join(AUTH_TYPES)}"
            )
        if auth_type == "https_token":
            token = options.get("token") or ""
            if not token:
                raise ValueError(
                    "auth_type 'https_token' requires the 'token' connection parameter"
                )
            return cls("https_token", username=options.get("username") or "", token=token)
        if auth_type == "ssh_key":
            key = (options.get("ssh_private_key") or "").strip()
            if not key:
                raise ValueError(
                    "auth_type 'ssh_key' requires the 'ssh_private_key' connection parameter"
                )
            # Host keys are always checked. A switch to turn that off could be set by any
            # table option when the connection leaves it unset.
            known_hosts = options.get("ssh_known_hosts") or ""
            if not known_hosts.strip():
                raise ValueError(
                    "auth_type 'ssh_key' requires the 'ssh_known_hosts' connection parameter "
                    "(ssh_known_hosts is required): paste the output of ssh-keyscan for the host"
                )
            return cls("ssh_key", ssh_private_key=key + "\n", ssh_known_hosts=known_hosts)
        return cls()

    def fingerprint(self) -> str:
        material = "\0".join(
            [
                self.auth_type,
                self.username,
                self.token,
                self.ssh_private_key,
                self.ssh_known_hosts,
            ]
        )
        return hashlib.sha256(material.encode("utf-8")).hexdigest()


KIND_REFS = "refs"  # ls-remote only; the mirror holds no objects
KIND_TREELESS = "treeless"  # commits and tags: partial clone without trees
KIND_FULL = "full"  # file changes and file contents: every object
KIND_SNAPSHOT = "snapshot"  # one resolved ref of the files table, fetched with depth 1
_KINDS = (KIND_REFS, KIND_TREELESS, KIND_FULL, KIND_SNAPSHOT)
_SNAPSHOT_REF = "refs/lakeflow/snapshot"
_LAZY_FETCH_VAR = "GIT_NO_LAZY_FETCH"
# Written last in a mirror's setup, so a setup that failed partway is started again.
_READY_MARKER = "lakeflow-ready"




def tip_value(ref: dict) -> str:
    """The commit a ref names with annotated tags peeled.

    ``peeled_sha`` is the wire's fully peeled object, or a mirror's object one level down,
    which :meth:`GitRepo.peel` completes for nested tags.
    """
    return ref["peeled_sha"] or ref["target_sha"]


def _digest(pairs) -> str:
    return hashlib.sha256(json.dumps(sorted(pairs)).encode("utf-8")).hexdigest()


def tip_digest(refs) -> str:
    """Digest of the ``ref_name -> tip`` map. Equal digests mean equal tips, whether the map came from ls-remote or a mirror."""
    return _digest((ref["ref_name"], tip_value(ref)) for ref in refs)


def object_digest(refs) -> str:
    """Digest of the ``ref_name -> target`` map, each target being the object the ref names.

    An annotated tag names its tag object, so re-creating it on the same commit changes this
    digest. :func:`tip_digest` peels to the commit and does not change.
    """
    return _digest((ref["ref_name"], ref["target_sha"]) for ref in refs)


def parse_ls_remote(text: str) -> tuple:
    """Parse ``git ls-remote --symref`` output into ``(refs, head_target, head_sha)``.

    ``refs`` lists the branches and tags with the same fields as a mirror's refs. The
    ``^{}`` line that follows an annotated tag gives its fully peeled object.
    """
    head_target = None
    head_sha = None
    shas: dict = {}
    peeled: dict = {}
    for line in text.splitlines():
        if line.startswith("ref: "):
            target, _, name = line[len("ref: ") :].partition("\t")
            if name == "HEAD":
                head_target = target
            continue
        sha, _, name = line.partition("\t")
        if not _SHA_RE.match(sha):
            raise ValueError(
                "git ls-remote returned a line that does not start with an object name"
            )
        if name == "HEAD":
            head_sha = sha
        elif name.endswith("^{}"):
            peeled[name[:-3]] = sha
        elif name:
            shas[name] = sha
    refs = []
    for name in sorted(shas):
        if name.startswith("refs/heads/"):
            ref_type, peeled_sha = "branch", None
        elif name.startswith("refs/tags/"):
            ref_type, peeled_sha = "tag", peeled.get(name)
        else:
            continue
        refs.append(
            {
                "ref_name": name,
                "ref_type": ref_type,
                "target_sha": shas[name],
                "peeled_sha": peeled_sha,
            }
        )
    return refs, head_target, head_sha


def _with_config(env: dict, pairs: list) -> dict:
    """``env`` with git config ``pairs`` set through GIT_CONFIG_COUNT, replacing any set before."""
    out = {
        k: v
        for k, v in env.items()
        if not k.startswith(("GIT_CONFIG_KEY_", "GIT_CONFIG_VALUE_")) and k != "GIT_CONFIG_COUNT"
    }
    out["GIT_CONFIG_COUNT"] = str(len(pairs))
    for index, (key, value) in enumerate(pairs):
        out[f"GIT_CONFIG_KEY_{index}"] = key
        out[f"GIT_CONFIG_VALUE_{index}"] = value
    return out


class _GitWatchdog:
    """Kills git when one blocking read from it stays blocked for GIT_TIMEOUT_SECONDS.

    One thread per git process, armed only around each read. The time a consumer spends
    between reads is not git's time, and a slow consumer must not get a healthy git killed.
    """

    def __init__(self, proc: subprocess.Popen, fired: threading.Event) -> None:
        self._proc = proc
        self._fired = fired
        self._cond = threading.Condition()
        self._due: Optional[float] = None
        self._closed = False
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        with self._cond:
            while not self._closed:
                if self._due is None:
                    self._cond.wait()
                    continue
                remaining = self._due - time.monotonic()
                if remaining > 0:
                    self._cond.wait(remaining)
                    continue
                self._due = None
                self._fired.set()
                self._proc.kill()

    def __enter__(self) -> None:
        with self._cond:
            self._due = time.monotonic() + GIT_TIMEOUT_SECONDS
            self._cond.notify()

    def __exit__(self, *exc_info) -> None:
        # No notify: a timed wait that wakes after this disarm finds _due unset and waits again.
        with self._cond:
            self._due = None

    def close(self) -> None:
        with self._cond:
            self._closed = True
            self._cond.notify()
        self._thread.join()


class GitRepo:
    """One repository as a mirror of the given kind, created on first use.

    A mirror is fetched only when the remote's branches and tags differ from the last
    fetch, so a read with no changes costs one ls-remote and no fetch.
    """

    def __init__(self, repo_url: str, auth: GitAuth, kind: str = KIND_FULL):
        if kind not in _KINDS:
            raise ValueError(f"unknown mirror kind {kind!r}")
        self.url = validate_repo_url(repo_url)
        self.kind = kind
        self._auth = auth
        self._git = _git_binary()
        self._secrets: list[str] = []

        if auth.auth_type == "https_token" and urlsplit(self.url).scheme != "https":
            raise ValueError("auth_type 'https_token' requires an https:// repo_url")
        if auth.auth_type != "ssh_key" and endpoint_of(self.url)[0] == "ssh":
            # Without a key there is nothing for ssh to offer, and ssh would otherwise reach
            # for the compute account's own keys.
            raise ValueError("an ssh repo_url requires auth_type 'ssh_key'")

        root = _process_root()
        key = hashlib.sha256(f"{self.url}\0{auth.fingerprint()}\0{kind}".encode("utf-8"))
        self._mirror = root / f"{kind}-{key.hexdigest()[:24]}"
        self._config_pairs: list = []
        self._env = self._build_env(root)
        self._env_lazy = {k: v for k, v in self._env.items() if k != _LAZY_FETCH_VAR}
        # object_digest of the refs the mirror was last fetched to.
        self._synced: Optional[str] = None
        # Snapshot commits whose tree and blobs are in the mirror.
        self._complete: set = set()

    # ------------------------------------------------------------------
    # environment and credentials
    # ------------------------------------------------------------------

    def _build_env(self, root: Path) -> dict:
        # Start from an empty environment so that no caller GIT_* variable (GIT_DIR,
        # GIT_TRACE, a credential helper) changes what this connector does.
        protocols = ALLOWED_SCHEMES if local_repos_allowed() else _NETWORK_SCHEMES
        env = {
            "PATH": _search_path(),
            "HOME": str(root),
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_TERMINAL_PROMPT": "0",
            # file is allowed only under the test switch, so nothing a remote sends can make
            # git read this machine's disk.
            "GIT_ALLOW_PROTOCOL": ":".join(protocols),
            # A partial clone would otherwise fetch each missing object on its own, one
            # process per object. Reads fail at once instead. Fetches are not affected.
            _LAZY_FETCH_VAR: "1",
        }
        # A redirect would send git to a host that was never checked (see _network_env), and
        # git does not re-check the auth header's scope when it follows one. A moved
        # repository has to be configured at its new URL.
        config = [("http.followRedirects", "false")]
        # -F skips the system ssh config, so no ProxyCommand or other setting from the host
        # applies. BatchMode stops ssh from prompting.
        # ssh reads ~ from the account's passwd entry, not HOME, so the account's own keys,
        # agent and known_hosts are switched off explicitly.
        ssh = [
            "ssh",
            "-F",
            os.devnull,
            "-o",
            "BatchMode=yes",
            "-o",
            "IdentitiesOnly=yes",
            "-o",
            "IdentityAgent=none",
            "-o",
            f"GlobalKnownHostsFile={os.devnull}",
        ]
        auth = self._auth
        if auth.auth_type == "https_token":
            parts = urlsplit(self.url)
            username = auth.username or "x-access-token"
            basic = base64.b64encode(f"{username}:{auth.token}".encode("utf-8")).decode("ascii")
            self._secrets.extend([auth.token, basic])
            # Scoping the header to the repo's origin keeps it off other hosts.
            header_key = f"http.{parts.scheme}://{parts.netloc}/.extraHeader"
            config.append((header_key, f"Authorization: Basic {basic}"))
        elif auth.auth_type == "ssh_key":
            key_path = self._write_private_file(root, "key-", auth.ssh_private_key)
            known_hosts = self._write_private_file(root, "known-hosts-", auth.ssh_known_hosts)
            self._secrets.append(auth.ssh_private_key.strip())
            ssh += [
                "-i",
                shlex.quote(key_path),
                "-o",
                "StrictHostKeyChecking=yes",
                "-o",
                f"UserKnownHostsFile={shlex.quote(known_hosts)}",
            ]
        else:
            ssh += [
                "-o",
                "IdentityFile=none",
                "-o",
                "PubkeyAuthentication=no",
                "-o",
                f"UserKnownHostsFile={os.devnull}",
            ]
        env["GIT_SSH_COMMAND"] = " ".join(ssh)
        self._config_pairs = config
        return _with_config(env, config)

    def _network_env(self, env: dict) -> dict:
        """``env`` for a command that connects to the remote, after the address check.

        The host is resolved now and every address checked. For http and https, curl is then
        pinned to those addresses, so a DNS answer that changes between this check and the
        connection cannot reach this machine. ssh checks the host key, and the credentials
        are offered only to the connection's base_url host.
        """
        if local_repos_allowed():
            return env
        scheme, host, port, addresses = resolve_endpoint(self.url)
        if scheme not in ("http", "https"):
            return env
        pinned = ",".join(f"[{a}]" if a.version == 6 else str(a) for a in addresses)
        pin = ("http.curloptResolve", f"{host}:{port}:{pinned}")
        return _with_config(env, [*self._config_pairs, pin])

    @staticmethod
    def _write_private_file(root: Path, prefix: str, content: str) -> str:
        # Content-addressed, so a long-running process that creates one instance per
        # trigger writes each key to disk once, not once per trigger.
        text = content if content.endswith("\n") else content + "\n"
        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()[:24]
        path = root / f"{prefix}{digest}"
        if not path.exists():
            # Rename into place so a concurrent caller never reads a half-written key.
            staging = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
            fd = os.open(staging, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(text)
            os.replace(staging, path)
        return str(path)

    def redact(self, text: str) -> str:
        for secret in self._secrets:
            if secret:
                text = text.replace(secret, "***")
        return text

    # ------------------------------------------------------------------
    # command execution
    # ------------------------------------------------------------------

    def _argv(self, args: list[str]) -> list[str]:
        return [self._git, "--git-dir", str(self._mirror), *args]

    def _exec(self, argv: list[str], args: list[str], stdin=None, env=None) -> bytes:
        try:
            proc = subprocess.run(
                argv,
                input=stdin,
                capture_output=True,
                env=self._env if env is None else env,
                timeout=GIT_TIMEOUT_SECONDS,
                check=False,
            )
        except subprocess.TimeoutExpired:
            raise GitCommandError(
                f"git {args[0]} timed out after {GIT_TIMEOUT_SECONDS} seconds for {self.url}"
            ) from None
        if proc.returncode != 0:
            raise self._failure(args, proc.returncode, proc.stderr)
        return proc.stdout

    def _run(self, args: list[str], stdin: Optional[bytes] = None, lazy: bool = False) -> bytes:
        """Run a git command on the mirror. ``lazy`` lets it fetch missing objects (fetches only)."""
        if args[0] != "ls-remote":
            # ls-remote reads the remote alone, so it must not create a mirror.
            self._ensure_mirror()
        env = self._env_lazy if lazy else self._env
        if args[0] in ("ls-remote", "fetch"):
            env = self._network_env(env)
        return self._exec(self._argv(args), args, stdin=stdin, env=env)

    def _failure(self, args: list[str], returncode: int, stderr: bytes) -> GitCommandError:
        text = clean_error_text(self.redact(stderr.decode("utf-8", "replace")).strip())
        return GitCommandError(
            f"git {args[0]} failed (exit {returncode}) for {self.url}: {text}", returncode
        )

    def stream_nul_records(self, args: list[str]) -> Iterator[bytes]:
        """Yield NUL-terminated records from a git command without holding its whole output."""
        self._ensure_mirror()
        with tempfile.TemporaryFile() as stderr_file:
            proc = subprocess.Popen(  # pylint: disable=consider-using-with
                self._argv(args), stdout=subprocess.PIPE, stderr=stderr_file, env=self._env
            )
            timed_out = threading.Event()
            watchdog = _GitWatchdog(proc, timed_out)
            pending = b""
            finished = False
            try:
                while True:
                    with watchdog:
                        chunk = proc.stdout.read(1 << 16)
                    if not chunk:
                        finished = True
                        break
                    *complete, pending = (pending + chunk).split(b"\0")
                    yield from complete
            finally:
                watchdog.close()
                if not finished:
                    # The consumer stopped early. Git may be blocked on a full pipe, and
                    # waiting for it would have no time limit.
                    proc.kill()
                proc.stdout.close()
                return_code = proc.wait()
            # Decided after the process ends, so a timeout or a git failure is reported as such
            # rather than as the cut-short output it usually causes.
            if timed_out.is_set():
                raise GitCommandError(
                    f"git {args[0]} timed out after {GIT_TIMEOUT_SECONDS} seconds without "
                    f"progress on one read, for {self.url}"
                )
            if return_code != 0:
                stderr_file.seek(0)
                raise self._failure(args, return_code, stderr_file.read())
            if pending:
                # Every record ends with NUL, so unterminated bytes mean a cut-short output.
                raise GitCommandError(
                    f"git {args[0]} output ended in the middle of a record for {self.url}"
                )

    @contextmanager
    def blob_reader(self) -> Iterator[Callable[[str], bytes]]:
        """One ``git cat-file --batch`` process. The yielded function returns one blob's bytes.

        Requests and replies alternate, so the process is started once for any number of
        blobs and only one blob is held in memory at a time.
        """
        self._ensure_mirror()
        with tempfile.TemporaryFile() as stderr_file:
            proc = subprocess.Popen(  # pylint: disable=consider-using-with
                self._argv(["cat-file", "--batch"]),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=stderr_file,
                env=self._env,
            )
            timed_out = threading.Event()
            watchdog = _GitWatchdog(proc, timed_out)

            def read(sha: str) -> bytes:
                with watchdog:
                    try:
                        proc.stdin.write(f"{sha}\n".encode("ascii"))
                        proc.stdin.flush()
                    except OSError:
                        pass  # the process has exited; the header read below reports why
                    header = proc.stdout.readline().split()
                    if timed_out.is_set():
                        raise GitCommandError(
                            f"git cat-file timed out after {GIT_TIMEOUT_SECONDS} seconds "
                            f"without progress on one read, for {self.url}"
                        )
                    if len(header) == 2 and header[1] == b"missing":
                        raise GitCommandError(
                            f"blob {sha} is missing from the mirror of {self.url}"
                        )
                    if len(header) != 3:
                        raise GitCommandError(f"git cat-file stopped early for {self.url}")
                    size = int(header[2])
                    data = proc.stdout.read(size)
                    proc.stdout.read(1)  # the newline after each object
                    if timed_out.is_set():
                        raise GitCommandError(
                            f"git cat-file timed out after {GIT_TIMEOUT_SECONDS} seconds "
                            f"without progress on one read, for {self.url}"
                        )
                if len(data) != size:
                    raise GitCommandError(f"git cat-file stopped early for {self.url}")
                return data

            try:
                yield read
            finally:
                watchdog.close()
                try:
                    proc.stdin.close()
                except OSError:
                    pass
                proc.stdout.close()
                return_code = proc.wait()
            if timed_out.is_set():
                raise GitCommandError(
                    f"git cat-file timed out after {GIT_TIMEOUT_SECONDS} seconds "
                    f"without progress on one read, for {self.url}"
                )
            if return_code != 0:
                stderr_file.seek(0)
                raise self._failure(["cat-file"], return_code, stderr_file.read())

    # ------------------------------------------------------------------
    # mirror lifecycle
    # ------------------------------------------------------------------

    def _config(self, *args: str) -> None:
        """Run ``git config`` during setup. Not via :meth:`_run`, which would re-enter setup."""
        self._exec(self._argv(["config", *args]), ["config"])

    def _ensure_mirror(self) -> None:
        with _ROOT_LOCK:
            ready = self._mirror / _READY_MARKER
            if ready.exists():
                return
            # A mirror without the marker is one whose setup failed partway, or one that was
            # removed. Either way nothing is known about its contents, so it is built again.
            shutil.rmtree(self._mirror, ignore_errors=True)
            self._synced = None
            self._complete = set()
            self._exec([self._git, "init", "--bare", "--quiet", str(self._mirror)], ["init"])
            self._config("remote.origin.url", self.url)
            if self.kind in (KIND_FULL, KIND_TREELESS):
                # Commit-graph files make the paged `git log --skip` walks several times cheaper.
                self._config("fetch.writeCommitGraph", "true")
            if self.kind == KIND_TREELESS:
                # Declares the partial clone. A missing tree is then a promised object, and
                # reads fail fast on it because lazy fetch is off.
                self._config("remote.origin.promisor", "true")
                self._config("remote.origin.partialclonefilter", "tree:0")
            ready.touch()

    def ensure_fetched(self, force: bool = False, remote: Optional[tuple] = None) -> None:
        """Bring the mirror's branches and tags up to the remote's, fetching only if they moved.

        ``remote`` is the result of :meth:`remote_refs` when the caller already ran it.
        ``force`` fetches even when the tips look unchanged, for a walk whose objects are missing.
        """
        with _FETCH_LOCK:
            self._ensure_mirror()
            refs, head_target, _ = remote if remote is not None else self.remote_refs()
            if not force and object_digest(refs) == self._synced:
                return
            started = time.monotonic()
            _LOGGER.info("git fetch starting for %s (%s mirror)", self.url, self.kind)
            args = ["fetch", "--prune", "--quiet", "--no-write-fetch-head"]
            if self.kind == KIND_TREELESS:
                args.append("--filter=tree:0")
            args += ["origin", "+refs/heads/*:refs/heads/*", "+refs/tags/*:refs/tags/*"]
            self._run(args, lazy=True)
            # A fresh bare repo points HEAD at a branch named master, so point it at the
            # remote's default branch. Otherwise HEAD does not resolve.
            if head_target and head_target.startswith("refs/heads/"):
                if self._ref_exists(head_target):
                    self._run(["symbolic-ref", "HEAD", head_target])
            self._synced = object_digest(self.local_refs())
            _LOGGER.info(
                "git fetch finished for %s in %.1fs", self.url, time.monotonic() - started
            )

    def fetch_snapshot(self, remote_name: str, remote_sha: str) -> str:
        """Fetch one remote ref with depth 1 and return its commit. Used by the snapshot mirror."""
        with _FETCH_LOCK:
            self._ensure_mirror()
            if remote_sha in self._complete:
                return remote_sha
            self._run(
                [
                    "fetch",
                    "--quiet",
                    "--no-write-fetch-head",
                    "--no-tags",
                    "--depth=1",
                    "origin",
                    f"+{remote_name}:{_SNAPSHOT_REF}",
                ],
                lazy=True,
            )
            commit = self.resolve_commit(_SNAPSHOT_REF)
            self._complete.add(commit)
            return commit

    # ------------------------------------------------------------------
    # repository operations
    # ------------------------------------------------------------------

    def remote_refs(self) -> tuple:
        """Branches, tags and HEAD of the remote as ``(refs, head_target, head_sha)``. One ls-remote call."""
        out = self._run(
            ["ls-remote", "--symref", self.url, "HEAD", "refs/heads/*", "refs/tags/*"], lazy=True
        )
        return parse_ls_remote(decode_ref_text(out))

    def resolve_remote_ref(self, ref: str) -> Optional[tuple]:
        """``(remote_name, commit_sha)`` of a branch, tag or HEAD on the remote, or None.

        Tags are tried before branches, as git's own lookup does. Commit shas, globs and
        other revision expressions return None, so the caller resolves them locally.
        """
        if ref == "HEAD":
            names = ("HEAD",)
        elif ref.startswith("refs/"):
            names = (ref,)
        elif any(ch in ref for ch in "*?["):
            return None
        else:
            names = (f"refs/tags/{ref}", f"refs/heads/{ref}")
        out = self._run(["ls-remote", "--symref", self.url, *names], lazy=True)
        refs, _, head_sha = parse_ls_remote(decode_ref_text(out))
        if names == ("HEAD",):
            return ("HEAD", head_sha) if head_sha else None
        tips = {r["ref_name"]: tip_value(r) for r in refs}
        for name in names:
            if name in tips:
                return name, tips[name]
        return None

    def _ref_exists(self, ref: str) -> bool:
        try:
            self._run(["show-ref", "--verify", "--quiet", ref])
        except GitCommandError:
            return False
        return True

    def for_each_ref(self) -> bytes:
        fmt = (
            "%(refname)%00%(objectname)%00%(objecttype)%00%(*objectname)%00%(*objecttype)%00"
            "%(taggername)%00%(taggeremail)%00%(taggerdate:unix)%00%(contents)%00"
        )
        return self._run(["for-each-ref", f"--format={fmt}", "refs/heads", "refs/tags"])

    def local_refs(self) -> list:
        """The mirror's branches and tags, with the same fields as :meth:`remote_refs`."""
        return parse_ref_records(self.for_each_ref(), self.peel)

    def peel(self, ref: str) -> Optional[tuple]:
        """Dereference a (possibly nested) tag to ``(sha, type)`` of the object it names.

        The type is ``missing`` when the object is not in the mirror. A treeless mirror lacks
        only trees and blobs, so a missing object is never a commit.
        """
        try:
            sha = self._run(
                ["rev-parse", "--verify", "--quiet", "--end-of-options", f"{ref}^{{}}"]
            ).decode("ascii").strip()
        except GitCommandError as error:
            # With --quiet, rev-parse exits 1 when the name does not resolve. Any other failure
            # (a lock, I/O, a crash) is not an answer about the ref, so it is raised.
            if error.returncode == 1:
                return None
            raise
        if not sha:
            return None
        # --batch-check reports a missing object as text, so only a real failure raises.
        kind = self._run(
            ["cat-file", "--batch-check=%(objecttype)"], stdin=f"{sha}\n".encode("ascii")
        ).decode("ascii").strip()
        return sha, kind

    def resolve_commit(self, rev: str) -> str:
        try:
            out = self._run(
                ["rev-parse", "--verify", "--quiet", "--end-of-options", f"{rev}^{{commit}}"]
            )
        except GitCommandError:
            raise ValueError(f"ref {rev!r} does not resolve to a commit in {self.url}") from None
        return out.decode("ascii").strip()

    def has_commit(self, sha: str) -> bool:
        require_sha(sha)
        try:
            return self._run(["cat-file", "-t", sha]).decode("ascii").strip() == "commit"
        except GitCommandError:
            return False

    def present_objects(self, shas) -> set:
        shas = sorted(set(shas))
        if not shas:
            return set()
        out = self._run(
            ["cat-file", "--batch-check=%(objectname) %(objecttype)"],
            stdin=("\n".join(shas) + "\n").encode("ascii"),
        )
        present = set()
        for line in out.decode("ascii", "replace").splitlines():
            sha, _, kind = line.partition(" ")
            if kind and kind != "missing":
                present.add(sha)
        return present

    def log(self, extra_args: list[str], tips, excludes, skip: int, count: int) -> bytes:
        """``git log`` over ``tips`` minus ``excludes``, one page of ``count`` commits.

        Revisions go through ``--stdin`` so that a large branch or tag list cannot
        exceed the argv limit.
        """
        for sha in [*tips, *excludes]:
            require_sha(sha)
        revs = "".join(f"{sha}\n" for sha in tips) + "".join(f"^{sha}\n" for sha in excludes)
        args = ["log", "-z", f"--skip={skip}", f"--max-count={count}", *extra_args, "--stdin"]
        return self._run(args, stdin=revs.encode("ascii"))

    def stream_tree(self, commit: str) -> Iterator[bytes]:
        return self.stream_nul_records(["ls-tree", "-r", "-l", "-z", commit])


class _MirrorCache:
    """The mirrors this process has used, shared by every connector instance in it.

    Pickles as an empty cache, so a connector shipped to another process starts clean.
    """

    def __init__(self) -> None:
        self._lock = _ProcessLock()
        self._repos: dict = {}

    def __reduce__(self):
        return (_MirrorCache, ())

    def get(self, repo_url: str, auth: GitAuth, kind: str) -> GitRepo:
        with self._lock:
            key = (repo_url, auth.fingerprint(), kind)
            repo = self._repos.get(key)
            if repo is None:
                repo = GitRepo(repo_url, auth, kind)
                self._repos[key] = repo
            return repo

    def peek(self, repo_url: str, auth: GitAuth, kind: str) -> Optional[GitRepo]:
        with self._lock:
            return self._repos.get((repo_url, auth.fingerprint(), kind))


_MIRRORS = _MirrorCache()
