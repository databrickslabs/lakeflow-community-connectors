"""Filesystem helpers for KX KDB HDB discovery."""

from __future__ import annotations

import logging
import os
import re
import threading
import time
from dataclasses import dataclass
from datetime import date
from typing import Sequence

from databricks.labs.community_connector.sources.kx_kdb.process_local import ProcessLocal

_DATE_INPUT_PATTERNS = (
    re.compile(r"^(\d{4})\.(\d{2})\.(\d{2})$"),
    re.compile(r"^(\d{4})-(\d{2})-(\d{2})$"),
    re.compile(r"^(\d{4})/(\d{2})/(\d{2})$"),
)
_UNSAFE_NAME_CHARS = re.compile(r"[/\\\x00-\x1f\x7f]")
# Bounds how long a long-lived Python worker can reuse a directory listing.
_DISCOVERY_CACHE_TTL_SECONDS = 300

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _RootDiscovery:
    created_at: float
    root_path: str
    date_partitions: tuple[str, ...]


@dataclass(frozen=True)
class _TableDiscovery:
    created_at: float
    actual_name: str
    first_partition: str
    latest_partition: str
    partitions: tuple[str, ...]


@dataclass(frozen=True)
class _TablesDiscovery:
    created_at: float
    tables: tuple[str, ...]


class _DiscoveryCache(ProcessLocal):
    """Process-shared FUSE metadata cache."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._roots: dict[str, _RootDiscovery] = {}
        self._tables: dict[tuple[str, str], _TableDiscovery] = {}
        self._table_lists: dict[tuple[str, int], _TablesDiscovery] = {}

    def clear(self) -> None:
        with self._lock:
            self._roots.clear()
            self._tables.clear()
            self._table_lists.clear()

    @staticmethod
    def _is_fresh(created_at: float) -> bool:
        return time.monotonic() - created_at < _DISCOVERY_CACHE_TTL_SECONDS

    def root(self, root_path: str, *, refresh: bool = False) -> _RootDiscovery:
        normalized_root = str(root_path).rstrip("/")
        with self._lock:
            cached = self._roots.get(normalized_root)
            if cached is not None and not refresh and self._is_fresh(cached.created_at):
                logger.info(
                    "KX_DISCOVERY event=root_dates_cache_hit dates=%s",
                    len(cached.date_partitions),
                )
                return cached

            started = time.perf_counter()
            date_partitions = tuple(_scan_date_partitions(normalized_root))
            self._roots[normalized_root] = _RootDiscovery(
                created_at=time.monotonic(),
                root_path=normalized_root,
                date_partitions=date_partitions,
            )
            logger.info(
                "KX_DISCOVERY event=root_dates_build duration_ms=%s dates=%s",
                round((time.perf_counter() - started) * 1000),
                len(date_partitions),
            )
            return self._roots[normalized_root]

    def table(self, root_path: str, table_name: str) -> _TableDiscovery:
        normalized_root = str(root_path).rstrip("/")
        normalized_table = str(table_name).strip().lower()
        key = (normalized_root, normalized_table)
        with self._lock:
            cached = self._tables.get(key)
            if cached is not None and self._is_fresh(cached.created_at):
                logger.info(
                    "KX_DISCOVERY event=table_cache_hit table=%s partitions=%s",
                    normalized_table,
                    len(cached.partitions),
                )
                return cached

            started = time.perf_counter()
            # Rebuilding an expired table entry from a root listing that is
            # itself almost expired would double how stale new dates can be.
            root = self.root(normalized_root, refresh=cached is not None)
            actual_name, first_partition, latest_partition = _find_table_boundaries(
                root.root_path,
                root.date_partitions,
                normalized_table,
                known=cached,
            )
            partitions = _candidate_table_partitions(
                root.date_partitions,
                first_partition,
                latest_partition,
            )
            discovered = _TableDiscovery(
                created_at=time.monotonic(),
                actual_name=actual_name,
                first_partition=first_partition,
                latest_partition=latest_partition,
                partitions=partitions,
            )
            self._tables[key] = discovered
            logger.info(
                "KX_DISCOVERY event=table_build duration_ms=%s table=%s "
                "partitions=%s first=%s latest=%s",
                round((time.perf_counter() - started) * 1000),
                normalized_table,
                len(partitions),
                first_partition,
                latest_partition,
            )
            return discovered

    def list_tables(self, root_path: str, sample_dates: int) -> tuple[str, ...]:
        normalized_root = str(root_path).rstrip("/")
        normalized_sample = max(int(sample_dates or 0), 0)
        key = (normalized_root, normalized_sample)
        with self._lock:
            cached = self._table_lists.get(key)
            if cached is not None and self._is_fresh(cached.created_at):
                logger.info(
                    "KX_DISCOVERY event=table_list_cache_hit tables=%s",
                    len(cached.tables),
                )
                return cached.tables

            started = time.perf_counter()
            root = self.root(normalized_root)
            date_partitions = root.date_partitions
            if normalized_sample:
                date_partitions = date_partitions[:normalized_sample]
            table_names: set[str] = set()
            for date_partition in date_partitions:
                for child_name in _scan_child_directories(
                    hdb_child_path(root.root_path, date_partition), missing_ok=True
                ):
                    table_names.add(child_name.lower())
            tables = tuple(sorted(table_names))
            self._table_lists[key] = _TablesDiscovery(
                created_at=time.monotonic(),
                tables=tables,
            )
            logger.info(
                "KX_DISCOVERY event=table_list_build duration_ms=%s tables=%s",
                round((time.perf_counter() - started) * 1000),
                len(tables),
            )
            return tables


_DISCOVERY_CACHE = _DiscoveryCache()


def validate_hdb_name(name: str, label: str) -> str:
    """Return ``name`` if it is a single safe path component below the HDB root."""
    text = str(name)
    if not text or text in {".", ".."} or _UNSAFE_NAME_CHARS.search(text):
        raise ValueError(
            f"Unsafe {label} {text!r}: expected a single path component without "
            "separators or control characters."
        )
    return text


def hdb_child_path(root_path: str, *parts: str) -> str:
    """Build a child path below a FUSE-mounted HDB root from validated components."""
    result = str(root_path or "").strip().rstrip("/")
    for part in parts:
        value = validate_hdb_name(part, "HDB path component")
        result = f"{result}/{value}" if result else value
    return result


def normalize_partition_date(raw_value: str | None, option: str = "") -> str | None:
    """Normalize supported date formats to KDB's YYYY.MM.DD partition format.

    ``option`` names the table option the value came from, for the error.
    """
    if raw_value is None:
        return None
    value = str(raw_value).strip()
    if not value:
        return None
    parsed = _parse_date(value)
    if parsed is None:
        source = f"{option} " if option else ""
        raise ValueError(
            f"Invalid {source}KDB partition date {value!r}; expected YYYY.MM.DD, "
            "YYYY-MM-DD, or YYYY/MM/DD."
        )
    return parsed


def _parse_date(value: str) -> str | None:
    for pattern in _DATE_INPUT_PATTERNS:
        match = pattern.match(value)
        if match is None:
            continue
        year, month, day = (int(part) for part in match.groups())
        try:
            date(year, month, day)
        except ValueError:
            return None
        return f"{year:04d}.{month:02d}.{day:02d}"
    return None


def _is_partition_name(name: str) -> bool:
    # _parse_date also accepts dashes and slashes; a partition name must already
    # be in q's dotted form.
    return _parse_date(name) == name


def _reject_symlink(entry: os.DirEntry, label: str) -> None:
    if entry.is_symlink():
        raise ValueError(
            f"HDB {label} {entry.path} is a symbolic link; symlinked HDB content is not supported."
        )


def _scan_date_partitions(root_path: str) -> list[str]:
    if "://" in str(root_path):
        raise ValueError(f"HDB root path must be a FUSE/local directory, not a URI: {root_path}")

    # Name and d_type checks only: FUSE listings return entry types, while a
    # per-entry stat on UC Volumes costs tens of milliseconds.
    date_partitions = []
    try:
        with os.scandir(root_path) as scanned:
            for entry in scanned:
                if not _is_partition_name(entry.name):
                    continue
                _reject_symlink(entry, "date partition")
                if entry.is_dir(follow_symlinks=False):
                    date_partitions.append(entry.name)
    except FileNotFoundError:
        raise FileNotFoundError(f"HDB root path does not exist: {root_path}") from None
    except NotADirectoryError:
        raise ValueError(f"HDB root path must be a directory: {root_path}") from None
    return sorted(date_partitions)


def _listed_date_missing(date_path: str) -> FileNotFoundError:
    return FileNotFoundError(
        f"HDB date partition {date_path} was listed but no longer exists. Date "
        "directories must not be removed or renamed while the connector reads the HDB."
    )


def _scan_child_directories(parent_path: str, *, missing_ok: bool = False) -> list[str]:
    """Return the subdirectory names of a listed date directory.

    A date that disappears after it was listed raises, so it cannot be taken
    for a date without tables; ``missing_ok`` is for table discovery only.
    """
    children = []
    try:
        with os.scandir(parent_path) as scanned:
            for entry in scanned:
                _reject_symlink(entry, "table directory")
                if entry.is_dir(follow_symlinks=False):
                    children.append(entry.name)
    except (FileNotFoundError, NotADirectoryError):
        if missing_ok:
            return []
        raise _listed_date_missing(parent_path) from None
    return children


def _table_directory_exists(
    root_path: str, date_partition: str, actual_name: str, *, missing_ok: bool = False
) -> bool:
    """Return whether ``actual_name`` is a directory of the date.

    Another casing of the same name on that date raises: it would never be
    read, and a stream waiting for it would stop without an error.
    """
    children = _scan_child_directories(
        hdb_child_path(root_path, date_partition), missing_ok=missing_ok
    )
    variants = _case_variants(children, actual_name.lower())
    if variants and variants != [actual_name]:
        raise _case_conflict(date_partition, sorted({actual_name, *variants}))
    return bool(variants)


def _case_variants(children: list[str], table_name: str) -> list[str]:
    """Return the child directories whose lower-case name is ``table_name``."""
    return sorted(child for child in children if child.lower() == table_name)


def _case_conflict(date_partition: str, names: list[str]) -> ValueError:
    return ValueError(
        f"HDB date partition {date_partition} has table directories {names} whose names "
        "differ only by case. q table names are case-sensitive but the connector's are "
        "not, so it cannot tell them apart. Rename the directories so that one table "
        "uses one name on every date."
    )


def scan_partition_table(
    root_path: str, date_partition: str, table_name: str
) -> dict[str, os.DirEntry] | None:
    """Return the entries of one splayed table partition, or None if it is absent.

    The date directory itself must still exist: it was listed during discovery.
    Every entry, including ``.d`` and nested-column companion files such as
    ``col#``, must be a real file or directory rather than a symbolic link.
    """
    date_path = hdb_child_path(root_path, date_partition)
    table_path = hdb_child_path(date_path, table_name)
    try:
        with os.scandir(date_path) as scanned:
            table_entry = next((entry for entry in scanned if entry.name == table_name), None)
    except (FileNotFoundError, NotADirectoryError):
        raise _listed_date_missing(date_path) from None
    if table_entry is None:
        return None
    _reject_symlink(table_entry, "table directory")
    if not table_entry.is_dir(follow_symlinks=False):
        return None
    with os.scandir(table_path) as scanned:
        entries = {entry.name: entry for entry in scanned}
    for entry in entries.values():
        _reject_symlink(entry, "column file")
    return entries


def _find_table_boundaries(
    root_path: str,
    date_partitions: tuple[str, ...],
    table_name: str,
    known: _TableDiscovery | None = None,
) -> tuple[str, str, str]:
    """Return the table's directory name and its first and newest dates.

    With ``known`` (an earlier discovery of the same table), dates up to its
    newest date are not listed again: HDB dates are immutable, so only later
    dates can add a newer partition. If a date that ``known`` relies on is no
    longer listed, the table is discovered again from scratch.
    """
    if known is not None and not {known.first_partition, known.latest_partition}.issubset(
        date_partitions
    ):
        known = None
    if known is not None:
        actual_name, first_partition = known.actual_name, known.first_partition
        floor = known.latest_partition
    else:
        actual_name = ""
        first_partition = ""
        for date_partition in date_partitions:
            # A date removed after the cached root listing (a retention job on
            # the oldest dates) is older than the table's first date, so it
            # cannot hold rows of this table that were not read.
            children = _scan_child_directories(
                hdb_child_path(root_path, date_partition), missing_ok=True
            )
            variants = _case_variants(children, table_name)
            if len(variants) > 1:
                raise _case_conflict(date_partition, variants)
            if variants:
                actual_name = variants[0]
                first_partition = date_partition
                break
        if not actual_name:
            raise ValueError(f"Table {table_name!r} was not found under the HDB root")
        floor = first_partition

    latest_partition = floor
    for date_partition in reversed(date_partitions):
        if date_partition <= floor:
            break
        if _table_directory_exists(root_path, date_partition, actual_name):
            latest_partition = date_partition
            break
    return actual_name, first_partition, latest_partition


def _candidate_table_partitions(
    date_partitions: tuple[str, ...],
    first_partition: str,
    latest_partition: str,
) -> tuple[str, ...]:
    return tuple(
        partition
        for partition in date_partitions
        if first_partition <= partition <= latest_partition
    )


def clear_discovery_cache() -> None:
    """Clear process-shared discovery metadata, primarily for tests."""
    _DISCOVERY_CACHE.clear()


def discover_tables(root_path: str, sample_dates: int = 0) -> list[str]:
    """Discover logical table names by scanning date-partition directories."""
    return list(_DISCOVERY_CACHE.list_tables(root_path, sample_dates))


def resolve_table_directory_name(root_path: str, table_name: str) -> str:
    """Resolve a logical table name to the actual directory name on disk."""
    target = str(table_name).strip().lower()
    if not target:
        raise ValueError("table_name must be non-empty")
    return _DISCOVERY_CACHE.table(root_path, target).actual_name


def table_partition_exists(root_path: str, date_partition: str, table_name: str) -> bool:
    """Return whether ``table_name`` has a directory under ``date_partition``.

    Only used to pick the date the schema is read from, so a date removed after
    it was listed counts as absent rather than failing the lookup.
    """
    return _table_directory_exists(root_path, date_partition, table_name, missing_ok=True)


def latest_table_partition(root_path: str, table_name: str) -> str:
    """Return the newest date partition that contains the table directory."""
    return _DISCOVERY_CACHE.table(root_path, table_name).latest_partition


def partition_last_modified(
    entries: dict[str, os.DirEntry], names: Sequence[str] | None = None
) -> float:
    """Return the newest modification time, in epoch seconds, of a partition's files.

    With ``names``, only those entries are checked: each ``stat`` over a UC
    Volume FUSE mount costs tens of milliseconds.
    """
    selected = entries.values() if names is None else (entries[n] for n in names if n in entries)
    return max((entry.stat(follow_symlinks=False).st_mtime for entry in selected), default=0.0)


def discover_table_partitions(
    root_path: str,
    table_name: str,
    start_date: str | None = None,
    end_date: str | None = None,
) -> list[str]:
    """Return every date from the table's first to its newest directory.

    Interior dates are included even when they have no table directory, which
    is how a sparse table looks on disk; callers fail on those dates unless the
    table option ``missing_tables`` is ``skip``.
    """
    normalized_start = normalize_partition_date(start_date)
    normalized_end = normalize_partition_date(end_date)
    discovery = _DISCOVERY_CACHE.table(root_path, table_name)
    return [
        partition
        for partition in discovery.partitions
        if (normalized_start is None or partition >= normalized_start)
        and (normalized_end is None or partition <= normalized_end)
    ]
