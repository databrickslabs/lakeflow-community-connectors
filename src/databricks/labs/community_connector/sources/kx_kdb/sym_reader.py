"""Read KDB partition shapes and row ranges from a FUSE-mounted HDB root."""

from __future__ import annotations

import gc
import logging
import math
import os
import stat
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from datetime import time as time_of_day
from decimal import Decimal
from typing import Iterable, Iterator, List, Sequence

from databricks.labs.community_connector.sources.kx_kdb.conversion import (
    TypedValues,
    array_element_type,
    is_pandas_null,
    iter_records,
    to_python,
)
from databricks.labs.community_connector.sources.kx_kdb.filesystem import (
    hdb_child_path,
    partition_last_modified,
    scan_partition_table,
    validate_hdb_name,
)
from databricks.labs.community_connector.sources.kx_kdb.process_local import (
    ProcessLocalDict,
    ProcessLocalLock,
)
from databricks.labs.community_connector.sources.kx_kdb.runtime import (
    PyKxRuntimeConfig,
    prepare_pykx,
)

logger = logging.getLogger(__name__)

# Keep each row-range chunk small enough for serverless Python memory limits.
_ROW_CHUNK_SIZE = 10_000

_LOAD_SYM_DOMAIN_Q = "{[p] `sym set get hsym p}"
_READ_DOT_D_Q = "{[p] get hsym p}"
_COLUMN_COUNTS_Q = "{[paths] {count get hsym x} each paths}"
_MAP_COLUMNS_Q = "{[paths] {get hsym x} each paths}"
_MAPPED_COUNTS_Q = "{[columns] count each columns}"
_MAPPED_TYPES_Q = "{[columns] type each columns}"
# q lambdas do not capture outer locals, so ``idx`` is projected explicitly.
# Timespans (16h) become nanosecond longs because Python timedelta drops
# sub-microsecond precision. Month, date, minute, second, and time columns
# (13h, 14h, 17h-19h) become q-formatted strings with nulls as generic null.
# Rows of a nested column (a general list once indexed) get the same
# conversion one row vector at a time.
_READ_ROWS_Q = (
    "{[columns; off; m] idx: off + til m; "
    "conv: {$[16h=type x; `long$x; (type x) in 13 14 17 18 19h; "
    "{$[null x; (::); string x]} each x; x]}; "
    "{[idx; conv; c] v: c idx; $[0h=type v; conv each v; conv v]}[idx; conv] each columns}"
)
# The schema comes from the first date at or after start_date and is cached by
# table name, so start_date alone cannot pick up a new column type.
_TYPE_CHANGE_ADVICE = (
    "A column must keep its type across dates. Rewrite this date with the schema "
    "type. If the type changed for good, run a full refresh with start_date set to "
    "the first date with the new type, so the schema is inferred again; dates "
    "before start_date are not read."
)
# q types of the non-empty rows of one row range of a nested column.
_NESTED_ROW_TYPES_Q = (
    "{[c; off; m] r: c off + til m; distinct type each r where 0 < count each r}"
)
# q type number of a column vector for each ``meta`` type character. Symbol
# columns are stored enumerated (20h-76h); nested columns are general lists
# (0h) or mapped nested lists (77h and above).
_Q_TYPE_NUMBERS = {
    "b": 1,
    "g": 2,
    "x": 4,
    "h": 5,
    "i": 6,
    "j": 7,
    "e": 8,
    "f": 9,
    "c": 10,
    "s": 11,
    "p": 12,
    "m": 13,
    "d": 14,
    "z": 15,
    "n": 16,
    "u": 17,
    "v": 18,
    "t": 19,
}
# ``sym`` count and, for each picked enumerated column, its largest index in
# the row range (-1 for a column that is not enumerated).
_SYMBOL_INDEX_RANGE_Q = (
    "{[columns; pick; off; m] (count sym; {[off; m; c] $[(type c) within 20 76h; "
    "max `long$(off; m) sublist c; -1]}[off; m] each columns pick)}"
)

# Layout that q writes for a symbol list such as .d: an 8-byte header, then
# null-terminated names.
_SYMBOL_LIST_MAGIC = b"\xff\x01\x0b\x00"
_SYMBOL_LIST_HEADER_BYTES = 8
_MAX_SYMBOL_LIST_BYTES = 1 << 20
# Layout that q writes for an uncompressed, unattributed fixed-width vector: a
# 16-byte header (magic, type, attribute, 4 zero bytes, then the element count
# as a little-endian int64, or zero when the count is left to the file size)
# followed by the elements.
_SIMPLE_VECTOR_MAGIC = b"\xfe\x20"
_SIMPLE_VECTOR_HEADER_BYTES = 16
_Q_TYPE_WIDTHS = {
    1: 1,
    2: 16,
    4: 1,
    5: 2,
    6: 4,
    7: 8,
    8: 4,
    9: 8,
    10: 1,
    12: 8,
    13: 4,
    14: 4,
    15: 8,
    16: 8,
    17: 4,
    18: 4,
    19: 4,
}

_SYM_DOMAIN_LOCK = ProcessLocalLock()
_LOADED_SYM_DOMAIN: dict[str, tuple[int, int]] = ProcessLocalDict()


@dataclass(frozen=True)
class PartitionShape:
    """What one splayed table partition looks like on disk.

    ``present`` is False when the date has no directory for the table, which is
    how a sparse table looks. ``complete`` is False while the partition cannot
    be read safely; ``reason`` then says why, and ``recent`` is True when the
    only problem is that a file changed within the configured minimum age.
    ``missing_columns`` lists ``.d`` columns without a file that were allowed
    to be read as nulls, and ``columns`` lists every ``.d`` column of a
    complete partition.
    """

    present: bool
    complete: bool
    row_count: int = 0
    reason: str = ""
    recent: bool = False
    missing_columns: tuple[str, ...] = ()
    columns: tuple[str, ...] = ()


def _sym_file_path(hdb_root_path: str) -> str:
    return hdb_child_path(hdb_root_path, "sym")


def _sym_file_signature(sym_file: str) -> tuple[int, int]:
    try:
        info = os.lstat(sym_file)
    except FileNotFoundError:
        raise FileNotFoundError(f"HDB sym file does not exist: {sym_file}") from None
    if stat.S_ISLNK(info.st_mode):
        raise ValueError(
            f"HDB sym file {sym_file} is a symbolic link; symlinked HDB content is not supported."
        )
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f"HDB sym file {sym_file} is not a regular file.")
    return info.st_size, info.st_mtime_ns


def ensure_sym_domain(kx, hdb_root_path: str) -> str:
    """Load the root ``sym`` domain so enumerated columns decode to symbols."""
    sym_file = _sym_file_path(hdb_root_path)
    signature = _sym_file_signature(sym_file)
    with _SYM_DOMAIN_LOCK:
        if _LOADED_SYM_DOMAIN.get(sym_file) != signature:
            try:
                kx.q(_LOAD_SYM_DOMAIN_Q, sym_file)
            except Exception as exc:
                raise RuntimeError(
                    f"q could not load the HDB sym file {sym_file}: {type(exc).__name__}: "
                    f"{exc}. If sym is still being copied, retry once it is complete."
                ) from exc
            _LOADED_SYM_DOMAIN.clear()
            _LOADED_SYM_DOMAIN[sym_file] = signature
    return sym_file


def _text_list(value) -> list[str]:
    value = to_python(value)
    if isinstance(value, (str, bytes)):
        values: Iterable = [value]
    else:
        try:
            values = list(value)
        except TypeError:
            values = [value]
    return [_symbol_text(item) for item in values]


def _symbol_text(value) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return str(value)


def _int_list(value) -> list[int]:
    value = to_python(value)
    try:
        return [int(to_python(item)) for item in value]
    except TypeError:
        return [int(value)]


def _is_regular_file(entries: dict[str, os.DirEntry], name: str) -> bool:
    entry = entries.get(name)
    return entry is not None and entry.is_file(follow_symlinks=False)


def read_partition_shape(
    *,
    hdb_root_path: str,
    kdb_table_name: str,
    date_partition: str,
    runtime_config: PyKxRuntimeConfig,
    check_all_columns: bool,
    min_age_seconds: float = 0.0,
    allow_missing_columns: bool = False,
) -> PartitionShape:
    """Check that one table partition is fully written and return its row count.

    A partition is complete when ``.d`` exists, every column it lists has a
    file, and the counted columns have the same length. ``check_all_columns``
    counts every column; otherwise only the first column of ``.d`` that has a
    file is counted. ``min_age_seconds`` also requires the newest file to be at
    least that old. ``allow_missing_columns`` accepts ``.d`` columns without a
    file, as long as at least one column has one.
    """
    entries, partition_path, shape = _shape_prelude(
        hdb_root_path, kdb_table_name, date_partition, min_age_seconds
    )
    if shape is not None:
        return shape

    kx = prepare_pykx(runtime_config)
    ensure_sym_domain(kx, hdb_root_path)
    try:
        columns = _text_list(kx.q(_READ_DOT_D_Q, hdb_child_path(partition_path, ".d")))
    except Exception as exc:
        return _q_read_failure(partition_path, "has a .d file that q cannot read", exc)
    missing, readable, shape = _check_columns(
        entries, partition_path, columns, allow_missing_columns
    )
    if shape is not None:
        return shape

    counted = readable if check_all_columns else readable[:1]
    # ``count get col`` reads only ``col``; a nested column's values live in
    # ``col#`` and ``col##``, so a copy still writing them must also count as recent.
    recent = _recent_shape(
        entries,
        [n for name in counted for n in (name, f"{name}#", f"{name}##") if n in entries],
        partition_path,
        min_age_seconds,
    )
    if recent is not None:
        return recent
    try:
        counts = _int_list(
            kx.q(
                _COLUMN_COUNTS_Q,
                [hdb_child_path(partition_path, column) for column in counted],
            )
        )
    except Exception as exc:
        return _q_read_failure(partition_path, "has column files that q cannot read", exc)
    if len(counts) != len(counted):
        return _incomplete(
            partition_path, f"returned {len(counts)} counts for {len(counted)} columns"
        )
    if len(set(counts)) > 1:
        lengths = dict(zip(counted, counts))
        return _incomplete(partition_path, f"has columns of different lengths {lengths}")
    return PartitionShape(
        present=True,
        complete=True,
        row_count=counts[0],
        missing_columns=tuple(missing),
        columns=tuple(columns),
    )


def probe_partition_shape(
    *,
    hdb_root_path: str,
    kdb_table_name: str,
    date_partition: str,
    min_age_seconds: float = 0.0,
    allow_missing_columns: bool = False,
) -> PartitionShape | None:
    """Check one table partition from file headers only, without q.

    Applies the same checks as ``read_partition_shape`` with
    ``check_all_columns=False`` and is safe to call from several threads. The
    row count comes from the first column stored as an uncompressed,
    unattributed fixed-width vector. Returns None when ``.d`` or no column is
    in that layout (for example compressed files), so the caller can ask q.
    """
    entries, partition_path, shape = _shape_prelude(
        hdb_root_path, kdb_table_name, date_partition, min_age_seconds
    )
    if shape is not None:
        return shape
    columns = _read_symbol_list_file(hdb_child_path(partition_path, ".d"))
    if columns is None:
        return None
    missing, readable, shape = _check_columns(
        entries, partition_path, columns, allow_missing_columns
    )
    if shape is not None:
        return shape
    for column in readable:
        count = _simple_vector_length(hdb_child_path(partition_path, column), entries[column])
        if count is not None:
            recent = _recent_shape(entries, (column,), partition_path, min_age_seconds)
            if recent is not None:
                return recent
            return PartitionShape(
                present=True,
                complete=True,
                row_count=count,
                missing_columns=tuple(missing),
                columns=tuple(columns),
            )
    return None


def _incomplete(partition_path: str, reason: str) -> PartitionShape:
    return PartitionShape(present=True, complete=False, reason=f"{partition_path} {reason}")


def _q_read_failure(partition_path: str, reason: str, exc: Exception) -> PartitionShape:
    detail = f"{type(exc).__name__}: {exc}"
    # A q error (such as 'nyi on a compressed column) can look like a date that
    # is still being written, so it is logged above info level.
    logger.warning("KX KDB q could not read %s: %s", partition_path, detail)
    return _incomplete(partition_path, f"{reason} ({detail})")


def _shape_prelude(
    hdb_root_path: str, kdb_table_name: str, date_partition: str, min_age_seconds: float
) -> tuple[dict[str, os.DirEntry] | None, str, PartitionShape | None]:
    """Run the checks that need only a directory listing.

    Returns ``(entries, partition_path, shape)``; ``shape`` is set when these
    checks already decide the partition.
    """
    entries = scan_partition_table(hdb_root_path, date_partition, kdb_table_name)
    if entries is None:
        return None, "", PartitionShape(present=False, complete=True)
    partition_path = hdb_child_path(hdb_root_path, date_partition, kdb_table_name)
    if not _is_regular_file(entries, ".d"):
        return entries, partition_path, _incomplete(partition_path, "has no .d file")
    return entries, partition_path, _recent_shape(entries, (".d",), partition_path, min_age_seconds)


def _recent_shape(
    entries: dict[str, os.DirEntry],
    names: Sequence[str],
    partition_path: str,
    min_age_seconds: float,
) -> PartitionShape | None:
    """Return a recent, incomplete shape when one of ``names`` changed within the minimum age.

    Only ``.d`` and the columns the check reads are looked at: the first
    counted column for the header probe of an older date, every column for the
    q check of the newest date.
    """
    if min_age_seconds <= 0:
        return None
    age = time.time() - partition_last_modified(entries, names)
    if age >= min_age_seconds:
        return None
    return PartitionShape(
        present=True,
        complete=False,
        recent=True,
        reason=(
            f"{partition_path} was modified {age:.0f}s ago, less than the "
            f"configured minimum age of {min_age_seconds:.0f}s"
        ),
    )


def _check_columns(
    entries: dict[str, os.DirEntry],
    partition_path: str,
    columns: list[str],
    allow_missing_columns: bool,
) -> tuple[list[str], list[str], PartitionShape | None]:
    """Validate the ``.d`` columns against the files on disk.

    Returns ``(missing, readable, shape)``; ``shape`` is set when the columns
    already decide the partition.
    """
    for column in columns:
        validate_hdb_name(column, "column name")
    missing = [column for column in columns if not _is_regular_file(entries, column)]
    if missing and not allow_missing_columns:
        return missing, [], _incomplete(partition_path, f"is missing column files {missing}")
    if not columns:
        # q writes .d last, and a .d copied or written only up to its header
        # lists no names. Admitting it as an empty date would move the offset
        # past rows that are still on their way.
        return [], [], _incomplete(partition_path, "has a .d file that lists no columns")
    readable = [column for column in columns if column not in missing]
    if not readable:
        return (
            missing,
            [],
            _incomplete(partition_path, f"has no file for any column listed in .d {columns}"),
        )
    return missing, readable, None


def _read_symbol_list_file(path: str) -> list[str] | None:
    """Return the names in a q symbol-list file such as ``.d``, or None if unrecognized."""
    try:
        with open(path, "rb") as handle:
            raw = handle.read(_MAX_SYMBOL_LIST_BYTES + 1)
    except OSError:
        # Let q read it; q reports a failure with the partition and reason.
        return None
    if len(raw) > _MAX_SYMBOL_LIST_BYTES or not raw.startswith(_SYMBOL_LIST_MAGIC):
        return None
    body = raw[_SYMBOL_LIST_HEADER_BYTES:]
    if not body:
        # Only the header (or part of it): no column names yet.
        return []
    if not body.endswith(b"\0"):
        return None
    try:
        names = [name.decode("utf-8") for name in body[:-1].split(b"\0")]
    except UnicodeDecodeError:
        return None
    # q writes 0 in header bytes 4-7 of a symbol list. A writer that stores the
    # count there must agree with the names; otherwise q decides.
    stored_count = int.from_bytes(raw[4:_SYMBOL_LIST_HEADER_BYTES], "little")
    if stored_count and stored_count != len(names):
        return None
    return names


def _simple_vector_length(path: str, entry: os.DirEntry) -> int | None:
    """Return the length of an unattributed fixed-width q vector file, or None."""
    try:
        with open(path, "rb") as handle:
            header = handle.read(_SIMPLE_VECTOR_HEADER_BYTES)
        size = entry.stat(follow_symlinks=False).st_size
    except OSError:
        return None
    if (
        len(header) < _SIMPLE_VECTOR_HEADER_BYTES
        or not header.startswith(_SIMPLE_VECTOR_MAGIC)
        or any(header[3:8])
    ):
        return None
    width = _Q_TYPE_WIDTHS.get(header[2])
    payload = size - _SIMPLE_VECTOR_HEADER_BYTES
    if width is None or payload < 0 or payload % width:
        return None
    length = payload // width
    stored = int.from_bytes(header[8:16], "little")
    if stored not in (0, length):
        return None
    return length


def _chunk_slices(row_count: int, chunk_size: int) -> Iterator[tuple[int, int]]:
    """Yield ``(offset, size)`` pairs that cover exactly ``row_count`` rows."""
    for offset in range(0, max(int(row_count), 0), chunk_size):
        yield offset, min(chunk_size, row_count - offset)


def read_kdb_row_range(
    *,
    hdb_root_path: str,
    kdb_table_name: str,
    date_partition: str,
    row_offset: int,
    row_count: int,
    total_rows: int,
    runtime_config: PyKxRuntimeConfig,
    column_defs: List[dict],
    allow_missing_columns: bool = False,
) -> Iterator[dict]:
    """Read rows ``[row_offset, row_offset + row_count)`` of one table partition.

    ``total_rows`` is the partition row count seen at planning time. The read
    fails if any schema column no longer has that many rows (q would return
    nulls for indexes past the end of a short column). A schema column without
    a file fails the read, or is read as nulls with ``allow_missing_columns``.
    """
    if row_offset < 0 or row_count < 0 or row_offset + row_count > total_rows:
        raise ValueError(
            f"Invalid row range offset={row_offset} count={row_count} for a "
            f"{total_rows}-row partition."
        )
    partition_path = hdb_child_path(hdb_root_path, date_partition, kdb_table_name)
    entries = scan_partition_table(hdb_root_path, date_partition, kdb_table_name)
    if entries is None:
        raise RuntimeError(
            f"Table partition {partition_path} is missing; it was planned with {total_rows} rows."
        )

    column_names = [column["name"] for column in column_defs]
    schema_columns = [name for name in column_names if name != "date"]
    missing = [name for name in schema_columns if not _is_regular_file(entries, name)]
    if missing and not allow_missing_columns:
        raise RuntimeError(
            f"Table partition {partition_path} is missing column files {missing}. The "
            "partition is incomplete or its columns differ from the inferred schema."
        )
    physical_columns = [name for name in schema_columns if name not in missing]
    if missing:
        logger.warning(
            "Table partition %s has no files for columns %s; reading them as nulls.",
            partition_path,
            missing,
        )
    if row_count == 0 or not schema_columns:
        return
    if not physical_columns:
        raise RuntimeError(
            f"Table partition {partition_path} has no file for any schema column; it "
            f"was planned with {total_rows} rows."
        )

    kx = prepare_pykx(runtime_config)
    ensure_sym_domain(kx, hdb_root_path)
    # Map every column once; each chunk then indexes the mapped vectors instead
    # of opening the files again over FUSE.
    columns = kx.q(
        _MAP_COLUMNS_Q,
        [hdb_child_path(partition_path, column) for column in physical_columns],
    )
    try:
        counts = dict(zip(physical_columns, _int_list(kx.q(_MAPPED_COUNTS_Q, columns))))
        if len(counts) != len(physical_columns) or any(
            count != total_rows for count in counts.values()
        ):
            raise RuntimeError(
                f"Table partition {partition_path} has column lengths {counts} but was "
                f"planned with {total_rows} rows; it changed after the batch was planned."
            )
        _check_column_types(kx, partition_path, columns, physical_columns, column_defs)
        symbol_columns = [
            column["name"]
            for column in column_defs
            if column.get("q_type") == "s" and column["name"] in physical_columns
        ]
        _check_symbol_indexes(
            kx,
            partition_path,
            columns,
            [physical_columns.index(name) for name in symbol_columns],
            symbol_columns,
            row_offset,
            row_count,
        )

        nested = _typed_nested_columns(column_defs, physical_columns)
        for offset, size in _chunk_slices(row_count, _ROW_CHUNK_SIZE):
            _check_nested_rows(
                kx, partition_path, columns, physical_columns, nested, row_offset + offset, size
            )
            vectors = kx.q(_READ_ROWS_Q, columns, int(row_offset + offset), int(size))
            values_by_name = _column_values(
                physical_columns,
                vectors,
                expected_rows=size,
                row_vector_columns=_array_columns(column_defs, nested),
            )
            for column in symbol_columns:
                values_by_name[column] = TypedValues(
                    _symbol_text(value) for value in values_by_name[column]
                )
            yield from iter_records(
                values_by_name,
                row_count=size,
                date_partition=date_partition,
                column_names=column_names,
                column_defs=column_defs,
            )
    finally:
        # Unmaps the column files before the next task in this worker.
        del columns
        gc.collect()


def _check_column_types(
    kx, partition_path: str, columns, physical_columns: list[str], column_defs: List[dict]
) -> None:
    """Fail when a column's q type differs from the type in the inferred schema.

    The schema comes from one date; a later date that stores a column with
    another type would otherwise be coerced, and values could change or become
    nulls without an error.
    """
    expected = {column["name"]: str(column.get("q_type") or "") for column in column_defs}
    actual = _int_list(kx.q(_MAPPED_TYPES_Q, columns))
    for name, q_type in zip(physical_columns, actual):
        want = expected.get(name, "")
        if want and not _q_type_matches(want, q_type):
            raise RuntimeError(
                f"Table partition {partition_path} column {name!r} has q type "
                f"{_q_type_name(q_type)}, but the inferred schema has {want!r}. "
                f"{_TYPE_CHANGE_ADVICE}"
            )


def _q_type_matches(type_char: str, q_type: int) -> bool:
    if type_char == "s":
        return q_type == 11 or 20 <= q_type <= 76
    number = _Q_TYPE_NUMBERS.get(type_char)
    if number is not None:
        return q_type == number
    element = _Q_TYPE_NUMBERS.get(type_char.lower())
    if element is not None:
        # A mapped list of type-``element`` lists, or a general list whose rows
        # are checked one by one (``_check_nested_rows``).
        return q_type in (0, 77, 77 + element)
    # A blank meta character describes a mixed general list.
    return q_type == 0 or q_type >= 77


def _typed_nested_columns(column_defs: List[dict], physical_columns: list[str]) -> dict[str, str]:
    """Return ``{name: meta type}`` for read nested columns with one element type."""
    nested = {}
    for column in column_defs:
        type_char = str(column.get("q_type") or "")
        if (
            column["name"] in physical_columns
            and len(type_char) == 1
            and type_char.isupper()
            and type_char.lower() in _Q_TYPE_NUMBERS
        ):
            nested[column["name"]] = type_char
    return nested


def _array_columns(column_defs: List[dict], nested: dict[str, str]) -> set[str]:
    """Return the typed nested columns whose schema type is an array.

    The schema already decides which nested columns are arrays (a ``C`` column
    holds one q string per row and stays text), so this reads that decision.
    """
    return {
        column["name"]
        for column in column_defs
        if column["name"] in nested and array_element_type(column.get("spark_type", ""))
    }


def _check_nested_rows(
    kx,
    partition_path: str,
    columns,
    physical_columns: list[str],
    nested: dict[str, str],
    row_offset: int,
    row_count: int,
) -> None:
    """Fail when a row of a typed nested column holds another q type.

    The column-level type of a nested column does not show its element type,
    so a ``J`` column whose rows became floats would otherwise be coerced.
    """
    for name, type_char in nested.items():
        column = columns[physical_columns.index(name)]
        found = set(
            _int_list(kx.q(_NESTED_ROW_TYPES_Q, column, int(row_offset), int(row_count)))
        )
        want = _Q_TYPE_NUMBERS[type_char.lower()]
        other = sorted(found - {want})
        if other:
            raise RuntimeError(
                f"Table partition {partition_path} column {name!r} has rows of q type "
                f"{', '.join(_q_type_name(t) for t in other)}, but the inferred schema "
                f"has {type_char!r} (lists of {_q_type_name(want)}). {_TYPE_CHANGE_ADVICE}"
            )


def _q_type_name(q_type: int) -> str:
    if 20 <= q_type <= 76:
        return "'s' (enumerated)"
    if q_type == 0 or q_type >= 77:
        return f"{q_type}h (nested list)"
    names = {number: char for char, number in _Q_TYPE_NUMBERS.items()}
    return f"{names[q_type]!r}" if q_type in names else f"{q_type}h"


def _check_symbol_indexes(
    kx,
    partition_path: str,
    columns,
    positions: list[int],
    names: list[str],
    row_offset: int,
    row_count: int,
) -> None:
    """Fail when an enumerated column points past the end of the loaded ``sym``.

    q decodes such an index as a null symbol, which would be committed as an
    empty string. The range is checked in the same chunks as the read, before
    any row is yielded, so q never holds more than one chunk of indexes.
    """
    if not positions:
        return
    highest = [-1] * len(positions)
    sym_count = 0
    for offset, size in _chunk_slices(row_count, _ROW_CHUNK_SIZE):
        count, chunk_highest = to_python(
            kx.q(_SYMBOL_INDEX_RANGE_Q, columns, positions, int(row_offset + offset), int(size))
        )
        sym_count = int(to_python(count))
        highest = [max(a, b) for a, b in zip(highest, _int_list(chunk_highest))]
    for name, index in zip(names, highest):
        if index >= sym_count:
            raise RuntimeError(
                f"Table partition {partition_path} column {name!r} has symbol index "
                f"{index}, but the HDB sym file has {sym_count} symbols, so these rows "
                "have no symbol to read. If sym is still being copied, the batch "
                "succeeds once it is complete. Otherwise repair the root sym file "
                "(for example, copy it again from the source HDB), or set start_date "
                "after this date to skip it."
            )


def _column_values(
    columns: list[str],
    vectors,
    expected_rows: int | None = None,
    row_vector_columns: set[str] | frozenset[str] = frozenset(),
) -> dict[str, list]:
    """Return one list of plain Python values per column, in ``columns`` order.

    Columns in ``row_vector_columns`` are typed nested columns: each row is a
    q vector and converts like a simple column, to a list.
    """
    if vectors is None:
        items = []
    else:
        # Iterate the q list itself so each column vector keeps its q type for
        # raw integer conversion; converting the whole list first loses it.
        try:
            items = list(vectors)
        except TypeError:
            raw_vectors = to_python(vectors)
            try:
                items = list(raw_vectors)
            except TypeError:
                items = [raw_vectors]

    if len(items) != len(columns):
        raise RuntimeError(
            f"KDB returned {len(items)} column vectors for {len(columns)} requested columns."
        )
    values_by_name = {
        column_name: (
            _row_vector_values(vector)
            if column_name in row_vector_columns
            else _vector_to_values(vector)
        )
        for column_name, vector in zip(columns, items)
    }
    lengths = {name: len(values) for name, values in values_by_name.items()}
    expected = {expected_rows} if expected_rows is not None else set()
    if len(set(lengths.values()) | expected) > 1:
        range_text = f"a {expected_rows}-row range" if expected_rows is not None else "one read"
        raise RuntimeError(f"KDB returned column lengths {lengths} for {range_text}.")
    return values_by_name


_Q_INTEGER_NULLS = {5: -(2**15), 6: -(2**31), 7: -(2**63)}
# q temporal values count from 2000.01.01 and carry no time zone; they are read as UTC.
_Q_EPOCH = datetime(2000, 1, 1, tzinfo=timezone.utc)


def _raw_integer_values(vector):
    """Return q byte/short/int/long values as Python ints with q nulls as None.

    Raw conversion keeps q infinities (0W) as their integer values instead of
    floats and avoids pandas NA handling.
    """
    q_type = getattr(vector, "t", None)
    if q_type not in (4, 5, 6, 7):
        return None
    values = to_python(vector, raw=True)
    if values is vector:
        return None
    if isinstance(values, (bytes, bytearray)):
        return TypedValues(values)
    null = _Q_INTEGER_NULLS.get(q_type)
    return TypedValues(None if value == null else int(value) for value in values)


def _raw_temporal_values(vector):
    """Return q timestamp (p) and datetime (z) values as datetimes, q nulls as None.

    PyKX converts these through nanoseconds since 1970, which wraps values
    after 2262, including the 0Wp infinities. The raw offsets from 2000.01.01
    convert exactly over q's whole range; a z infinity has no datetime and
    becomes None.
    """
    q_type = getattr(vector, "t", None)
    if q_type not in (12, 15):
        return None
    values = to_python(vector, raw=True)
    if values is vector:
        return None
    if q_type == 12:
        null = _Q_INTEGER_NULLS[7]
        return TypedValues(
            None if value == null else _Q_EPOCH + timedelta(microseconds=int(value) // 1000)
            for value in values
        )
    return TypedValues(
        _Q_EPOCH + timedelta(days=float(value)) if math.isfinite(value) else None
        for value in values
    )


def _vector_to_values(vector):
    """Convert one q column vector to a list of plain Python values, once per column."""
    raw_integers = _raw_integer_values(vector)
    if raw_integers is not None:
        return raw_integers
    raw_temporals = _raw_temporal_values(vector)
    if raw_temporals is not None:
        return raw_temporals
    q_type = getattr(vector, "t", None)
    values = to_python(vector)
    if isinstance(values, (bytes, bytearray)):
        # A q char vector (type c) converts to one bytes object; each byte is a row.
        return list(bytes(values).decode("latin-1"))
    if isinstance(values, str):
        return [values]
    convert = _simple_column_converter(q_type)
    if convert is not None and isinstance(values, list):
        return convert(values)
    # General lists (nested values or q-formatted strings) need each element.
    try:
        return [_plain_python_value(value) for value in list(values)]
    except TypeError:
        return [_plain_python_value(values)]


def _row_vector_values(vector) -> list:
    """Convert a nested column one row vector at a time; each row becomes a list."""
    try:
        rows = list(vector)
    except TypeError:
        rows = list(to_python(vector))
    result = []
    for row in rows:
        values = _vector_to_values(row)
        # An empty or single-element row can come back as an atom.
        result.append(values if isinstance(values, list) else [values])
    return result


def _simple_column_converter(q_type):
    """Return the list conversion for a q vector type whose ``.py()`` is already plain."""
    if q_type in (1, 8, 9, 11) or (q_type is not None and 20 <= q_type <= 76):
        # Booleans, reals, floats, symbols and enumerated symbols.
        return list
    if q_type == 2:
        return _guid_texts
    return None


def _guid_texts(values: list) -> list:
    return TypedValues(None if value is None else str(value) for value in values)


def _plain_python_value(value):
    value = to_python(value)
    if isinstance(value, list):
        return [_plain_python_value(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_plain_python_value(item) for item in value)
    if value is None or is_pandas_null(value):
        return None
    if isinstance(value, (bytes, bytearray)):
        # q strings (nested char columns) arrive as bytes; the schema maps them to strings.
        return bytes(value).decode("utf-8", "replace")
    if isinstance(value, (str, bool, int, float, Decimal, date, datetime, time_of_day)):
        return value
    if (type(value).__module__ or "").startswith("pykx"):
        raise TypeError(
            f"KDB column data contains an unconverted PyKX {type(value).__name__} value."
        )
    # Other wrapper objects become text so every record stays parseable.
    return str(value)
