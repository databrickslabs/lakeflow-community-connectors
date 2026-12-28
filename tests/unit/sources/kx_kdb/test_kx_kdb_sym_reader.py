"""Tests for KDB partition-shape checks and row-range reads."""

from __future__ import annotations

import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pytest

from databricks.labs.community_connector.sources.kx_kdb import sym_reader
from databricks.labs.community_connector.sources.kx_kdb.conversion import column_coercer, iter_records
from databricks.labs.community_connector.sources.kx_kdb.runtime import PyKxRuntimeConfig
from databricks.labs.community_connector.sources.kx_kdb.sym_reader import (
    probe_partition_shape,
    read_kdb_row_range,
    read_partition_shape,
)

_CONFIG = PyKxRuntimeConfig(license_directory="/tmp/lic")

# Files written by KDB-X 5.0 (2026.01.22) through PyKX 4.0.0b5: ``hdb`` by
# ``.Q.dpft`` (sym parted), ``vectors`` by ``set`` (``zipped`` gzip-compressed).
_Q_FILES = Path(__file__).parent / "q_files"


@pytest.fixture(autouse=True)
def _reset_sym_domain():
    sym_reader._LOADED_SYM_DOMAIN.clear()
    yield
    sym_reader._LOADED_SYM_DOMAIN.clear()


# q type of each fake column file: an enumerated sym, a time and a float.
_COLUMN_TYPES = {"sym": 20, "time": 19, "price": 9}


class _FakeKx:
    """Fake q session over in-memory columns of one partition.

    ``sym_indexes`` holds the per-row enumeration index of symbol columns, so
    each symbol-index query returns the maximum of its own chunk.
    """

    def __init__(
        self,
        columns: dict[str, list],
        dot_d=None,
        fail_on=(),
        sym_count=100,
        sym_indexes=None,
        types=None,
        nested_row_types=None,
    ):
        self.columns = columns
        self.dot_d = list(columns) if dot_d is None else dot_d
        self.fail_on = set(fail_on)
        self.sym_count = sym_count
        self.sym_indexes = sym_indexes or {}
        self.types = {**_COLUMN_TYPES, **(types or {})}
        self.nested_row_types = nested_row_types or {}
        self.mapped_names: list[str] = []
        self.calls: list[tuple[str, tuple]] = []

    def q(self, query, *args):
        self.calls.append((query, args))
        if query in self.fail_on:
            raise RuntimeError("q error")
        if query == sym_reader._LOAD_SYM_DOMAIN_Q:
            return None
        if query == sym_reader._READ_DOT_D_Q:
            assert args[0].endswith("/.d")
            return self.dot_d
        if query == sym_reader._COLUMN_COUNTS_Q:
            return [len(self.columns[path.rsplit("/", 1)[-1]]) for path in args[0]]
        if query == sym_reader._MAP_COLUMNS_Q:
            self.mapped_names = [path.rsplit("/", 1)[-1] for path in args[0]]
            return [self.columns[name] for name in self.mapped_names]
        if query == sym_reader._SYMBOL_INDEX_RANGE_Q:
            _mapped, pick, offset, size = args
            highest = []
            for position in pick:
                indexes = self.sym_indexes.get(self.mapped_names[position], [0] * 1000)
                highest.append(max(indexes[offset : offset + size], default=-1))
            return [self.sym_count, highest]
        if query == sym_reader._MAPPED_TYPES_Q:
            return [self.types[name] for name in self.mapped_names]
        if query == sym_reader._MAPPED_COUNTS_Q:
            return [len(column) for column in args[0]]
        if query == sym_reader._NESTED_ROW_TYPES_Q:
            name = next(n for n, column in self.columns.items() if column is args[0])
            answer = self.nested_row_types.get(name, [])
            # A dict answers per ``(row_offset, row_count)`` chunk, so a wrong offset shows.
            return answer[(args[1], args[2])] if isinstance(answer, dict) else answer
        if query == sym_reader._READ_ROWS_Q:
            mapped, offset, size = args
            return [column[offset : offset + size] for column in mapped]
        raise AssertionError(f"unexpected q query: {query!r}")


def _partition(tmp_path, files=("sym", "time", "price"), dot_d=True):
    (tmp_path / "sym").write_bytes(b"stub")
    partition = tmp_path / "2024.01.01" / "TRADES"
    partition.mkdir(parents=True)
    for name in files:
        (partition / name).write_bytes(b"stub")
    if dot_d:
        (partition / ".d").write_bytes(b"stub")
    return partition


def _use(monkeypatch, fake_kx):
    monkeypatch.setattr(sym_reader, "prepare_pykx", lambda _: fake_kx)
    return fake_kx


def _shape(tmp_path, **overrides):
    kwargs = {
        "hdb_root_path": str(tmp_path),
        "kdb_table_name": "TRADES",
        "date_partition": "2024.01.01",
        "runtime_config": _CONFIG,
        "check_all_columns": True,
    }
    kwargs.update(overrides)
    return read_partition_shape(**kwargs)


_COLUMN_DEFS = [
    {"name": "date", "spark_type": "StringType"},
    {"name": "sym", "spark_type": "StringType", "q_type": "s"},
    {"name": "time", "spark_type": "StringType", "q_type": "t"},
    {"name": "price", "spark_type": "DoubleType", "q_type": "f"},
]


def _rows(tmp_path, **overrides):
    kwargs = {
        "hdb_root_path": str(tmp_path),
        "kdb_table_name": "TRADES",
        "date_partition": "2024.01.01",
        "row_offset": 0,
        "row_count": 3,
        "total_rows": 3,
        "runtime_config": _CONFIG,
        "column_defs": _COLUMN_DEFS,
    }
    kwargs.update(overrides)
    return list(read_kdb_row_range(**kwargs))


def _three_rows():
    return {
        "sym": ["AAPL", "AAPL", "MSFT"],
        "time": ["09:30:00.000", "09:30:01.000", "09:30:02.000"],
        "price": [1.0, 2.0, 3.0],
    }


# ---------------------------------------------------------------------------
# read_partition_shape
# ---------------------------------------------------------------------------


def test_complete_partition_reports_its_row_count(monkeypatch, tmp_path):
    _partition(tmp_path)
    _use(monkeypatch, _FakeKx(_three_rows()))

    shape = _shape(tmp_path)

    assert (shape.present, shape.complete, shape.row_count) == (True, True, 3)


def test_absent_table_directory_is_an_empty_sparse_date(monkeypatch, tmp_path):
    (tmp_path / "sym").write_bytes(b"stub")
    (tmp_path / "2024.01.01").mkdir()
    monkeypatch.setattr(sym_reader, "prepare_pykx", lambda _: pytest.fail("no q for absent table"))

    shape = _shape(tmp_path)

    assert (shape.present, shape.complete, shape.row_count) == (False, True, 0)


def test_partition_without_dot_d_is_incomplete(monkeypatch, tmp_path):
    _partition(tmp_path, dot_d=False)
    monkeypatch.setattr(sym_reader, "prepare_pykx", lambda _: pytest.fail("no q without .d"))

    shape = _shape(tmp_path)

    assert not shape.complete
    assert "no .d file" in shape.reason


def test_partition_missing_a_dot_d_column_file_is_incomplete(monkeypatch, tmp_path):
    _partition(tmp_path, files=("sym", "time"))
    _use(monkeypatch, _FakeKx(_three_rows()))

    shape = _shape(tmp_path)

    assert not shape.complete
    assert "['price']" in shape.reason


def test_missing_column_file_can_be_allowed_for_older_dates(monkeypatch, tmp_path):
    _partition(tmp_path, files=("sym", "time"))
    fake_kx = _use(monkeypatch, _FakeKx(_three_rows()))

    shape = _shape(tmp_path, check_all_columns=False, allow_missing_columns=True)

    assert (shape.complete, shape.row_count, shape.missing_columns) == (True, 3, ("price",))
    counted = [args[0] for query, args in fake_kx.calls if query == sym_reader._COLUMN_COUNTS_Q]
    assert counted == [[f"{tmp_path}/2024.01.01/TRADES/sym"]]


def test_partition_without_any_column_file_stays_incomplete(monkeypatch, tmp_path):
    _partition(tmp_path, files=())
    _use(monkeypatch, _FakeKx(_three_rows()))

    shape = _shape(tmp_path, allow_missing_columns=True)

    assert not shape.complete
    assert "no file for any column" in shape.reason


def test_unequal_column_lengths_make_the_newest_date_incomplete(monkeypatch, tmp_path):
    _partition(tmp_path)
    columns = _three_rows()
    columns["price"] = [1.0]
    _use(monkeypatch, _FakeKx(columns))

    shape = _shape(tmp_path)

    assert not shape.complete
    assert "different lengths" in shape.reason


def test_older_dates_count_only_the_first_column(monkeypatch, tmp_path):
    _partition(tmp_path)
    columns = _three_rows()
    columns["price"] = [1.0]
    fake_kx = _use(monkeypatch, _FakeKx(columns))

    shape = _shape(tmp_path, check_all_columns=False)

    assert (shape.complete, shape.row_count) == (True, 3)
    counted = [args[0] for query, args in fake_kx.calls if query == sym_reader._COLUMN_COUNTS_Q]
    assert counted == [[f"{tmp_path}/2024.01.01/TRADES/sym"]]


def test_unreadable_dot_d_is_incomplete(monkeypatch, tmp_path):
    _partition(tmp_path)
    _use(monkeypatch, _FakeKx(_three_rows(), fail_on={sym_reader._READ_DOT_D_Q}))

    shape = _shape(tmp_path)

    assert not shape.complete
    assert "cannot read" in shape.reason


def test_partially_written_column_is_incomplete(monkeypatch, tmp_path):
    _partition(tmp_path)
    _use(monkeypatch, _FakeKx(_three_rows(), fail_on={sym_reader._COLUMN_COUNTS_Q}))

    assert not _shape(tmp_path).complete


def test_recently_modified_partition_is_incomplete_under_min_age(monkeypatch, tmp_path):
    partition = _partition(tmp_path)
    _use(monkeypatch, _FakeKx(_three_rows()))

    assert not _shape(tmp_path, min_age_seconds=600).complete

    old = time.time() - 3600
    for path in partition.iterdir():
        os.utime(path, (old, old))
    assert _shape(tmp_path, min_age_seconds=600).complete


def test_newest_date_is_recent_when_any_counted_column_is_fresh(monkeypatch, tmp_path):
    partition = _partition(tmp_path)
    _use(monkeypatch, _FakeKx(_three_rows()))
    old = time.time() - 3600
    for name in (".d", "sym", "time"):
        os.utime(partition / name, (old, old))

    # Only price is fresh, so the .d check alone would call the date complete.
    shape = _shape(tmp_path, min_age_seconds=600)

    assert (shape.complete, shape.recent) == (False, True)


def test_newest_date_is_recent_when_a_nested_companion_file_is_fresh(monkeypatch, tmp_path):
    partition = _partition(tmp_path, files=("sym", "time", "price", "price#", "price##"))
    _use(monkeypatch, _FakeKx(_three_rows()))
    old = time.time() - 3600
    for path in partition.iterdir():
        if path.name != "price##":
            os.utime(path, (old, old))

    shape = _shape(tmp_path, min_age_seconds=600)

    assert (shape.complete, shape.recent) == (False, True)


def test_unsafe_column_name_in_dot_d_is_rejected(monkeypatch, tmp_path):
    _partition(tmp_path)
    _use(monkeypatch, _FakeKx(_three_rows(), dot_d=["sym", "../escape"]))

    with pytest.raises(ValueError, match="column name"):
        _shape(tmp_path)


# ---------------------------------------------------------------------------
# probe_partition_shape (file headers, no q)
# ---------------------------------------------------------------------------


def _q_symbol_list(names):
    """Bytes q writes for a symbol list such as .d."""
    return b"\xff\x01\x0b\x00\x00\x00\x00\x00" + b"".join(n.encode() + b"\0" for n in names)


def _q_vector(type_code, width, rows, attr=0, stored=0):
    """Bytes of an uncompressed fixed-width vector of ``rows`` elements.

    ``stored`` is the element count written in header bytes 8-15.
    """
    header = b"\xfe\x20" + bytes([type_code, attr]) + bytes(4) + stored.to_bytes(8, "little")
    return header + bytes(width * rows)


def _q_enum(rows):
    """Bytes of an enumerated, parted sym column: not readable by length."""
    return b"\xfd\x20" + bytes(14) + b"sym\0" + bytes(12) + bytes(8 * rows + 40)


def _q_partition(tmp_path, columns, dot_d=None):
    (tmp_path / "sym").write_bytes(b"stub")
    partition = tmp_path / "2024.01.01" / "TRADES"
    partition.mkdir(parents=True)
    for name, payload in columns.items():
        (partition / name).write_bytes(payload)
    names = list(columns) if dot_d is None else dot_d
    (partition / ".d").write_bytes(_q_symbol_list(names))
    return partition


def _probe(tmp_path, **overrides):
    kwargs = {
        "hdb_root_path": str(tmp_path),
        "kdb_table_name": "TRADES",
        "date_partition": "2024.01.01",
    }
    kwargs.update(overrides)
    return probe_partition_shape(**kwargs)


def test_probe_counts_rows_from_the_first_fixed_width_column(tmp_path):
    _q_partition(
        tmp_path,
        {"sym": _q_enum(3495), "time": _q_vector(12, 8, 3495), "price": _q_vector(9, 8, 3495)},
    )

    shape = _probe(tmp_path)

    assert (shape.present, shape.complete, shape.row_count) == (True, True, 3495)


@pytest.mark.parametrize(
    ("type_code", "width"), [(1, 1), (2, 16), (5, 2), (6, 4), (8, 4), (10, 1), (14, 4), (16, 8)]
)
def test_probe_knows_the_width_of_each_fixed_width_type(tmp_path, type_code, width):
    _q_partition(tmp_path, {"c": _q_vector(type_code, width, 7)})

    assert _probe(tmp_path).row_count == 7


def test_probe_skips_attributed_and_truncated_columns(tmp_path):
    _q_partition(
        tmp_path,
        {
            "a": _q_vector(7, 8, 5, attr=1),
            "b": _q_vector(7, 8, 5)[:-3],
            "c": _q_vector(9, 8, 5),
        },
    )

    assert _probe(tmp_path).row_count == 5


def test_probe_accepts_a_count_stored_in_the_header(tmp_path):
    _q_partition(tmp_path, {"time": _q_vector(12, 8, 5, stored=5)})

    assert _probe(tmp_path).row_count == 5


def test_probe_skips_a_stored_count_that_disagrees_with_the_file_size(tmp_path):
    alone, mixed = tmp_path / "alone", tmp_path / "mixed"
    alone.mkdir()
    mixed.mkdir()
    _q_partition(alone, {"time": _q_vector(12, 8, 5, stored=4)})
    _q_partition(mixed, {"a": _q_vector(7, 8, 5, stored=6), "b": _q_vector(9, 8, 5)})

    assert _probe(alone) is None
    assert _probe(mixed).row_count == 5


def test_probe_reads_a_partition_written_by_q():
    shape = probe_partition_shape(
        hdb_root_path=str(_Q_FILES / "hdb"), kdb_table_name="fxt", date_partition="2024.01.01"
    )

    assert (shape.present, shape.complete, shape.row_count, shape.missing_columns) == (
        True,
        True,
        5,
        (),
    )


@pytest.mark.parametrize(
    ("name", "rows"), [("plain_long", 5), ("plain_empty", 0), ("zipped", None)]
)
def test_probe_reads_vectors_written_by_q(tmp_path, name, rows):
    _q_partition(tmp_path, {"c": (_Q_FILES / "vectors" / name).read_bytes()})

    shape = _probe(tmp_path)

    assert (shape.row_count if shape else None) == rows


def test_probe_defers_to_q_when_no_column_is_fixed_width(tmp_path):
    _q_partition(tmp_path, {"sym": _q_enum(5), "z": b"kxzipped" + bytes(64)})

    assert _probe(tmp_path) is None


def test_probe_defers_to_q_when_dot_d_is_not_a_plain_symbol_list(tmp_path):
    partition = _q_partition(tmp_path, {"time": _q_vector(12, 8, 5)})
    (partition / ".d").write_bytes(b"kxzipped" + bytes(32))

    assert _probe(tmp_path) is None


def test_probe_applies_the_same_completeness_rules_as_q(tmp_path):
    _q_partition(
        tmp_path, {"sym": _q_enum(5), "time": _q_vector(12, 8, 5)}, dot_d=["sym", "time", "size"]
    )

    missing = _probe(tmp_path)
    assert not missing.complete and "['size']" in missing.reason

    allowed = _probe(tmp_path, allow_missing_columns=True)
    assert (allowed.complete, allowed.row_count, allowed.missing_columns) == (True, 5, ("size",))


def test_probe_reports_absent_partitions_missing_dot_d_and_recent_files(tmp_path):
    (tmp_path / "sym").write_bytes(b"stub")
    (tmp_path / "2024.01.01").mkdir()
    assert not _probe(tmp_path).present

    partition = tmp_path / "2024.01.01" / "TRADES"
    partition.mkdir()
    (partition / "time").write_bytes(_q_vector(12, 8, 5))
    assert "no .d file" in _probe(tmp_path).reason

    (partition / ".d").write_bytes(_q_symbol_list(["time"]))
    assert _probe(tmp_path, min_age_seconds=600).recent


def test_probe_treats_a_dot_d_without_names_as_incomplete(tmp_path):
    _q_partition(tmp_path, {}, dot_d=[])

    shape = _probe(tmp_path)

    assert (shape.present, shape.complete) == (True, False)
    assert "lists no columns" in shape.reason


@pytest.mark.parametrize(
    "dot_d",
    [
        b"\xff\x01\x0b\x00\x02\x00\x00\x00",  # header only, declares 2 names
        b"\xff\x01\x0b\x00\x00\x00",  # cut inside the header
    ],
)
def test_probe_treats_a_dot_d_cut_at_or_inside_its_header_as_incomplete(tmp_path, dot_d):
    partition = _q_partition(tmp_path, {"time": _q_vector(12, 8, 5)})
    (partition / ".d").write_bytes(dot_d)

    shape = _probe(tmp_path)

    assert (shape.present, shape.complete) == (True, False)


def test_probe_defers_to_q_when_a_stored_name_count_disagrees(tmp_path):
    partition = _q_partition(tmp_path, {"time": _q_vector(12, 8, 5)})
    (partition / ".d").write_bytes(b"\xff\x01\x0b\x00\x02\x00\x00\x00time\0")

    assert _probe(tmp_path) is None


def test_q_path_treats_a_dot_d_without_names_as_incomplete(monkeypatch, tmp_path):
    _q_partition(tmp_path, {"time": _q_vector(12, 8, 5)}, dot_d=[])
    _use(monkeypatch, _FakeKx({"time": [1, 2, 3, 4, 5]}, dot_d=[]))

    shape = _shape(tmp_path)

    assert (shape.present, shape.complete, shape.row_count) == (True, False, 0)


def test_probe_rejects_unsafe_column_names(tmp_path):
    _q_partition(tmp_path, {"time": _q_vector(12, 8, 5)}, dot_d=["time", "../escape"])

    with pytest.raises(ValueError, match="column name"):
        _probe(tmp_path)


# ---------------------------------------------------------------------------
# read_kdb_row_range
# ---------------------------------------------------------------------------


def test_row_range_maps_each_column_once_per_task(monkeypatch, tmp_path):
    _partition(tmp_path)
    monkeypatch.setattr(sym_reader, "_ROW_CHUNK_SIZE", 1)
    fake_kx = _use(monkeypatch, _FakeKx(_three_rows()))

    assert len(_rows(tmp_path)) == 3

    queries = [query for query, _ in fake_kx.calls]
    assert queries.count(sym_reader._MAP_COLUMNS_Q) == 1
    assert queries.count(sym_reader._READ_ROWS_Q) == 3
    assert sym_reader._COLUMN_COUNTS_Q not in queries


def test_row_range_reads_only_its_rows_in_chunks(monkeypatch, tmp_path):
    _partition(tmp_path)
    monkeypatch.setattr(sym_reader, "_ROW_CHUNK_SIZE", 2)
    columns = {
        "sym": ["A", "B", "C", "D", "E", "F"],
        "time": ["t0", "t1", "t2", "t3", "t4", "t5"],
        "price": [0.0, 1.0, 2.0, 3.0, 4.0, 5.0],
    }
    fake_kx = _use(monkeypatch, _FakeKx(columns))

    records = _rows(tmp_path, row_offset=1, row_count=3, total_rows=6)

    reads = [args[1:] for query, args in fake_kx.calls if query == sym_reader._READ_ROWS_Q]
    assert reads == [(1, 2), (3, 1)]
    assert records == [
        {"date": "2024.01.01", "sym": "B", "time": "t1", "price": 1.0},
        {"date": "2024.01.01", "sym": "C", "time": "t2", "price": 2.0},
        {"date": "2024.01.01", "sym": "D", "time": "t3", "price": 3.0},
    ]


def test_row_range_loads_the_sym_domain_before_reading(monkeypatch, tmp_path):
    _partition(tmp_path)
    fake_kx = _use(monkeypatch, _FakeKx(_three_rows()))

    _rows(tmp_path)

    assert fake_kx.calls[0] == (sym_reader._LOAD_SYM_DOMAIN_Q, (f"{tmp_path}/sym",))


def test_row_range_fails_when_the_partition_changed_after_planning(monkeypatch, tmp_path):
    _partition(tmp_path)
    _use(monkeypatch, _FakeKx(_three_rows()))

    with pytest.raises(RuntimeError, match="changed after the batch was planned"):
        _rows(tmp_path, row_count=2, total_rows=2)


def test_row_range_fails_when_any_column_is_shorter_than_planned(monkeypatch, tmp_path):
    # q returns nulls for indexes past the end of a short column, so every
    # column must be counted before reading.
    _partition(tmp_path)
    columns = _three_rows()
    columns["price"] = [1.0, 2.0]
    fake_kx = _use(monkeypatch, _FakeKx(columns))

    with pytest.raises(RuntimeError, match=r"'price': 2"):
        _rows(tmp_path)
    assert not any(query == sym_reader._READ_ROWS_Q for query, _ in fake_kx.calls)


def test_row_range_fails_on_a_missing_schema_column(monkeypatch, tmp_path):
    _partition(tmp_path, files=("sym", "time"))
    monkeypatch.setattr(sym_reader, "prepare_pykx", lambda _: pytest.fail("no q without columns"))

    with pytest.raises(RuntimeError, match=r"missing column files \['price'\]"):
        _rows(tmp_path)


def test_row_range_reads_an_allowed_missing_column_as_nulls(monkeypatch, tmp_path, caplog):
    _partition(tmp_path, files=("sym", "time"))
    fake_kx = _use(monkeypatch, _FakeKx(_three_rows()))

    with caplog.at_level("WARNING"):
        records = _rows(tmp_path, allow_missing_columns=True)

    assert [record["price"] for record in records] == [None, None, None]
    assert [record["sym"] for record in records] == ["AAPL", "AAPL", "MSFT"]
    mapped = [args[0] for query, args in fake_kx.calls if query == sym_reader._MAP_COLUMNS_Q]
    assert [[path.rsplit("/", 1)[-1] for path in paths] for paths in mapped] == [["sym", "time"]]
    assert "reading them as nulls" in caplog.text


def test_row_range_fails_when_the_partition_disappeared(tmp_path):
    (tmp_path / "sym").write_bytes(b"stub")
    (tmp_path / "2024.01.01").mkdir()

    with pytest.raises(RuntimeError, match="planned with 3 rows"):
        _rows(tmp_path)


@pytest.mark.parametrize(("offset", "count", "total"), [(-1, 1, 3), (0, -1, 3), (2, 2, 3)])
def test_invalid_row_ranges_are_rejected(tmp_path, offset, count, total):
    with pytest.raises(ValueError, match="Invalid row range"):
        _rows(tmp_path, row_offset=offset, row_count=count, total_rows=total)


def test_row_range_fails_when_a_symbol_index_is_past_the_loaded_sym(monkeypatch, tmp_path):
    _partition(tmp_path)
    fake_kx = _use(monkeypatch, _FakeKx(_three_rows(), sym_count=2, sym_indexes={"sym": [0, 2, 1]}))

    with pytest.raises(RuntimeError, match=r"'sym' has symbol index 2, but the HDB sym file has 2"):
        _rows(tmp_path)
    assert not any(query == sym_reader._READ_ROWS_Q for query, _ in fake_kx.calls)


def test_an_out_of_range_index_in_the_first_chunk_is_not_lost(monkeypatch, tmp_path):
    # Only the first one-row chunk is out of range: keeping just the last chunk's
    # maximum, or no maximum at all, would let these rows through.
    _partition(tmp_path)
    monkeypatch.setattr(sym_reader, "_ROW_CHUNK_SIZE", 1)
    _use(monkeypatch, _FakeKx(_three_rows(), sym_count=2, sym_indexes={"sym": [5, 0, 1]}))

    with pytest.raises(RuntimeError, match=r"'sym' has symbol index 5"):
        _rows(tmp_path)


def test_symbol_indexes_are_checked_in_read_chunks_before_any_row(monkeypatch, tmp_path):
    _partition(tmp_path)
    monkeypatch.setattr(sym_reader, "_ROW_CHUNK_SIZE", 1)
    fake_kx = _use(monkeypatch, _FakeKx(_three_rows(), sym_count=2, sym_indexes={"sym": [0, 1, 1]}))

    assert len(_rows(tmp_path, row_offset=1, row_count=2)) == 2

    queries = [(query, args[1:]) for query, args in fake_kx.calls]
    checks = [args for query, args in queries if query == sym_reader._SYMBOL_INDEX_RANGE_Q]
    assert checks == [([0], 1, 1), ([0], 2, 1)]
    first_read = next(i for i, (query, _) in enumerate(queries) if query == sym_reader._READ_ROWS_Q)
    last_check = max(i for i, (q, _) in enumerate(queries) if q == sym_reader._SYMBOL_INDEX_RANGE_Q)
    assert last_check < first_read


def test_a_column_whose_q_type_differs_from_the_schema_fails_the_task(monkeypatch, tmp_path):
    _partition(tmp_path)
    fake_kx = _use(monkeypatch, _FakeKx(_three_rows(), types={"price": 7}))

    with pytest.raises(
        RuntimeError, match=r"'price' has q type 'j', but the inferred schema has 'f'"
    ):
        _rows(tmp_path)
    assert not any(query == sym_reader._READ_ROWS_Q for query, _ in fake_kx.calls)


@pytest.mark.parametrize(
    ("type_char", "q_type", "matches"),
    [
        ("s", 20, True),
        ("s", 11, True),
        ("s", 10, False),
        ("j", 7, True),
        ("j", 9, False),
        ("C", 0, True),
        ("C", 87, True),
        ("C", 10, False),
        (" ", 0, True),
    ],
)
def test_q_types_match_their_meta_characters(type_char, q_type, matches):
    assert sym_reader._q_type_matches(type_char, q_type) is matches


def test_null_symbols_become_empty_strings(monkeypatch, tmp_path):
    _partition(tmp_path)
    columns = _three_rows()
    columns["sym"] = [None, b"BRK/B", "AAPL"]
    _use(monkeypatch, _FakeKx(columns))

    assert [record["sym"] for record in _rows(tmp_path)] == ["", "BRK/B", "AAPL"]


def test_only_the_minimum_age_check_reports_a_recent_partition(monkeypatch, tmp_path):
    partition = _partition(tmp_path)
    _use(monkeypatch, _FakeKx(_three_rows()))

    recent = _shape(tmp_path, min_age_seconds=600)
    assert (recent.complete, recent.recent) == (False, True)

    (partition / ".d").unlink()
    missing = _shape(tmp_path, min_age_seconds=600)
    assert (missing.complete, missing.recent) == (False, False)


# ---------------------------------------------------------------------------
# Column vector conversion
# ---------------------------------------------------------------------------


def test_column_values_wrap_single_row_scalars():
    values = sym_reader._column_values(
        ["sym", "time", "type", "price"],
        ["AAPL", "09:30:00.000", "T", 1.23],
    )

    assert values == {
        "sym": ["AAPL"],
        "time": ["09:30:00.000"],
        "type": ["T"],
        "price": [1.23],
    }


def test_column_values_unwrap_pykx_atom_wrappers():
    class _PyKxAtom:
        def __init__(self, value):
            self._value = value

        def py(self):
            return self._value

    values = sym_reader._column_values(
        ["sym", "type"],
        [[_PyKxAtom("AAPL")], [_PyKxAtom("T")]],
    )

    assert values == {"sym": ["AAPL"], "type": ["T"]}


class _TypedQVector:
    def __init__(self, q_type, values):
        self.t = q_type
        self._values = values

    def py(self, raw=False):
        return self._values


@pytest.mark.parametrize(
    ("q_type", "values", "expected"),
    [
        (1, [True, False], [True, False]),
        (9, [1.5, float("inf")], [1.5, float("inf")]),
        (11, ["AAPL", ""], ["AAPL", ""]),
        (20, ["AAPL", "MSFT"], ["AAPL", "MSFT"]),
        (
            2,
            [uuid.UUID(int=1), uuid.UUID(int=0)],
            ["00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000000"],
        ),
    ],
)
def test_simple_columns_convert_once_per_column(monkeypatch, q_type, values, expected):
    monkeypatch.setattr(
        sym_reader, "_plain_python_value", lambda _: pytest.fail("converted value by value")
    )

    assert sym_reader._vector_to_values(_TypedQVector(q_type, values)) == expected


def test_column_values_stringify_unconverted_foreign_wrappers():
    class _ForeignWrapper:
        def py(self):
            return self

        def __str__(self):
            return "wrapped"

    values = sym_reader._column_values(["type"], [[_ForeignWrapper()]])

    assert values == {"type": ["wrapped"]}


def test_column_values_reject_a_column_count_mismatch():
    with pytest.raises(RuntimeError, match="1 column vectors for 2 requested columns"):
        sym_reader._column_values(["sym", "price"], [["AAPL"]])


def test_column_values_reject_columns_of_different_lengths():
    with pytest.raises(RuntimeError, match="column lengths"):
        sym_reader._column_values(["sym", "price"], [["A", "B"], [1.0]])


def test_q_read_errors_keep_the_q_message_and_log_a_warning(monkeypatch, tmp_path, caplog):
    _partition(tmp_path)
    _use(monkeypatch, _FakeKx(_three_rows(), fail_on={sym_reader._COLUMN_COUNTS_Q}))

    with caplog.at_level("WARNING"):
        shape = _shape(tmp_path)

    assert "cannot read (RuntimeError: q error)" in shape.reason
    assert "q could not read" in caplog.text


@pytest.mark.parametrize(
    ("type_char", "q_type", "expected"),
    [("J", 84, True), ("J", 0, True), ("J", 77, True), ("J", 86, False), ("C", 87, True)],
)
def test_nested_column_types_are_matched_by_element_type(type_char, q_type, expected):
    assert sym_reader._q_type_matches(type_char, q_type) is expected


def test_typed_nested_rows_convert_like_simple_columns():
    column = [_TypedQVector(7, [1, -(2**63), 3]), _TypedQVector(7, []), _TypedQVector(9, [1.5])]

    values = sym_reader._column_values(["sizes"], [column], row_vector_columns={"sizes"})

    assert values == {"sizes": [[1, None, 3], [], [1.5]]}


_NESTED_DEFS = [
    {"name": "date", "spark_type": "StringType"},
    {"name": "sizes", "spark_type": "ArrayType(LongType)", "q_type": "J"},
    {"name": "misc", "spark_type": "StringType", "q_type": ""},
    {"name": "note", "spark_type": "StringType", "q_type": "C"},
]


def _nested_read(monkeypatch, tmp_path, fake_kx):
    _partition(tmp_path, ["sizes", "misc", "note"])
    _use(monkeypatch, fake_kx)
    return list(
        read_kdb_row_range(
            hdb_root_path=str(tmp_path),
            kdb_table_name="TRADES",
            date_partition="2024.01.01",
            column_defs=_NESTED_DEFS,
            runtime_config=_CONFIG,
            row_offset=0,
            row_count=2,
            total_rows=2,
        )
    )


def test_nested_columns_are_read_as_arrays_and_json(monkeypatch, tmp_path):
    fake_kx = _FakeKx(
        {"sizes": [[1, 2], [3]], "misc": [[1, "a"], [float("nan")]], "note": [b"ab", b""]},
        types={"sizes": 84, "misc": 0, "note": 87},
        nested_row_types={"sizes": [7], "note": [10]},
    )

    records = _nested_read(monkeypatch, tmp_path, fake_kx)

    assert [r["sizes"] for r in records] == [[1, 2], [3]]
    assert [r["misc"] for r in records] == ['[1, "a"]', "[null]"]
    # q strings stay one string per row.
    assert [r["note"] for r in records] == ["ab", ""]


def test_a_nested_column_whose_rows_changed_type_fails_the_task(monkeypatch, tmp_path):
    fake_kx = _FakeKx(
        {"sizes": [[1.5], [3.5]], "misc": [[1], [2]], "note": [b"a", b"b"]},
        types={"sizes": 0, "misc": 0, "note": 87},
        nested_row_types={"sizes": [9]},
    )

    with pytest.raises(RuntimeError, match=r"'sizes' has rows of q type 'f'.*'J'.*full refresh"):
        _nested_read(monkeypatch, tmp_path, fake_kx)


def test_nested_row_types_are_checked_for_every_chunk(monkeypatch, tmp_path):
    monkeypatch.setattr(sym_reader, "_ROW_CHUNK_SIZE", 1)
    fake_kx = _FakeKx(
        {"sizes": [[1], [2.5]], "misc": [[1], [2]], "note": [b"a", b"b"]},
        types={"sizes": 0, "misc": 0, "note": 87},
        nested_row_types={
            "sizes": {(0, 1): [7], (1, 1): [9]},
            "note": {(0, 1): [10], (1, 1): [10]},
        },
    )

    # Only the second chunk holds a float row.
    with pytest.raises(RuntimeError, match=r"'sizes' has rows of q type 'f'"):
        _nested_read(monkeypatch, tmp_path, fake_kx)
    checked = [
        (args[1], args[2])
        for query, args in fake_kx.calls
        if query == sym_reader._NESTED_ROW_TYPES_Q and args[0] is fake_kx.columns["sizes"]
    ]
    assert checked == [(0, 1), (1, 1)]


def test_minimum_age_looks_only_at_dot_d_and_the_counted_column(monkeypatch, tmp_path):
    partition = _q_partition(
        tmp_path, {"time": _q_vector(12, 8, 5), "price": _q_vector(9, 8, 5)}
    )
    old = time.time() - 3600
    for name in (".d", "time"):
        os.utime(partition / name, (old, old))

    # price is neither .d nor the column the header check counts.
    assert _probe(tmp_path, min_age_seconds=600).complete

    os.utime(partition / "time", None)
    assert _probe(tmp_path, min_age_seconds=600).recent


def test_a_dot_d_that_cannot_be_read_is_left_to_q(monkeypatch, tmp_path):
    _q_partition(tmp_path, {"time": _q_vector(12, 8, 5)})
    real_open = open

    def failing_open(path, *args, **kwargs):
        if str(path).endswith("/.d"):
            raise PermissionError("denied")
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr("builtins.open", failing_open)

    assert _probe(tmp_path) is None


def test_a_sym_file_q_cannot_load_is_named_in_the_error(monkeypatch, tmp_path):
    _partition(tmp_path)
    fake_kx = _use(monkeypatch, _FakeKx(_three_rows(), fail_on={sym_reader._LOAD_SYM_DOMAIN_Q}))

    with pytest.raises(RuntimeError, match=r"could not load the HDB sym file .*/sym"):
        sym_reader.ensure_sym_domain(fake_kx, str(tmp_path))


@pytest.fixture
def _new_york_time_zone(monkeypatch):
    monkeypatch.setenv("TZ", "America/New_York")
    time.tzset()
    yield
    monkeypatch.undo()
    time.tzset()


@pytest.mark.usefixtures("_new_york_time_zone")
def test_timestamps_are_utc_whatever_the_session_time_zone():
    # 2024.01.01D09:30:00 as q stores it: nanoseconds since 2000.01.01.
    nanos = int((datetime(2024, 1, 1, 9, 30) - datetime(2000, 1, 1)).total_seconds()) * 10**9
    assert time.strftime("%Z", time.localtime(0)) in {"EST", "EDT"}

    values = sym_reader._vector_to_values(_TypedQVector(12, [nanos, -(2**63)]))
    records = list(
        iter_records(
            {"time": values},
            row_count=2,
            date_partition="2024.01.01",
            column_names=["time"],
            column_defs=[{"name": "time", "spark_type": "TimestampType", "q_type": "p"}],
        )
    )

    assert [r["time"] for r in records] == [datetime(2024, 1, 1, 9, 30, tzinfo=timezone.utc), None]
    # A naive value (the pandas fallback) is read as UTC too, not as New York time.
    naive = column_coercer("TimestampType")(datetime(2024, 1, 1, 9, 30))
    assert naive == datetime(2024, 1, 1, 9, 30, tzinfo=timezone.utc)


def test_the_partition_name_wins_over_a_physical_date_column(monkeypatch, tmp_path):
    _partition(tmp_path, files=("sym", "time", "price", "date"))
    fake_kx = _use(
        monkeypatch, _FakeKx({**_three_rows(), "date": ["2023.12.31", "2023.12.31", ""]})
    )
    defs = [{"name": "date", "spark_type": "StringType", "q_type": "d"}, *_COLUMN_DEFS[1:]]

    records = _rows(tmp_path, column_defs=defs)

    assert [record["date"] for record in records] == ["2024.01.01"] * 3
    assert "date" not in fake_kx.mapped_names


def test_a_dot_d_written_by_q_stores_no_name_count_in_its_header():
    # Why the header count cannot be checked: q writes 0 in bytes 4-7.
    for table, names in (("fxt", 6), ("typ", 9)):
        raw = (_Q_FILES / "hdb" / "2024.01.01" / table / ".d").read_bytes()
        assert raw[:4] == b"\xff\x01\x0b\x00" and raw[4:8] == bytes(4)
        assert len(raw[8:-1].split(b"\0")) == names
