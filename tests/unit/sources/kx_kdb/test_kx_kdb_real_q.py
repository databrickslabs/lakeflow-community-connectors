"""Run the connector's q expressions with real q on the files in ``q_files/hdb``.

``q_files/hdb`` holds one ``.Q.dpft`` partition of table ``fxt``, sorted by a
parted ``sym``: rows (a, 09:30:01, 2.5, 20, 2h, 0b), (a, 09:30:04, 5.5, 50,
5h, 0b), (b, 09:30:00, 1.5, 10, 1h, 1b), (b, 09:30:02, 3.5, 30, 3h, 1b) and
(c, 09:30:03, 4.5, 40, 4h, 1b) on 2024.01.01. These tests need a licensed
PyKX, so they skip where it is missing.
"""

from __future__ import annotations

import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

import pytest

pykx = pytest.importorskip("pykx")
if not getattr(pykx, "licensed", False):
    pytest.skip("PyKX is installed but not licensed", allow_module_level=True)

# pylint: disable=wrong-import-position
from databricks.labs.community_connector.sources.kx_kdb import schema, sym_reader  # noqa: E402
from databricks.labs.community_connector.sources.kx_kdb.runtime import (  # noqa: E402
    PyKxRuntimeConfig,
)

_Q_FILES = Path(__file__).parent / "q_files" / "hdb"
_CONFIG = PyKxRuntimeConfig(license_directory="/unused")


@pytest.fixture
def hdb(tmp_path, monkeypatch):
    root = tmp_path / "hdb"
    shutil.copytree(_Q_FILES, root)
    monkeypatch.setattr(sym_reader, "prepare_pykx", lambda _config: pykx)
    monkeypatch.setattr(schema, "prepare_pykx", lambda _config: pykx)
    sym_reader._LOADED_SYM_DOMAIN.clear()
    yield root
    sym_reader._LOADED_SYM_DOMAIN.clear()


def _schema(hdb):
    return schema.infer_schema_from_partition(str(hdb), "fxt", "2024.01.01", _CONFIG)


def _rows(hdb, **overrides):
    kwargs = {
        "hdb_root_path": str(hdb),
        "kdb_table_name": "fxt",
        "date_partition": "2024.01.01",
        "row_offset": 1,
        "row_count": 3,
        "total_rows": 5,
        "runtime_config": _CONFIG,
        "column_defs": _schema(hdb),
    }
    kwargs.update(overrides)
    return list(sym_reader.read_kdb_row_range(**kwargs))


def test_partition_shape_counts_every_q_written_column(hdb):
    shape = sym_reader.read_partition_shape(
        hdb_root_path=str(hdb),
        kdb_table_name="fxt",
        date_partition="2024.01.01",
        runtime_config=_CONFIG,
        check_all_columns=True,
    )

    assert (shape.present, shape.complete, shape.row_count) == (True, True, 5)
    assert shape.columns == ("sym", "time", "price", "size", "qty", "flag")


def test_schema_comes_from_q_meta(hdb):
    columns = [(c["name"], c.get("q_type"), c["spark_type"]) for c in _schema(hdb)]

    assert columns == [
        ("date", None, "StringType"),
        ("sym", "s", "StringType"),
        ("time", "p", "TimestampType"),
        ("price", "f", "DoubleType"),
        ("size", "j", "LongType"),
        ("qty", "h", "IntegerType"),
        ("flag", "b", "BooleanType"),
    ]


def test_row_range_reads_exactly_its_rows(hdb, monkeypatch):
    monkeypatch.setattr(sym_reader, "_ROW_CHUNK_SIZE", 2)

    rows = _rows(hdb)

    def at(seconds):
        return datetime(2024, 1, 1, 9, 30, seconds, tzinfo=timezone.utc)

    assert rows == [
        {
            "date": "2024.01.01",
            "sym": "a",
            "time": at(4),
            "price": 5.5,
            "size": 50,
            "qty": 5,
            "flag": False,
        },
        {
            "date": "2024.01.01",
            "sym": "b",
            "time": at(0),
            "price": 1.5,
            "size": 10,
            "qty": 1,
            "flag": True,
        },
        {
            "date": "2024.01.01",
            "sym": "b",
            "time": at(2),
            "price": 3.5,
            "size": 30,
            "qty": 3,
            "flag": True,
        },
    ]


def test_symbol_indexes_past_a_truncated_sym_fail_the_task(hdb):
    pykx.q("{[p] p set 2#get p}", pykx.SymbolAtom(f":{hdb}/sym"))

    with pytest.raises(RuntimeError, match=r"'sym' has symbol index 2, but the HDB sym file has 2"):
        _rows(hdb, row_offset=0, row_count=5)


def test_a_column_rewritten_with_another_type_fails_the_task(hdb):
    column = hdb / "2024.01.01" / "fxt" / "size"
    rewritten = hdb / "size.float"
    pykx.q(
        "{[src; dst] dst set `float$get src}",
        pykx.SymbolAtom(f":{column}"),
        pykx.SymbolAtom(f":{rewritten}"),
    )
    os.replace(rewritten, column)

    with pytest.raises(
        RuntimeError, match=r"'size' has q type 'f', but the inferred schema has 'j'"
    ):
        _rows(hdb, column_defs=_schema_with_long_size(hdb))


def _schema_with_long_size(hdb):
    # The schema as it was inferred before the size column was rewritten.
    return [
        {**column, "q_type": "j", "spark_type": "LongType"} if column["name"] == "size" else column
        for column in _schema(hdb)
    ]
