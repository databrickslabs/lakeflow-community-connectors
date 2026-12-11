"""Tests for shared KX KDB conversion helpers."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

import pytest

from databricks.labs.community_connector.sources.kx_kdb.conversion import (
    column_coercer,
    is_null,
    iter_records,
    to_python,
)


def _columns(**types):
    return [{"name": name, "spark_type": spark_type} for name, spark_type in types.items()]


def _records(values, column_names, row_count, **types):
    return list(
        iter_records(
            values,
            row_count=row_count,
            date_partition="2024.01.02",
            column_names=column_names,
            column_defs=_columns(**types),
        )
    )


def test_iter_records_yields_dicts_in_schema_order():
    records = _records(
        {"price": [1.0, 2.0], "sym": ["a", "b"]},
        ["sym", "price"],
        2,
        sym="StringType",
        price="DoubleType",
    )

    assert records == [{"sym": "a", "price": 1.0}, {"sym": "b", "price": 2.0}]
    assert [list(record) for record in records] == [["sym", "price"], ["sym", "price"]]


def test_iter_records_adds_partition_date_and_missing_columns():
    records = _records(
        {"sym": ["a"]},
        ["date", "sym", "size"],
        1,
        date="StringType",
        sym="StringType",
        size="LongType",
    )

    assert records == [{"date": "2024.01.02", "sym": "a", "size": None}]


def test_iter_records_coerces_types_and_nulls():
    records = _records(
        {
            "size": ["10", None],
            "ts": [datetime(2024, 1, 1, 9, 30, 0, 123456), None],
            "flag": [1, None],
            "price": [float("nan"), "2.5"],
        },
        ["size", "ts", "flag", "price"],
        2,
        size="LongType",
        ts="TimestampType",
        flag="BooleanType",
        price="DoubleType",
    )

    assert records[0] == {
        "size": 10,
        "ts": datetime(2024, 1, 1, 9, 30, 0, 123456),
        "flag": True,
        "price": None,
    }
    assert records[1] == {"size": None, "ts": None, "flag": None, "price": 2.5}


@pytest.mark.parametrize(
    ("spark_type", "value", "expected"),
    [
        ("LongType", 2**63 - 1, 2**63 - 1),
        ("LongType", 3.0, 3),
        ("LongType", 3.5, None),
        ("LongType", float("inf"), None),
        ("DoubleType", float("inf"), float("inf")),
        ("DoubleType", "not a number", None),
        ("BooleanType", 0, False),
        ("BooleanType", "yes", True),
        ("StringType", b"caf\xc3\xa9", "caf\u00e9"),
        ("StringType", ["a", float("nan")], "['a', nan]"),
        ("TimestampType", date(2024, 1, 31), datetime(2024, 1, 31)),
        ("TimestampType", "2024-01-31T09:30:00", datetime(2024, 1, 31, 9, 30)),
        ("TimestampType", "2024.01.31D09:30", None),
        ("UnknownType", float("nan"), None),
    ],
)
def test_each_column_type_has_one_coercer(spark_type, value, expected):
    assert column_coercer(spark_type)(value) == expected


def test_a_timestamp_column_rejects_values_it_cannot_represent():
    with pytest.raises(TypeError, match="to a timestamp"):
        column_coercer("TimestampType")(12)


def test_containers_are_never_null():
    assert is_null(None) and is_null(float("nan")) and is_null(Decimal("NaN"))
    assert not is_null([float("nan")])
    assert not is_null((None,))
    assert not is_null({"a": None})


def test_pandas_missing_values_and_timestamps_convert_without_pandas_imports():
    pd = pytest.importorskip("pandas")

    assert is_null(pd.NaT) and is_null(pd.NA)
    nanos = pd.Timestamp("2024-01-01 09:30:00.123456789")
    assert column_coercer("TimestampType")(nanos) == datetime(2024, 1, 1, 9, 30, 0, 123456)


class _PyKxLike:
    def __init__(self, value=None, *, py_fails=False, pd_value=None):
        self._value = value
        self._py_fails = py_fails
        self._pd_value = pd_value
        self.raw_calls = []

    def py(self, raw=False):
        self.raw_calls.append(raw)
        if self._py_fails:
            raise ValueError("unsupported conversion")
        return self._value

    def pd(self):
        return self._pd_value


def test_to_python_unwraps_pykx_values():
    assert to_python(_PyKxLike([1, 2])) == [1, 2]
    assert to_python("plain") == "plain"


def test_to_python_unwraps_numpy_and_pandas_values():
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")

    assert to_python(np.array([1, 2])) == [1, 2]
    assert to_python(np.int64(7)) == 7 and type(to_python(np.int64(7))) is int
    assert to_python(pd.Series(["a"])) == ["a"]


def test_to_python_falls_back_to_pd_when_py_fails():
    class _Series:
        def tolist(self):
            return [1.5]

    assert to_python(_PyKxLike(py_fails=True, pd_value=_Series())) == [1.5]


def test_to_python_returns_an_unconvertible_value_unchanged():
    class _Unconvertible:
        def py(self):
            raise ValueError("unsupported conversion")

    value = _Unconvertible()

    assert to_python(value) is value


def test_to_python_raw_mode_only_uses_raw_py():
    vector = _PyKxLike([1, -(2**63)], pd_value=[1.0])

    assert to_python(vector, raw=True) == [1, -(2**63)]
    assert vector.raw_calls == [True]

    failing = _PyKxLike(py_fails=True, pd_value=[1.0])
    assert to_python(failing, raw=True) is failing
