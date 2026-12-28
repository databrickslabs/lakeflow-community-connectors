"""Tests for shared KX KDB conversion helpers."""

from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal

import pytest

from databricks.labs.community_connector.sources.kx_kdb.conversion import (
    TypedValues,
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
        "ts": datetime(2024, 1, 1, 9, 30, 0, 123456, tzinfo=timezone.utc),
        "flag": True,
        "price": None,
    }
    assert records[1] == {"size": None, "ts": None, "flag": None, "price": 2.5}


@pytest.mark.parametrize(
    ("spark_type", "value", "expected"),
    [
        ("LongType", 2**63 - 1, 2**63 - 1),
        ("LongType", 3.0, 3),
        ("LongType", float("nan"), None),
        ("DoubleType", float("inf"), float("inf")),
        ("DoubleType", "2.5", 2.5),
        ("BooleanType", 0, False),
        ("BooleanType", "yes", True),
        ("StringType", b"caf\xc3\xa9", "caf\u00e9"),
        ("StringType", ["a", float("nan")], "['a', nan]"),
        ("TimestampType", date(2024, 1, 31), datetime(2024, 1, 31, tzinfo=timezone.utc)),
        (
            "TimestampType",
            "2024-01-31T09:30:00",
            datetime(2024, 1, 31, 9, 30, tzinfo=timezone.utc),
        ),
        ("UnknownType", float("nan"), None),
    ],
)
def test_each_column_type_has_one_coercer(spark_type, value, expected):
    assert column_coercer(spark_type)(value) == expected


@pytest.mark.parametrize(
    ("spark_type", "value", "message"),
    [
        ("LongType", 3.5, "integer without losing data"),
        ("LongType", float("inf"), "integer without losing data"),
        ("DoubleType", "not a number", "to a float"),
        ("TimestampType", "2024.01.31D09:30", "to a timestamp"),
    ],
)
def test_values_a_column_type_cannot_hold_raise_instead_of_becoming_null(
    spark_type, value, message
):
    with pytest.raises(ValueError, match=message):
        column_coercer(spark_type)(value)


def test_timestamps_are_utc_and_keep_their_instant():
    naive = datetime(2024, 1, 1, 9, 30)
    paris = datetime.fromisoformat("2024-01-01T10:30:00+01:00")

    assert column_coercer("TimestampType")(naive) == naive.replace(tzinfo=timezone.utc)
    converted = column_coercer("TimestampType")(paris)
    assert converted.tzinfo is timezone.utc and converted == paris


def test_a_timestamp_column_rejects_values_it_cannot_represent():
    with pytest.raises(TypeError, match="to a timestamp"):
        column_coercer("TimestampType")(12)


def test_containers_are_never_null():
    assert is_null(None) and is_null(float("nan")) and is_null(Decimal("NaN"))
    assert not is_null([float("nan")])
    assert not is_null((None,))
    assert not is_null({"a": None})


@pytest.mark.parametrize("type_name", ["NaTType", "NAType"])
def test_pandas_missing_values_are_null_without_importing_pandas(type_name):
    missing = type(type_name, (), {})()

    assert is_null(missing)
    assert column_coercer("TimestampType")(missing) is None
    assert column_coercer("LongType")(missing) is None


def test_pandas_missing_values_and_timestamps_convert_without_pandas_imports():
    pd = pytest.importorskip("pandas")

    assert is_null(pd.NaT) and is_null(pd.NA)
    nanos = pd.Timestamp("2024-01-01 09:30:00.123456789")
    assert column_coercer("TimestampType")(nanos) == datetime(
        2024, 1, 1, 9, 30, 0, 123456, tzinfo=timezone.utc
    )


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


def test_array_columns_convert_each_element_with_the_element_type():
    to_doubles = column_coercer("ArrayType(DoubleType)")
    to_longs = column_coercer("ArrayType(LongType)")

    assert to_doubles([1.5, float("nan"), float("inf")]) == [1.5, None, float("inf")]
    assert to_doubles(None) is None
    assert to_longs([1, None, 2**62]) == [1, None, 2**62]
    with pytest.raises(ValueError, match="Expected a list"):
        to_longs("[1, 2]")


def test_array_timestamps_are_utc():
    to_timestamps = column_coercer("ArrayType(TimestampType)")

    assert to_timestamps([datetime(2024, 1, 1, 9, 30), None]) == [
        datetime(2024, 1, 1, 9, 30, tzinfo=timezone.utc),
        None,
    ]


def test_mixed_list_columns_are_written_as_json():
    to_json = column_coercer("StringType", "")

    assert to_json([1, float("nan"), "a", b"xy", None]) == '[1, null, "a", "xy", null]'
    assert to_json([float("inf"), date(2024, 1, 2)]) == '[null, "2024-01-02"]'
    assert to_json(None) is None
    # Other string columns keep plain text.
    assert column_coercer("StringType", "s")("AAPL") == "AAPL"


def test_typed_values_are_not_converted_a_second_time(monkeypatch):
    from databricks.labs.community_connector.sources.kx_kdb import conversion

    monkeypatch.setattr(conversion, "column_coercer", lambda *_: pytest.fail("converted twice"))

    records = list(
        iter_records(
            {"size": TypedValues([1, None])},
            row_count=2,
            date_partition="2024.01.01",
            column_names=["date", "size"],
            column_defs=[{"name": "size", "spark_type": "LongType", "q_type": "j"}],
        )
    )

    assert [record["size"] for record in records] == [1, None]


def test_typed_values_of_a_blank_meta_column_are_still_written_as_json():
    # A blank-meta (mixed) column stored as a simple vector on a later date
    # arrives through a raw path; it must keep the JSON text form of other dates.
    records = list(
        iter_records(
            {"misc": TypedValues([1, None])},
            row_count=2,
            date_partition="2024.01.02",
            column_names=["date", "misc"],
            column_defs=[{"name": "misc", "spark_type": "StringType", "q_type": ""}],
        )
    )

    assert [record["misc"] for record in records] == ["1", None]
