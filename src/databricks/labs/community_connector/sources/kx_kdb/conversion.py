"""Convert PyKX column values into Spark-compatible Python records."""

from __future__ import annotations

import json
import math
from datetime import date, datetime, timezone
from datetime import time as time_of_day
from decimal import Decimal
from typing import Callable, Iterator, List

# pandas missing-value singletons; matched by type name so the connector does
# not import pandas. PyKX's ``.pd()`` fallback can return them.
_PANDAS_NULL_TYPES = frozenset({"NaTType", "NAType"})


class TypedValues(list):
    """Column values that are already in their Spark type, with nulls as None.

    The exact raw paths (integers, timestamps, symbols, GUIDs) build these, so
    ``iter_records`` does not convert each value a second time.
    """


_ARRAY_TYPE_PREFIX = "ArrayType("


def array_element_type(spark_type: str) -> str | None:
    """Return ``X`` for a ``ArrayType(X)`` column type, or None."""
    text = str(spark_type or "")
    if text.startswith(_ARRAY_TYPE_PREFIX) and text.endswith(")"):
        return text[len(_ARRAY_TYPE_PREFIX) : -1]
    return None


def iter_records(
    values_by_name: dict[str, list],
    *,
    row_count: int,
    date_partition: str,
    column_names: List[str],
    column_defs: List[dict],
) -> Iterator[dict]:
    """Yield one ``{column: value}`` dict per row, as the framework parser expects.

    Each column is converted once with the coercer for its schema type. The
    ``date`` column and columns absent from ``values_by_name`` are filled in.
    """
    defs = {column["name"]: column for column in column_defs}
    columns = []
    for column_name in column_names:
        if column_name in values_by_name:
            values = values_by_name[column_name]
            column_def = defs.get(column_name, {})
            # A blank-meta column is JSON text on every date, even when a date
            # stores it as a simple vector that a raw path already converted.
            if isinstance(values, TypedValues) and column_def.get("q_type") != "":
                columns.append(values)
                continue
            coerce = column_coercer(column_def.get("spark_type", ""), column_def.get("q_type"))
            columns.append([coerce(value) for value in values])
        elif column_name == "date":
            columns.append([date_partition] * row_count)
        else:
            columns.append([None] * row_count)
    for row in zip(*columns):
        yield dict(zip(column_names, row))


def column_coercer(spark_type: str, q_type: str | None = None) -> Callable[[object], object]:
    """Return the function that converts one plain Python value to ``spark_type``.

    ``ArrayType(X)`` converts each element with the coercer of ``X``. A string
    column whose q type is blank (a mixed general list) is written as JSON.
    """
    element = array_element_type(spark_type)
    if element is not None:
        return _array_coercer(column_coercer(element))
    normalized_type = str(spark_type or "").lower()
    if "string" in normalized_type:
        return _to_json_text if q_type == "" else _to_text
    if "timestamp" in normalized_type:
        return _to_timestamp
    if "boolean" in normalized_type:
        return _to_bool
    if any(type_name in normalized_type for type_name in ("short", "integer", "long")):
        return _to_int
    if any(type_name in normalized_type for type_name in ("float", "double")):
        return _to_float
    return _to_plain


def is_null(value) -> bool:
    """Return True for None, NaN, and pandas NaT/NA; containers are never null."""
    if value is None:
        return True
    if isinstance(value, float):
        return math.isnan(value)
    if isinstance(value, Decimal):
        return value.is_nan()
    return is_pandas_null(value)


def is_pandas_null(value) -> bool:
    """Return True for pandas NaT and NA."""
    return type(value).__name__ in _PANDAS_NULL_TYPES


def _to_plain(value):
    return None if is_null(value) else value


def _array_coercer(element: Callable[[object], object]) -> Callable[[object], object]:
    def coerce(value):
        if value is None:
            return None
        if isinstance(value, (str, bytes, bytearray)) or not isinstance(value, (list, tuple)):
            raise ValueError(f"Expected a list for an array column, got {type(value).__name__}.")
        return [element(item) for item in value]

    return coerce


def _to_json_text(value):
    """Return ``value`` as JSON text; q nulls and float infinities become null."""
    if value is None:
        return None
    return json.dumps(_json_safe(value), allow_nan=False, ensure_ascii=False)


def _json_safe(value):
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if is_null(value):
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8", "replace")
    if isinstance(value, datetime):
        return _as_utc(value).isoformat()
    if isinstance(value, (date, time_of_day)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (str, bool, int, float)):
        return value
    return str(value)


def _to_text(value):
    if is_null(value):
        return None
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8", "replace")
    return str(value)


def _to_int(value):
    if is_null(value):
        return None
    if isinstance(value, float) and not (math.isfinite(value) and value.is_integer()):
        raise ValueError(f"Cannot convert {value!r} to an integer without losing data.")
    return int(value)


def _to_float(value):
    if is_null(value):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"Cannot convert {value!r} to a float.") from None
    return None if math.isnan(result) else result


def _to_bool(value):
    if is_null(value):
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float, Decimal)):
        return value != 0
    return str(value).strip().lower() in {"1", "1.0", "true", "t", "yes", "y"}


def _to_timestamp(value):
    """Return ``value`` as a UTC datetime; q timestamps carry no time zone and are read as UTC."""
    if is_null(value):
        return None
    if isinstance(value, datetime):
        # A pandas Timestamp keeps nanoseconds; Spark timestamps hold microseconds.
        floor = getattr(value, "floor", None)
        return _as_utc(floor("us").to_pydatetime() if callable(floor) else value)
    if isinstance(value, date):
        return datetime.combine(value, time_of_day(), tzinfo=timezone.utc)
    if isinstance(value, str):
        try:
            return _as_utc(datetime.fromisoformat(value))
        except ValueError:
            raise ValueError(f"Cannot convert {value!r} to a timestamp.") from None
    raise TypeError(f"Cannot convert {type(value).__name__} value to a timestamp.")


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def to_python(value, *, raw: bool = False):
    """Unwrap PyKX, numpy, and pandas objects into plain Python values.

    PyKX objects convert with ``.py()`` (``.pd()`` if that fails), then any
    ``.tolist()`` or ``.item()`` result is taken. With ``raw=True`` only
    ``.py(raw=True)`` is tried. A value that cannot be converted is returned
    unchanged.
    """
    steps = (("py",),) if raw else (("py", "pd"), ("tolist",), ("item",))
    for converters in steps:
        for name in converters:
            converter = getattr(value, name, None)
            if converter is None:
                continue
            try:
                converted = converter(raw=True) if raw else converter()
            # PyKX is pinned to a beta whose conversions raise its own exception types.
            except Exception:
                continue
            if converted is not value:
                value = converted
            break
    return value
