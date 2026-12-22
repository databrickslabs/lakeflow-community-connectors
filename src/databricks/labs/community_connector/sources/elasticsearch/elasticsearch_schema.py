"""Elasticsearch mapping -> Spark schema conversion and document normalization.

Elasticsearch has no array type: any field can hold one value or a list of
values, and ``_source`` keeps whatever the client indexed (for example a date
as an ISO string or as epoch milliseconds). The helpers here derive a Spark
schema from the index mapping and reshape each ``_source`` document so the
framework's type coercion can handle it.
"""

import base64
import binascii
import json
import math
import re
from datetime import datetime, timedelta, timezone
from typing import Any

from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DataType,
    DecimalType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

DATE_TYPES = frozenset({"date", "date_nanos"})
NUMERIC_TYPES = frozenset(
    {
        "long", "integer", "short", "byte", "unsigned_long",
        "double", "float", "half_float", "scaled_float",
    }
)
# Field types a cursor can sort on (doc values, totally ordered).
SORTABLE_CURSOR_TYPES = DATE_TYPES | NUMERIC_TYPES | frozenset({"keyword"})

_GEO_POINT = StructType(
    [StructField("lat", DoubleType(), True), StructField("lon", DoubleType(), True)]
)

_KIND_TYPES: dict[str, DataType] = {
    "nested_json": ArrayType(StringType(), True),
    "geo_point": _GEO_POINT,
    "dense_vector": ArrayType(DoubleType(), True),
    "date": TimestampType(),
    "int": LongType(),
    # unsigned_long goes up to 2^64 - 1, which does not fit in a signed long.
    "unsigned_long": DecimalType(20, 0),
    "float": DoubleType(),
    "boolean": BooleanType(),
    "binary": BinaryType(),
    "string": StringType(),
}

# Field types that never appear in ``_source``.
_SKIPPED_TYPES = frozenset({"alias"})

# Non-strict built-in formats (``date_optional_time``) accept unpadded fields.
_ISO_PATTERN = (
    r"^(?P<y>\d{4})(?:-(?P<mo>\d{1,2})(?:-(?P<d>\d{1,2}))?)?"
    r"(?:[T ](?P<h>\d{1,2})(?::(?P<m>\d{1,2})(?::(?P<s>\d{1,2})(?:[.,](?P<frac>\d+))?)?)?)?"
    r"\s*(?P<tz>Z|z|[+-]\d{2}(?::?\d{2})?)?$"
)

# Built-in date formats whose values the connector can convert to timestamps.
# Fields using any other (custom) format are ingested as raw strings.
_ISO_DATE_FORMATS = frozenset(
    {
        "strict_date_optional_time", "date_optional_time", "strict_date_optional_time_nanos",
        "strict_date_time", "date_time", "strict_date_time_no_millis", "date_time_no_millis",
        "strict_date", "date", "strict_year_month_day", "year_month_day",
        "strict_year_month", "year_month", "strict_year", "year",
        "strict_date_hour_minute_second", "date_hour_minute_second",
        "strict_date_hour_minute_second_millis", "date_hour_minute_second_millis",
        "strict_date_hour_minute_second_fraction", "date_hour_minute_second_fraction",
    }
)
_EPOCH_FORMATS = frozenset({"epoch_millis", "epoch_second"})
_DEFAULT_DATE_FORMAT = "strict_date_optional_time||epoch_millis"

# Field types that already are arrays; ``array_fields`` doesn't wrap them again.
_ARRAY_NATIVE_TYPES = frozenset({"nested", "dense_vector"})

_GEOHASH_ALPHABET = "0123456789bcdefghjkmnpqrstuvwxyz"


def date_formats(field: dict) -> list[str]:
    """The ``||``-separated formats of a date field, in the order Elasticsearch tries them."""
    raw = str(field.get("format") or _DEFAULT_DATE_FORMAT)
    return [f.strip() for f in raw.split("||") if f.strip()]


def has_builtin_date_format(field: dict) -> bool:
    return all(f in _ISO_DATE_FORMATS | _EPOCH_FORMATS for f in date_formats(field))


def _child_path(path: str, name: str) -> str:
    return f"{path}.{name}" if path else name


def _is_object(field: dict) -> bool:
    return field.get("type", "object") == "object" and isinstance(
        field.get("properties"), dict
    )


def _has_columns(properties: Any) -> bool:
    return isinstance(properties, dict) and any(
        isinstance(f, dict) and f.get("type") not in _SKIPPED_TYPES for f in properties.values()
    )


def _is_array_field(field: dict, path: str, arrays: frozenset) -> bool:
    return path in arrays and field.get("type") not in _ARRAY_NATIVE_TYPES


# token_count is not here: its _source value is the analyzed text, and only the
# index holds the token count, so the column is a string.
_INT_TYPES = frozenset({"long", "integer", "short", "byte", "unsigned_long"})
_FLOAT_TYPES = frozenset({"double", "float", "half_float", "scaled_float", "rank_feature"})


def _kind(field: dict) -> str:
    """How a field is typed and normalized; the single source for both."""
    field_type = field.get("type")
    if field_type == "nested":
        return "nested" if _has_columns(field.get("properties")) else "nested_json"
    if _is_object(field) and field.get("enabled", True) is not False:
        return "object" if _has_columns(field["properties"]) else "string"
    if field_type in DATE_TYPES:
        # custom formats keep the raw value
        return "date" if has_builtin_date_format(field) else "string"
    if field_type in ("geo_point", "dense_vector", "boolean", "binary"):
        return field_type
    if field_type in _INT_TYPES:
        return "unsigned_long" if field_type == "unsigned_long" else "int"
    if field_type in _FLOAT_TYPES:
        return "float"
    # keyword, text, ip, version, geo_shape, flattened, ranges, disabled
    # objects, unknown types, ... are strings; complex values are JSON-encoded.
    return "string"


def _single_value_type(field: dict, path: str, arrays: frozenset) -> DataType:
    kind = _kind(field)
    if kind == "nested":
        return ArrayType(properties_to_struct(field["properties"], arrays, path), True)
    if kind == "object":
        return properties_to_struct(field["properties"], arrays, path)
    return _KIND_TYPES[kind]


def field_to_spark_type(
    field: dict, path: str = "", arrays: frozenset = frozenset()
) -> DataType:
    """Spark type for one field mapping. Unknown or opaque types map to ``StringType``.

    ``arrays`` holds the dotted paths listed in the ``array_fields`` table
    option; those fields become ``ArrayType`` of their single-value type.
    """
    single = _single_value_type(field, path, arrays)
    return ArrayType(single, True) if _is_array_field(field, path, arrays) else single


def properties_to_struct(
    properties: dict, arrays: frozenset = frozenset(), path: str = ""
) -> StructType:
    """Struct of the mapped fields; fails on names that differ only in case.

    Elasticsearch field names are case-sensitive, Spark and Delta column
    names are not: ``Host`` and ``host`` would fail the write.
    """
    seen: dict[str, str] = {}
    for name, field in properties.items():
        if not isinstance(field, dict) or field.get("type") in _SKIPPED_TYPES:
            continue
        other = seen.setdefault(name.lower(), name)
        if other != name:
            raise ValueError(
                f"Fields '{_child_path(path, other)}' and '{_child_path(path, name)}' differ only "
                "in case; Delta column names are case-insensitive, so they can't both be "
                "ingested. Rename one in Elasticsearch, or read another index."
            )
    return StructType(
        [
            StructField(name, field_to_spark_type(field, _child_path(path, name), arrays), True)
            for name, field in properties.items()
            if isinstance(field, dict) and field.get("type") not in _SKIPPED_TYPES
        ]
    )


def resolve_path(
    properties: dict, path: str, multi_fields: bool = True
) -> list[tuple[str, dict]] | None:
    """``(property name, mapping)`` pairs along a dotted field path, top-level first.

    At each level the longest literal name wins, so names kept whole by
    ``subobjects: false`` (``metrics.cpu``) resolve as well as object paths
    (``host.name``). With ``multi_fields``, also follows multi-fields
    (``title.raw``), which are indexed but never part of ``_source``.
    """
    return _resolve({"properties": properties}, path.split(".") if path else [], multi_fields)


def _resolve(current: dict, parts: list[str], multi_fields: bool) -> list | None:
    if not parts:
        return []
    props = current.get("properties") or {}
    sub = (current.get("fields") or {}) if multi_fields else {}
    for end in range(len(parts), 0, -1):
        name = ".".join(parts[:end])
        child = props.get(name, sub.get(name))
        if not isinstance(child, dict):
            continue
        rest = _resolve(child, parts[end:], multi_fields)
        if rest is not None:
            return [(name, child), *rest]
    return None


def field_chain(properties: dict, path: str, multi_fields: bool = True) -> list[dict] | None:
    """Mappings along a dotted field path (see :func:`resolve_path`)."""
    resolved = resolve_path(properties, path, multi_fields)
    return None if resolved is None else [field for _, field in resolved]


def find_field(properties: dict, path: str, multi_fields: bool = True) -> dict | None:
    """Mapping of a dotted field path (see :func:`field_chain`)."""
    chain = field_chain(properties, path, multi_fields)
    return chain[-1] if chain else None


# Field types that widen to one type when backing indices disagree, e.g. after
# a data stream rollover. The widened type is the last member of the first
# family both types belong to.
_INTEGER_FAMILY = ("byte", "short", "integer", "long")
_WIDENING_FAMILIES = (
    _INTEGER_FAMILY,
    _INTEGER_FAMILY + ("half_float", "float", "scaled_float", "double"),
    ("date", "date_nanos"),
)


def _widened_type(ltype: str, rtype: str) -> str | None:
    if ltype == rtype:
        return ltype
    for family in _WIDENING_FAMILIES:
        if ltype in family and rtype in family:
            return family[-1]
    return None


def _merge_field(lfield: dict, rfield: dict, full: str) -> dict:
    ltype = lfield.get("type", "object")
    rtype = rfield.get("type", "object")
    widened = _widened_type(ltype, rtype)
    if widened is None:
        raise ValueError(
            f"Field '{full}' is mapped as '{ltype}' and '{rtype}' in different "
            "backing indices; target a single index or align the mappings."
        )
    if widened == ltype == rtype:
        merged = dict(lfield)
    else:
        merged = {k: v for k, v in lfield.items() if k != "scaling_factor"}
        merged["type"] = widened
    if widened in DATE_TYPES:
        # values from either index must parse: try both indices' formats
        formats = list(dict.fromkeys(date_formats(lfield) + date_formats(rfield)))
        merged["format"] = "||".join(formats)
    return merged


def merge_properties(left: dict, right: dict, path: str = "") -> dict:
    """Union of two mappings.

    Numeric and date types widen (``integer`` + ``long`` to ``long``, integer
    + float types to ``double``, ``date`` + ``date_nanos`` to ``date_nanos``);
    other type differences raise.
    """
    merged = dict(left)
    for name, rfield in right.items():
        lfield = merged.get(name)
        full = f"{path}{name}"
        if lfield is None:
            merged[name] = rfield
            continue
        merged[name] = lfield = _merge_field(lfield, rfield, full)
        if "properties" in lfield or "properties" in rfield:
            merged[name] = {
                **lfield,
                "properties": merge_properties(
                    lfield.get("properties") or {}, rfield.get("properties") or {}, f"{full}."
                ),
            }
    return merged


def properties_from_mapping_response(name: str, response: Any) -> dict:
    """Resolve ``GET /<name>/_mapping`` (keyed by concrete index) to one property set.

    An alias or data stream returns one entry per backing index; their
    properties are merged.
    """
    if not isinstance(response, dict) or not response:
        raise ValueError(f"Unexpected mapping response for '{name}'")
    merged: dict = {}
    for index, item in response.items():
        mappings = (item or {}).get("mappings") or {}
        props = mappings.get("properties")
        typed = any(isinstance(v, dict) and "properties" in v for v in mappings.values())
        if props is None and typed:
            raise ValueError(
                f"Index '{index}' has no typeless 'mappings.properties' "
                "(Elasticsearch 7.x+ typeless mappings are required)."
            )
        merged = merge_properties(merged, props or {})
    return merged


# --------------------------------------------------------------------------- #
# Document normalization
# --------------------------------------------------------------------------- #


def _first(value: Any) -> Any:
    """First value as Elasticsearch indexes an array: nested arrays are
    flattened, and ``null``, ``[]`` and ``{}`` hold no value."""
    for item in _flatten(value):
        if item is not None and item != {}:
            return item
    return None


def _flatten(value: Any) -> list:
    """Elasticsearch treats ``[[1, 2], 3]`` like ``[1, 2, 3]``."""
    if not isinstance(value, list):
        return [value]
    out: list = []
    for item in value:
        out.extend(_flatten(item))
    return out


def _json(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True, default=str, ensure_ascii=False)


def _to_string(value: Any) -> Any:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, list):
        if not value:
            return None
        if len(value) == 1 and not isinstance(value[0], (dict, list)):
            return _to_string(value[0])
        return _json(value)
    if isinstance(value, dict):
        return _json(value) if value else None
    return value


def _epoch_to_iso(value: float, unit_seconds: bool) -> str | None:
    try:
        delta = timedelta(seconds=value) if unit_seconds else timedelta(milliseconds=value)
        return (_EPOCH + delta).isoformat()
    except (OverflowError, ValueError):
        return None  # outside Python's datetime range (years 1-9999)


def _iso_to_canonical(text: str) -> str | None:
    match = re.match(_ISO_PATTERN, text)
    if not match:
        return None
    frac = (match.group("frac") or "")[:6].ljust(6, "0")
    tz = match.group("tz") or "+00:00"
    if tz in ("Z", "z"):
        tz = "+00:00"
    elif ":" not in tz:
        tz = f"{tz[:3]}:{tz[3:] or '00'}"
    parts = [int(match.group(g) or default) for g, default in
             (("mo", 1), ("d", 1), ("h", 0), ("m", 0), ("s", 0))]
    month, day, hour, minute, second = parts
    out = (
        f"{match.group('y')}-{month:02d}-{day:02d}"
        f"T{hour:02d}:{minute:02d}:{second:02d}.{frac}{tz}"
    )
    try:
        # in UTC too, as Spark stores it: 9999-12-31T23:00-05:00 is year 10000
        datetime.fromisoformat(out).astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return None  # out of range, e.g. 2024-13-45 kept by ignore_malformed
    return out


def normalize_date(value: Any, field: dict) -> Any:
    """Return a Python-parsable ISO-8601 string with an explicit offset (UTC if none).

    Follows the mapping's formats in order, like Elasticsearch: ISO-style
    strings, ``epoch_millis`` and ``epoch_second`` numbers. Dates without an
    offset are UTC. Values that don't match a format (or are out of range)
    become ``None``. Fields with custom formats are ingested as strings and
    don't come here.
    """
    value = _first(value)
    if value is None or isinstance(value, bool):
        return None
    formats = date_formats(field)
    text = str(value).strip()
    is_number = isinstance(value, (int, float)) or bool(re.fullmatch(r"-?\d+(\.\d+)?", text))
    for fmt in formats:
        if fmt in _EPOCH_FORMATS:
            if is_number:
                return _epoch_to_iso(float(text), unit_seconds=fmt == "epoch_second")
        elif isinstance(value, str):
            canonical = _iso_to_canonical(text)
            if canonical is not None:
                return canonical
    return None


def _decode_geohash(text: str) -> dict | None:
    text = text.lower()
    if not text or any(c not in _GEOHASH_ALPHABET for c in text):
        return None
    lat, lon = [-90.0, 90.0], [-180.0, 180.0]
    even = True
    for char in text:
        bits = _GEOHASH_ALPHABET.index(char)
        for mask in (16, 8, 4, 2, 1):
            bounds = lon if even else lat
            mid = (bounds[0] + bounds[1]) / 2
            if bits & mask:
                bounds[0] = mid
            else:
                bounds[1] = mid
            even = not even
    return {"lat": (lat[0] + lat[1]) / 2, "lon": (lon[0] + lon[1]) / 2}


def _is_coordinate_pair(value: Any) -> bool:
    return (
        isinstance(value, list)
        and len(value) in (2, 3)
        and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in value)
    )


def _lat_lon(lat: Any, lon: Any) -> dict | None:
    lat_f, lon_f = _to_float(lat), _to_float(lon)
    if lat_f is None or lon_f is None or abs(lat_f) > 90 or abs(lon_f) > 180:
        return None  # Elasticsearch rejects coordinates out of range
    return {"lat": lat_f, "lon": lon_f}


def _geo_point(value: Any) -> dict | None:
    """One geo_point from any input format: object, [lon, lat], "lat,lon", WKT, geohash.

    Malformed input (kept in ``_source`` with ``ignore_malformed``) becomes ``None``.
    """
    if _is_coordinate_pair(value):
        return _lat_lon(value[1], value[0])
    if isinstance(value, list):
        return _geo_point(value[0]) if value else None
    if isinstance(value, dict):
        if "lat" in value and "lon" in value:
            return _lat_lon(value["lat"], value["lon"])
        coords = value.get("coordinates")
        return _geo_point(coords) if isinstance(coords, list) else None
    if isinstance(value, str):
        text = value.strip()
        point = re.fullmatch(
            r"POINT\s*\(\s*(\S+)\s+(\S+)(?:\s+\S+)?\s*\)", text, re.IGNORECASE
        )
        if point:
            return _lat_lon(point.group(2), point.group(1))
        parts = text.split(",")
        if len(parts) == 2:
            return _lat_lon(parts[0], parts[1])
        return _decode_geohash(text)
    return None


def _geo_points(value: Any) -> list:
    if _is_coordinate_pair(value) or not isinstance(value, list):
        return [_geo_point(value)]
    return [_geo_point(v) for v in value]


# Scalars are converted to the column type the way Elasticsearch coerces them;
# values it would reject (kept in ``_source`` by ``ignore_malformed``) become
# ``None`` instead of failing the batch.


def _to_float(value: Any) -> float | None:
    if isinstance(value, bool) or value is None or (isinstance(value, str) and "_" in value):
        return None  # Python reads "1_000" as 1000; Elasticsearch rejects it
    try:
        result = float(value.strip() if isinstance(value, str) else value)
    except (TypeError, ValueError, OverflowError):  # OverflowError: float(10**400)
        return None
    return result if math.isfinite(result) else None


def _to_int(value: Any) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, str) and "_" not in value:
        try:
            return int(value.strip())
        except ValueError:
            pass
    number = _to_float(value)
    return int(number) if number is not None else None


def _to_long(value: Any) -> int | None:
    """Signed 64-bit integer; values outside the ``long`` range become ``None``."""
    number = _to_int(value)
    return number if number is not None and -(2**63) <= number < 2**63 else None


def _to_unsigned(value: Any) -> int | None:
    number = _to_int(value)
    return number if number is not None and 0 <= number < 2**64 else None


def _to_bool(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, str) and value.strip().lower() in ("true", "false", ""):
        return value.strip().lower() == "true"
    return None


def _to_base64(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        base64.b64decode(value, validate=True)
    except (binascii.Error, ValueError):
        return None
    return value


_SCALAR_CONVERTERS = {
    "int": _to_long,
    "unsigned_long": _to_unsigned,
    "float": _to_float,
    "boolean": _to_bool,
    "binary": _to_base64,
}


def _normalize_single(value: Any, field: dict, path: str, arrays: frozenset) -> Any:
    """Normalize to the single-value type; lists collapse to their first value."""
    kind = _kind(field)
    if kind == "nested":
        items = value if isinstance(value, list) else [value]
        return [normalize_object(v, field["properties"], path, arrays) for v in items]
    if kind == "nested_json":
        items = value if isinstance(value, list) else [value]
        return [_to_string(v) for v in items]
    if kind == "dense_vector":
        return [_to_float(v) for v in _flatten(value)]
    if kind == "object":
        return normalize_object(_first(value), field["properties"], path, arrays)
    if kind == "geo_point":
        return _geo_point(value)
    if kind == "date":
        return normalize_date(value, field)
    if kind == "string":
        return _to_string(value)
    return _SCALAR_CONVERTERS[kind](_first(value))


def normalize_value(
    value: Any, field: dict, path: str = "", arrays: frozenset = frozenset()
) -> Any:
    """Reshape one ``_source`` value to match :func:`field_to_spark_type`."""
    if value is None:
        return None
    if not _is_array_field(field, path, arrays):
        return _normalize_single(value, field, path, arrays)
    if field.get("type") == "geo_point":
        return _geo_points(value)
    items = value if isinstance(value, list) else [value]
    if _kind(field) != "object":
        items = _flatten(items)
    return [_normalize_single(v, field, path, arrays) for v in items]


def _expand_dotted(value: dict, literal: dict) -> dict:
    """Turn ``{"user.name": "x"}`` into ``{"user": {"name": "x"}}``, as Elasticsearch does.

    Keys mapped literally (``subobjects: false`` keeps names such as
    ``metrics.cpu``) are taken as they are.
    """
    if not any("." in k and k not in literal for k in value):
        return value
    out: dict[str, Any] = {}
    for key, raw in value.items():
        head, _, rest = key.partition(".")
        if not rest or key in literal:
            existing = out.get(key)
            if isinstance(existing, dict) and isinstance(raw, dict):
                out[key] = {**raw, **existing}
            else:
                out[key] = raw
            continue
        child = out.get(head)
        if not isinstance(child, dict):
            child = {}
        out[head] = {**child, rest: raw}
    return out


def normalize_object(
    value: Any, properties: dict, path: str = "", arrays: frozenset = frozenset()
) -> dict | None:
    """Normalize an object value; non-dicts and empty objects become ``None``."""
    if not isinstance(value, dict) or not value:
        return None
    out: dict[str, Any] = {}
    for name, raw in _expand_dotted(value, properties).items():
        field = properties.get(name)
        if field is None or field.get("type") in _SKIPPED_TYPES:
            continue  # unmapped (dynamic: false / runtime) keys are not in the schema
        out[name] = normalize_value(raw, field, _child_path(path, name), arrays)
    return out or None


def normalize_document(
    source: dict, properties: dict, arrays: frozenset = frozenset()
) -> dict:
    """Normalize a top-level ``_source`` document (never ``None``)."""
    return normalize_object(source, properties, "", arrays) or {}
