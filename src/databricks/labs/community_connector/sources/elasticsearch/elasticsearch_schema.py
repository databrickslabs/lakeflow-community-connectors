"""Elasticsearch mapping -> Spark schema conversion and document normalization.

Elasticsearch has no array type: any field can hold one value or a list of
values, and ``_source`` keeps whatever the client indexed (for example a date
as an ISO string or as epoch milliseconds). The helpers here derive a Spark
schema from the index mapping and reshape each ``_source`` document so the
framework's type coercion can handle it.
"""

import json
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

_SCALAR_TYPES: dict[str, DataType] = {
    "boolean": BooleanType(),
    "binary": BinaryType(),
    "long": LongType(),
    "integer": LongType(),
    "short": LongType(),
    "byte": LongType(),
    "token_count": LongType(),
    # unsigned_long goes up to 2^64 - 1, which does not fit in a signed long.
    "unsigned_long": DecimalType(20, 0),
    "double": DoubleType(),
    "float": DoubleType(),
    "half_float": DoubleType(),
    "scaled_float": DoubleType(),
    "rank_feature": DoubleType(),
    "date": TimestampType(),
    "date_nanos": TimestampType(),
}

_GEO_POINT = StructType(
    [StructField("lat", DoubleType(), True), StructField("lon", DoubleType(), True)]
)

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


def _is_array_field(field: dict, path: str, arrays: frozenset) -> bool:
    return path in arrays and field.get("type") not in _ARRAY_NATIVE_TYPES


def _single_value_type(field: dict, path: str, arrays: frozenset) -> DataType:
    field_type = field.get("type")
    if field_type == "nested":
        struct = properties_to_struct(field.get("properties") or {}, arrays, path)
        return ArrayType(struct if struct.fields else StringType(), True)
    if _is_object(field) and field.get("enabled", True) is not False:
        struct = properties_to_struct(field["properties"], arrays, path)
        return struct if struct.fields else StringType()
    if field_type == "geo_point":
        return _GEO_POINT
    if field_type == "dense_vector":
        return ArrayType(DoubleType(), True)
    if field_type in DATE_TYPES and not has_builtin_date_format(field):
        return StringType()  # custom format: keep the raw value
    # Everything else (keyword, text, ip, version, geo_shape, flattened, ranges,
    # disabled objects, ...) is a string; complex values are JSON-encoded.
    return _SCALAR_TYPES.get(field_type, StringType())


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
    return StructType(
        [
            StructField(name, field_to_spark_type(field, _child_path(path, name), arrays), True)
            for name, field in properties.items()
            if isinstance(field, dict) and field.get("type") not in _SKIPPED_TYPES
        ]
    )


def find_field(properties: dict, path: str, multi_fields: bool = True) -> dict | None:
    """Mapping of a dotted field path through object properties.

    With ``multi_fields``, also follows multi-fields (``title.raw``), which are
    indexed but never part of ``_source``.
    """
    current: Any = {"properties": properties}
    for part in path.split("."):
        props = current.get("properties") or {}
        sub = (current.get("fields") or {}) if multi_fields else {}
        current = props.get(part, sub.get(part))
        if not isinstance(current, dict):
            return None
    return current


def merge_properties(left: dict, right: dict, path: str = "") -> dict:
    """Union of two mappings; raises when the same field has different types."""
    merged = dict(left)
    for name, rfield in right.items():
        lfield = merged.get(name)
        full = f"{path}{name}"
        if lfield is None:
            merged[name] = rfield
            continue
        ltype = lfield.get("type", "object")
        rtype = rfield.get("type", "object")
        if ltype != rtype:
            raise ValueError(
                f"Field '{full}' is mapped as '{ltype}' and '{rtype}' in different "
                "backing indices; target a single index or align the mappings."
            )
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
    while isinstance(value, list):
        if not value:
            return None
        value = value[0]
    return value


def _flatten(value: Any) -> list:
    """Elasticsearch treats ``[[1, 2], 3]`` like ``[1, 2, 3]``."""
    if not isinstance(value, list):
        return [value]
    out: list = []
    for item in value:
        out.extend(_flatten(item))
    return out


def _json(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True, default=str)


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
    return (
        f"{match.group('y')}-{month:02d}-{day:02d}"
        f"T{hour:02d}:{minute:02d}:{second:02d}.{frac}{tz}"
    )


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


def _geo_point(value: Any) -> dict | None:
    """One geo_point from any input format: object, [lon, lat], "lat,lon", WKT, geohash."""
    if _is_coordinate_pair(value):
        return {"lon": float(value[0]), "lat": float(value[1])}
    if isinstance(value, list):
        return _geo_point(value[0]) if value else None
    if isinstance(value, dict):
        if "lat" in value and "lon" in value:
            return {"lat": float(value["lat"]), "lon": float(value["lon"])}
        coords = value.get("coordinates")
        return _geo_point(coords) if isinstance(coords, list) else None
    if isinstance(value, str):
        text = value.strip()
        point = re.fullmatch(
            r"POINT\s*\(\s*(-?[\d.]+)\s+(-?[\d.]+)(?:\s+-?[\d.]+)?\s*\)", text, re.IGNORECASE
        )
        if point:
            return {"lon": float(point.group(1)), "lat": float(point.group(2))}
        parts = text.split(",")
        if len(parts) == 2:
            try:
                return {"lat": float(parts[0]), "lon": float(parts[1])}
            except ValueError:
                return None
        return _decode_geohash(text)
    return None


def _geo_points(value: Any) -> list:
    if _is_coordinate_pair(value) or not isinstance(value, list):
        return [_geo_point(value)]
    return [_geo_point(v) for v in value]


def _normalize_single(value: Any, field: dict, path: str, arrays: frozenset) -> Any:
    """Normalize to the single-value type; lists collapse to their first value."""
    field_type = field.get("type")
    spark_type = _single_value_type(field, path, arrays)
    if isinstance(spark_type, ArrayType):  # nested, dense_vector
        items = value if isinstance(value, list) else [value]
        if isinstance(spark_type.elementType, StructType):
            return [normalize_object(v, field.get("properties") or {}, path, arrays) for v in items]
        if isinstance(spark_type.elementType, StringType):
            return [_to_string(v) for v in items]
        return items
    if field_type == "geo_point":
        return _geo_point(value)
    if isinstance(spark_type, StructType):
        return normalize_object(_first(value), field.get("properties") or {}, path, arrays)
    if isinstance(spark_type, StringType):
        return _to_string(value)
    if field_type in DATE_TYPES:
        return normalize_date(value, field)
    return _first(value)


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
    if not _is_object(field):
        items = _flatten(items)
    return [_normalize_single(v, field, path, arrays) for v in items]


def _expand_dotted(value: dict) -> dict:
    """Turn ``{"user.name": "x"}`` into ``{"user": {"name": "x"}}``, as Elasticsearch does."""
    if not any("." in k for k in value):
        return value
    out: dict[str, Any] = {}
    for key, raw in value.items():
        head, _, rest = key.partition(".")
        if not rest:
            existing = out.get(head)
            if isinstance(existing, dict) and isinstance(raw, dict):
                out[head] = {**raw, **existing}
            else:
                out[head] = raw
            continue
        child = out.get(head)
        if not isinstance(child, dict):
            child = {}
        child = {**child, rest: raw}
        out[head] = child
    return out


def normalize_object(
    value: Any, properties: dict, path: str = "", arrays: frozenset = frozenset()
) -> dict | None:
    """Normalize an object value; non-dicts and empty objects become ``None``."""
    if not isinstance(value, dict) or not value:
        return None
    out: dict[str, Any] = {}
    for name, raw in _expand_dotted(value).items():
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
