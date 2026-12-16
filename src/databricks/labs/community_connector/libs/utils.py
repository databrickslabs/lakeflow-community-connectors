"""Utility functions for data type conversion and parsing."""

import base64
import binascii
import re
from decimal import Decimal, InvalidOperation
from datetime import datetime
from typing import Any, Optional

from pyspark.sql import Row
from pyspark.sql.types import (
    DataType,
    StructType,
    ArrayType,
    MapType,
    StringType,
    IntegerType,
    LongType,
    FloatType,
    DoubleType,
    DecimalType,
    BooleanType,
    DateType,
    TimestampType,
    BinaryType,
    VariantType,
    VariantVal,
)


def _parse_struct(value: Any, field_type: StructType) -> Row:
    """Parse a dictionary into a PySpark Row based on StructType schema."""
    if not isinstance(value, dict):
        raise ValueError(f"Expected a dictionary for StructType, got {type(value)}")
    # Spark Python -> Arrow conversion require missing StructType fields to be assigned None.
    if value == {}:
        raise ValueError(
            "field in StructType cannot be an empty dict. "
            "Please assign None as the default value instead."
        )
    field_dict = {}
    for field in field_type.fields:
        if field.name in value:
            field_dict[field.name] = parse_value(value.get(field.name), field.dataType)
        elif field.nullable:
            field_dict[field.name] = None
        else:
            raise ValueError(f"Field {field.name} is not nullable but not found in the input")
    return Row(**field_dict)


def _parse_array(value: Any, field_type: ArrayType) -> list:
    """Parse a list into a PySpark array based on ArrayType schema."""
    if not isinstance(value, list):
        if field_type.containsNull:
            return [parse_value(value, field_type.elementType)]
        raise ValueError(f"Expected a list for ArrayType, got {type(value)}")
    return [parse_value(v, field_type.elementType) for v in value]


def _parse_map(value: Any, field_type: MapType) -> dict:
    """Parse a dictionary into a PySpark map based on MapType schema."""
    if not isinstance(value, dict):
        raise ValueError(f"Expected a dictionary for MapType, got {type(value)}")
    return {
        parse_value(k, field_type.keyType): parse_value(v, field_type.valueType)
        for k, v in value.items()
    }


def _parse_string(value: Any) -> str:
    """Convert value to string."""
    return str(value)


# Larger exponents would make int() build a huge number before Spark rejects it as
# out of range for IntegerType/LongType.
_MAX_INTEGER_EXPONENT = 1000


def _parse_integer(value: Any) -> int:
    """Convert value to integer, rejecting values with a fractional part.

    Strings are parsed with Decimal rather than float so large integral values such as
    ``"9007199254740993.0"`` keep every digit. A non-integral value raises instead of
    being truncated, since truncation silently changes the value (and can merge
    distinct primary keys).
    """
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not value.is_integer():
            raise ValueError(f"Cannot convert {value} to integer: it has a fractional part")
        return int(value)
    if isinstance(value, str) and value.strip():
        try:
            number = Decimal(value.strip())
        except InvalidOperation as e:
            raise ValueError(f"Cannot convert {value} to integer") from e
        if not number.is_finite() or number.adjusted() > _MAX_INTEGER_EXPONENT:
            raise ValueError(f"Cannot convert {value} to integer")
        if number != number.to_integral_value():
            raise ValueError(f"Cannot convert {value} to integer: it has a fractional part")
        return int(number)
    raise ValueError(f"Cannot convert {value} to integer")


def _parse_float(value: Any) -> float:
    """Convert value to float."""
    return float(value)


def _parse_decimal(value: Any) -> Decimal:
    """Convert value to Decimal."""
    return Decimal(value) if isinstance(value, str) and value.strip() else Decimal(str(value))


def _parse_boolean(value: Any) -> bool:
    """Convert value to boolean."""
    if isinstance(value, str):
        lowered = value.lower()
        if lowered in ("true", "t", "yes", "y", "1"):
            return True
        if lowered in ("false", "f", "no", "n", "0"):
            return False
    return bool(value)


def _parse_date(value: Any) -> datetime.date:
    """Convert value to date."""
    if isinstance(value, str):
        for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%d-%m-%Y", "%Y/%m/%d"):
            try:
                return datetime.strptime(value, fmt).date()
            except ValueError:
                continue
        return datetime.fromisoformat(value).date()
    if isinstance(value, datetime):
        return value.date()
    raise ValueError(f"Cannot convert {value} to date")


def _parse_timestamp(value: Any) -> datetime:
    """Convert value to timestamp."""
    if isinstance(value, str):
        ts_value = value.replace("Z", "+00:00") if value.endswith("Z") else value
        try:
            return datetime.fromisoformat(ts_value)
        except ValueError:
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y/%m/%d %H:%M:%S"):
                try:
                    return datetime.strptime(ts_value, fmt)
                except ValueError:
                    continue
    elif isinstance(value, (int, float)):
        return datetime.fromtimestamp(value)
    elif isinstance(value, datetime):
        return value
    raise ValueError(f"Cannot convert {value} to timestamp")


_BASE64URL_PATTERN = re.compile(r"[A-Za-z0-9_-]*={0,2}")


def _decode_base64(value: str) -> Optional[bytes]:
    """Strictly decode standard base64, then base64url; ``None`` if neither applies.

    Lenient decoding silently drops characters outside the alphabet (base64url ``-``
    and ``_``, for example), returning the wrong bytes. Only ASCII whitespace, as in
    line-wrapped base64, is ignored. A string valid in both alphabets decodes as
    standard base64, as before.
    """
    compact = "".join(value.split())
    try:
        return base64.b64decode(compact, validate=True)
    except ValueError:  # binascii.Error, or non-ASCII input
        pass
    # Unpadded strings and strings without "-" or "_" keep their previous meaning
    # (UTF-8 text unless they are hex), so only clearly base64url values decode here.
    if ("-" in compact or "_" in compact) and _BASE64URL_PATTERN.fullmatch(compact):
        unpadded = compact.rstrip("=")
        try:
            return base64.urlsafe_b64decode(unpadded + "=" * (-len(unpadded) % 4))
        except binascii.Error:
            pass
    return None


def _decode_string_to_bytes(value: str) -> bytes:
    """Decode a string as base64 (standard, then base64url), then hex, then UTF-8."""
    decoded = _decode_base64(value)
    if decoded is not None:
        return decoded
    try:
        return bytes.fromhex(value)
    except ValueError:
        pass
    return value.encode("utf-8")


def _parse_binary(value: Any) -> bytes:
    """Convert value to bytes. Tries base64, then hex, then UTF-8 for strings."""
    if isinstance(value, bytes):
        return value
    if isinstance(value, bytearray):
        return bytes(value)
    if isinstance(value, str):
        return _decode_string_to_bytes(value)
    if isinstance(value, list):
        return bytes(value)
    return str(value).encode("utf-8")


# Mapping of primitive types to their parser functions
_PRIMITIVE_PARSERS = {
    StringType: _parse_string,
    IntegerType: _parse_integer,
    LongType: _parse_integer,
    FloatType: _parse_float,
    DoubleType: _parse_float,
    DecimalType: _parse_decimal,
    BooleanType: _parse_boolean,
    DateType: _parse_date,
    TimestampType: _parse_timestamp,
    BinaryType: _parse_binary,
}


def parse_value(value: Any, field_type: DataType) -> Any:  # pylint: disable=too-many-return-statements
    """
    Converts a JSON value into a PySpark-compatible data type based on the provided field type.
    """
    if value is None:
        return None

    # Handle complex types
    if isinstance(field_type, StructType):
        return _parse_struct(value, field_type)
    if isinstance(field_type, ArrayType):
        return _parse_array(value, field_type)
    if isinstance(field_type, MapType):
        return _parse_map(value, field_type)

    # Handle VariantType
    if isinstance(field_type, VariantType):
        return VariantVal.parseJson(value) if isinstance(value, str) else value

    # Handle primitive types via type-based lookup
    try:
        field_type_class = type(field_type)
        if field_type_class in _PRIMITIVE_PARSERS:
            return _PRIMITIVE_PARSERS[field_type_class](value)

        # Check for custom UDT handling
        if hasattr(field_type, "fromJson"):
            return field_type.fromJson(value)

        raise TypeError(f"Unsupported field type: {field_type}")
    except (ValueError, TypeError) as e:
        raise ValueError(f"Error converting '{value}' ({type(value)}) to {field_type}: {str(e)}")
