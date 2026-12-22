"""Schema inference for KX KDB HDB tables."""

from __future__ import annotations

from typing import List

from databricks.labs.community_connector.sources.kx_kdb.conversion import to_python
from databricks.labs.community_connector.sources.kx_kdb.filesystem import (
    hdb_child_path,
    scan_partition_table,
    validate_hdb_name,
)
from databricks.labs.community_connector.sources.kx_kdb.runtime import (
    PyKxRuntimeConfig,
    prepare_pykx,
)
from databricks.labs.community_connector.sources.kx_kdb.sym_reader import ensure_sym_domain

# Reads one splayed partition directly. Loading the whole HDB would also run
# any q scripts stored in the HDB root.
_SPLAYED_META_Q = "{[p] m:0!meta get hsym p; (string m`c; m`t)}"

# The framework record parser has no ShortType, so bytes and shorts widen to int.
Q_META_TYPE_TO_SPARK = {
    "b": "BooleanType",
    "x": "IntegerType",
    "h": "IntegerType",
    "i": "IntegerType",
    "j": "LongType",
    "e": "FloatType",
    "f": "DoubleType",
    "c": "StringType",
    "s": "StringType",
    "p": "TimestampType",
    "d": "StringType",
    "z": "TimestampType",
    "n": "LongType",
    "u": "StringType",
    "v": "StringType",
    "t": "StringType",
    "g": "StringType",
    "C": "StringType",
}
# A nested column whose rows are q strings (meta type C) stays one string per
# row. Other typed nested columns (meta J, F, P, ...) become arrays of the
# element's scalar type. A mixed general list (blank meta type) has no single
# element type, so each row is stored as JSON text.
_ARRAY_TYPE_PREFIX = "ArrayType("


def nested_element_type(type_char: str) -> str | None:
    """Return the Spark element type of a typed nested q column, or None."""
    if len(type_char) != 1 or not type_char.isupper() or type_char == "C":
        return None
    return Q_META_TYPE_TO_SPARK.get(type_char.lower())


def array_element_type(spark_type: str) -> str | None:
    """Return ``X`` for a ``ArrayType(X)`` column type, or None."""
    text = str(spark_type or "")
    if text.startswith(_ARRAY_TYPE_PREFIX) and text.endswith(")"):
        return text[len(_ARRAY_TYPE_PREFIX) : -1]
    return None


def _unique_column_defs(columns: List[dict]) -> List[dict]:
    """Return column definitions, failing on names that differ only by case.

    q column names are case-sensitive but Spark's are not, so ``Price`` and
    ``price`` cannot both become columns of the target table.
    """
    unique: List[dict] = []
    seen: dict[str, str] = {}
    for column in columns:
        name = str(column.get("name", "")).strip()
        if not name:
            continue
        lowered = name.lower()
        if lowered in seen:
            raise ValueError(
                f"KDB columns {seen[lowered]!r} and {name!r} differ only by case, and "
                "Spark column names are case-insensitive. Rename one of them in the HDB."
            )
        seen[lowered] = name
        column_def = {"name": name, "spark_type": str(column.get("spark_type", "StringType"))}
        if column.get("q_type") is not None:
            column_def["q_type"] = column["q_type"]
        unique.append(column_def)
    return unique


def _clean_type_char(type_char) -> str:
    value = type_char
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("latin1", "ignore")
    text = str(value or "").strip().strip("`").strip()
    if (
        len(text) >= 3
        and text[0] in {"b", "B"}
        and text[1] in {"'", '"'}
        and text[-1] in {"'", '"'}
    ):
        text = text[2:-1]
    text = text.strip().strip("'").strip('"').strip()
    return text[-1] if text else ""


def _map_meta_type_char(type_char) -> str:
    clean = _clean_type_char(type_char)
    element = nested_element_type(clean)
    if element is not None:
        return f"{_ARRAY_TYPE_PREFIX}{element})"
    return Q_META_TYPE_TO_SPARK.get(clean, "StringType")


def infer_schema_from_partition(
    hdb_root_path: str,
    kdb_table_name: str,
    date_partition: str,
    runtime_config: PyKxRuntimeConfig,
) -> List[dict]:
    """Infer column definitions from one splayed KDB date partition."""
    table_path = hdb_child_path(hdb_root_path, date_partition, kdb_table_name)
    if scan_partition_table(hdb_root_path, date_partition, kdb_table_name) is None:
        raise RuntimeError(f"Could not infer schema for {kdb_table_name}: {table_path} is missing")
    kx = prepare_pykx(runtime_config)
    try:
        ensure_sym_domain(kx, hdb_root_path)
        meta = kx.q(_SPLAYED_META_Q, f"{table_path}/")
    except Exception as exc:
        raise RuntimeError(
            f"Could not infer schema for {kdb_table_name} from {table_path}: "
            f"{type(exc).__name__}: {exc}"
        ) from exc

    return _with_date_column(_meta_columns(meta))


def _meta_columns(meta) -> List[dict]:
    value = to_python(meta)
    try:
        raw_names, raw_types = value
    except (TypeError, ValueError):
        raise RuntimeError("KDB meta returned an unexpected shape.") from None

    names = [_text(item) for item in to_python(raw_names)]
    types = _type_chars(to_python(raw_types))
    if len(names) != len(types):
        raise RuntimeError(
            f"KDB meta returned {len(names)} column names and {len(types)} type codes."
        )
    return [
        {
            "name": validate_hdb_name(name, "column name"),
            "spark_type": _map_meta_type_char(type_char),
            "q_type": _clean_type_char(type_char),
        }
        for name, type_char in zip(names, types)
    ]


def _text(value) -> str:
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8")
    return str(value)


def _type_chars(value) -> list[str]:
    if isinstance(value, (bytes, bytearray)):
        return list(value.decode("latin1"))
    if isinstance(value, str):
        return list(value)
    return [_text(item) for item in value]


def _with_date_column(columns: List[dict]) -> List[dict]:
    has_date = any(str(column.get("name", "")).strip().lower() == "date" for column in columns)
    result = []
    if not has_date:
        result.append({"name": "date", "spark_type": "StringType"})
    result.extend(columns)
    return _unique_column_defs(result)


def columns_to_spark_schema(columns: List[dict]):
    """Convert a list of column definitions to a StructType."""
    from pyspark.sql.types import (
        ArrayType,
        BooleanType,
        DoubleType,
        FloatType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    type_map = {
        "BooleanType": BooleanType(),
        "IntegerType": IntegerType(),
        "LongType": LongType(),
        "FloatType": FloatType(),
        "DoubleType": DoubleType(),
        "StringType": StringType(),
        "TimestampType": TimestampType(),
    }

    def spark_type(name: str):
        element = array_element_type(name)
        if element is not None:
            return ArrayType(type_map.get(element, StringType()), containsNull=True)
        return type_map.get(name, StringType())

    fields = []
    # The columns come from infer_schema_from_partition, which already checked
    # that their names are unique.
    for column in columns:
        fields.append(StructField(column["name"], spark_type(column["spark_type"]), nullable=True))
    return StructType(fields)
