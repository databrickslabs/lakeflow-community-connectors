"""Constants and Arrow→Spark type mapping for the LanceDB connector.

LanceDB Cloud tables are **user-defined and fully dynamic** — there is no
fixed object list.  :meth:`list_tables` discovers tables via ``GET /v1/table/``
and :meth:`get_table_schema` derives the Spark schema from
``POST /v1/table/{name}/describe/``; both raise on a non-200 answer rather than
falling back to built-in tables.

Ingestion mode is selected per table via an ``ingestion_type`` table option
(``snapshot`` — the default, ``cdc``, or ``append``):

* ``snapshot`` — full-table scan of the table version pinned at the start of
  the run (no cursor).
* ``cdc`` — incremental microbatches on a user-supplied ``cursor_field``,
  upserted on a user-supplied ``primary_keys``.  ``cdc_with_deletes`` is
  **not** supported: LanceDB exposes no delete/change feed.
* ``append`` — insert-only microbatches on a user-supplied ``cursor_field``
  (a column that only grows for new rows, e.g. ``created_at``); no primary key.

``_rowid`` is LanceDB's row *address* (``fragment_id << 32 | offset``).  It is
unique within a table version but changes when a row is updated or when
compaction rewrites its fragment, so it is only the default merge key for
``snapshot`` (where a changed id is a delete plus an insert in the next
snapshot) and is never used as a ``cdc`` key or an ``append`` watermark.
"""

from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DataType,
    DateType,
    DoubleType,
    FloatType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ----- HTTP / retry policy ---------------------------------------------------

# Retried with exponential backoff (see ``_request_with_retry``).  LanceDB does
# not publish rate limits, so we retry generic transient errors and honour the
# ``Retry-After`` header when present.
RETRIABLE_STATUS_CODES = {429, 500, 502, 503, 504}
MAX_RETRIES = 5
INITIAL_BACKOFF = 1.0  # seconds; doubled after each retry
# Longest wait honoured from a ``Retry-After`` header, so one answer cannot
# stall a run (the retry count bounds the total).
MAX_RETRY_AFTER = 60.0  # seconds
DEFAULT_TIMEOUT = 60  # seconds; every request sets an explicit timeout

# LanceDB's query API is top-K; ``k`` doubles as the page size for full scans.
# Production usage caps a single request near ~10k rows.
DEFAULT_BATCH_SIZE = 1000
MAX_BATCH_SIZE = 10000

# Upper bound on the rows one ``cdc`` / ``append`` ``read_table`` call returns.
# The connector picks the cut on the server-side cursor values before it reads
# the full rows, and keeps every row that shares the cut value, so a batch can
# exceed this when many rows share one cursor value.
DEFAULT_MAX_RECORDS = 1000

# Per-table options the connector reads (the spec's ``external_options_allowlist``).
# On a managed ingestion pipeline the server sends every table's
# ``community_connector_options`` as pipeline-wide Spark options, and its metadata
# read carries no ``tableConfigs``, so ``read_table_metadata`` is called with empty
# table options.  The connector keeps these keys from its constructor options and
# uses them when a call's table options lack them (see
# ``LancedbLakeflowConnect._table_options``).
TABLE_OPTION_KEYS = (
    "columns",
    "batch_size",
    "filter_expression",
    "ingestion_type",
    "cursor_field",
    "primary_keys",
    "max_records_per_batch",
)

# Ingestion modes selectable via the ``ingestion_type`` table option.
VALID_INGESTION_TYPES = ("snapshot", "cdc", "append")

# LanceDB's row address, returned when a query sets ``with_row_id: true``.
# Unique within a table version (uint64 → Spark ``LongType``); used as the
# default ``snapshot`` merge key and as the scan's keyset pagination key.
ROW_ID_COLUMN = "_rowid"
# Page size for the List Tables endpoint (no documented default/max; 100 is a
# previously-validated value carried over from the reference implementation).
LIST_TABLES_LIMIT = 100

# ----- Arrow → Spark type mapping --------------------------------------------


def arrow_type_to_spark_type(arrow_type) -> DataType:
    """Map a LanceDB ``describe`` field type to a Spark ``DataType``.

    The ``type`` value may arrive as a structured object
    (``{"type": "int64"}``, ``{"type": "fixed_size_list", "length": 384}``) or,
    on some SDK/tooling paths, as a flattened string
    (``"fixed_size_list<float32>[384]"``).  Both shapes are handled.
    """
    if isinstance(arrow_type, dict):
        return _dict_arrow_to_spark(arrow_type)
    if isinstance(arrow_type, str):
        return _string_arrow_to_spark(arrow_type)
    return StringType()


def _dict_arrow_to_spark(arrow_type: dict) -> DataType:
    type_name = str(arrow_type.get("type", "")).lower()

    if type_name in ("fixed_size_list", "list", "large_list"):
        element = _list_element_type(arrow_type)
        return ArrayType(element, True)
    if type_name == "struct":
        children = arrow_type.get("fields") or []
        spark_fields = [
            StructField(
                child.get("name", ""),
                arrow_type_to_spark_type(child.get("type", {})),
                child.get("nullable", True),
            )
            for child in children
            if isinstance(child, dict)
        ]
        # Prefer an explicit StructType over MapType (house style); fall back to
        # StringType when the nested field list is unavailable.
        return StructType(spark_fields) if spark_fields else StringType()
    return _scalar_arrow_to_spark(type_name)


def _list_element_type(arrow_type: dict) -> DataType:
    """Resolve the element type of a (fixed-size) list field.

    Embedding columns are numeric; default to ``FloatType`` when the inner type
    is unknown.
    """
    inner = (
        arrow_type.get("value_type") or arrow_type.get("element_type") or arrow_type.get("field")
    )
    # LanceDB Cloud ``describe`` nests the element as
    # ``"fields": [{"name": "item", "type": {"type": "float"}}]``.
    children = arrow_type.get("fields")
    if inner is None and isinstance(children, list) and children:
        if isinstance(children[0], dict):
            inner = children[0].get("type")
    if isinstance(inner, dict):
        # ``inner`` is either a type dict (``{"type": "struct", "fields": [...]}``)
        # or a field wrapper (``{"name": "item", "type": {...}}``).  Pass the
        # whole type dict through so nested element types (struct, list) keep
        # their children; unwrapping ``inner["type"]`` of a type dict would
        # hand the mapper a bare name like ``"struct"`` and lose them.
        nested = inner.get("type")
        return arrow_type_to_spark_type(nested if isinstance(nested, dict) else inner)
    if isinstance(inner, str):
        return _scalar_arrow_to_spark(inner.lower())
    return FloatType()


def _scalar_arrow_to_spark(type_name: str) -> DataType:
    """Map a scalar Arrow type name to a Spark type.

    Integer widths all map to ``LongType`` to avoid overflow (house style).
    """
    if type_name in ("string", "utf8", "large_string", "large_utf8"):
        return StringType()
    if type_name in (
        "int64",
        "long",
        "int32",
        "int16",
        "int8",
        "int",
        "uint32",
        "uint64",
        "uint16",
        "uint8",
    ):
        return LongType()
    if type_name in ("float64", "double"):
        return DoubleType()
    if type_name in ("float32", "float", "float16", "halffloat"):
        return FloatType()
    if type_name in ("bool", "boolean"):
        return BooleanType()
    if type_name in ("binary", "large_binary", "fixed_size_binary"):
        return BinaryType()
    if type_name.startswith("timestamp"):
        return TimestampType()
    if type_name in ("date", "date32", "date64"):
        return DateType()
    # Safe fallback for unrecognized types.
    return StringType()


def _string_arrow_to_spark(arrow_type: str) -> DataType:
    """Map a flattened string Arrow type (e.g. ``fixed_size_list<float32>[384]``)."""
    lowered = arrow_type.lower()
    if "fixed_size_list" in lowered or "list" in lowered:
        if "float64" in lowered or "double" in lowered:
            return ArrayType(DoubleType(), True)
        if "int" in lowered:
            return ArrayType(LongType(), True)
        return ArrayType(FloatType(), True)
    if lowered.startswith("timestamp"):
        return TimestampType()
    return _scalar_arrow_to_spark(lowered)
