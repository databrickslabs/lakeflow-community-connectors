"""Static schema definitions for the Energy Quantified connector.

Schemas are derived from the Energy Quantified REST API (the public
SaaS endpoint at ``https://app.energyquantified.com/api``).  See
``energy_quantified_api_doc.md`` for endpoint references and
per-table edge cases.

Design rules followed by every schema below:
- ``LongType`` everywhere an integer might exceed 32 bits.  None of
  the Energy Quantified counters are routinely large, but the project
  rule is to standardise on ``LongType`` regardless.
- ``StructType`` for shape-stable nested objects (place / subscription)
  rather than ``MapType``.  No genuinely open-ended dicts are present
  in EQ responses, so ``MapType(StringType, StringType)`` is not used.
- Flat top-level columns for everything that participates in a primary
  key.  In particular, ``curve.name`` is hoisted to a top-level
  ``curve_name`` column on every non-``curves`` table so the framework
  (which does not walk nested structs for PKs) can find it.
- All datetimes are stored as ISO 8601 strings; downstream consumers
  can ``CAST(... AS TIMESTAMP)`` per their preferred timezone policy.
  The connector normalises everything to UTC at the wire by passing
  ``timezone=UTC`` on queries.
"""

from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)


# =============================================================================
# Reusable nested struct definitions
# =============================================================================

PLACE_STRUCT = StructType(
    [
        StructField("type", StringType(), True),
        StructField("key", StringType(), True),
        StructField("name", StringType(), True),
        StructField("unit", StringType(), True),
        StructField("fuels", ArrayType(StringType()), True),
        StructField("areas", ArrayType(StringType()), True),
    ]
)

SUBSCRIPTION_STRUCT = StructType(
    [
        StructField("access", StringType(), True),
        StructField("type", StringType(), True),
    ]
)

# Curve provenance: data publisher and free-text notes.  Present on a
# minority of catalog records (null otherwise).
CURVE_DESCRIPTION_STRUCT = StructType(
    [
        StructField("source", StringType(), True),
        StructField("notes", StringType(), True),
    ]
)

# Curve sub-object embedded on timeseries / instance / period / ohlc /
# srmc responses.  Kept slim — the full curve catalog lives in the
# ``curves`` table; here we keep only the fields useful for joins and
# self-describing metadata at the row level.
EMBEDDED_CURVE_STRUCT = StructType(
    [
        StructField("name", StringType(), True),
        StructField("curve_type", StringType(), True),
        StructField("data_type", StringType(), True),
        StructField("area", StringType(), True),
        StructField("frequency", StringType(), True),
        StructField("timezone", StringType(), True),
        StructField("unit", StringType(), True),
        StructField("denominator", StringType(), True),
        StructField("source", StringType(), True),
        StructField("commodity", StringType(), True),
    ]
)

SRMC_OPTIONS_STRUCT = StructType(
    [
        StructField("efficiency", DoubleType(), True),
        StructField("carbon_emissions", DoubleType(), True),
        StructField("api2_tonne_to_mwh", DoubleType(), True),
        StructField("gas_therm_to_mwh", DoubleType(), True),
        StructField("carbon_tax_area", StringType(), True),
    ]
)


# =============================================================================
# Table Schemas
# =============================================================================

TABLE_SCHEMAS: dict[str, StructType] = {
    # ---- /metadata/curves/ catalog ----
    "curves": StructType(
        [
            StructField("name", StringType(), False),
            StructField("curve_type", StringType(), True),
            StructField("data_type", StringType(), True),
            StructField("area", StringType(), True),
            StructField("area_sink", StringType(), True),
            StructField("area_source", StringType(), True),
            StructField("place", PLACE_STRUCT, True),
            StructField("frequency", StringType(), True),
            StructField("timezone", StringType(), True),
            StructField("categories", ArrayType(StringType()), True),
            StructField("unit", StringType(), True),
            StructField("denominator", StringType(), True),
            StructField("source", StringType(), True),
            StructField("commodity", StringType(), True),
            StructField("subscription", SUBSCRIPTION_STRUCT, True),
            StructField("description", CURVE_DESCRIPTION_STRUCT, True),
        ]
    ),
    # ---- /timeseries/{curve_name}/ ----
    # One row per data point with curve name and resolution metadata
    # stamped flat for easy joining.  Scenario ensembles (``s``) are
    # preserved as a nullable array; this is the one place ArrayType
    # is genuinely necessary because the ensemble size is fixed (40).
    "timeseries": StructType(
        [
            StructField("curve_name", StringType(), False),
            StructField("datetime", StringType(), False),
            StructField("value", DoubleType(), True),
            StructField("scenarios", ArrayType(DoubleType()), True),
            StructField("unit", StringType(), True),
            StructField("denominator", StringType(), True),
            StructField("frequency", StringType(), True),
            StructField("timezone", StringType(), True),
            StructField("curve", EMBEDDED_CURVE_STRUCT, True),
            StructField("fetched_at", StringType(), False),
        ]
    ),
    # ---- /instances/{curve_name}/ ----
    # One row per (instance, delivery) tuple.  ``issued`` and ``tag``
    # together identify the forecast issue; ``datetime`` is the
    # delivery timestamp inside the forecast horizon.
    "instances": StructType(
        [
            StructField("curve_name", StringType(), False),
            StructField("issued", StringType(), False),
            StructField("tag", StringType(), False),
            StructField("datetime", StringType(), False),
            StructField("value", DoubleType(), True),
            StructField("unit", StringType(), True),
            StructField("denominator", StringType(), True),
            StructField("frequency", StringType(), True),
            StructField("timezone", StringType(), True),
            StructField("curve", EMBEDDED_CURVE_STRUCT, True),
        ]
    ),
    # ---- /periods/{curve_name}/ ----
    # Open-interval rows.  ``end`` may be null for ongoing periods.
    # Because EQ allows nullable ``end`` we fall back to (curve_name,
    # begin) as the effective PK and surface ``end`` as a regular
    # nullable column.  ``capacity`` is populated for outage curves
    # only.  ``fetched_at`` is the UTC time the connector read the row;
    # it orders revisions of the same period (see TABLE_METADATA).
    "periods": StructType(
        [
            StructField("curve_name", StringType(), False),
            StructField("begin", StringType(), False),
            StructField("end", StringType(), True),
            StructField("value", DoubleType(), True),
            StructField("capacity", DoubleType(), True),
            StructField("unit", StringType(), True),
            StructField("denominator", StringType(), True),
            StructField("timezone", StringType(), True),
            StructField("curve", EMBEDDED_CURVE_STRUCT, True),
            StructField("fetched_at", StringType(), False),
        ]
    ),
    # ---- /ohlc/{curve_name}/ ----
    # Trading-day OHLC rows.  ``product`` is exploded so the PK
    # columns (``traded_at``, ``period``, ``front``, ``delivery``) live
    # at top level — the framework cannot use dotted-path PKs.  The live
    # API returns both ``front`` and ``delivery`` in ``product`` even
    # when the request names only one (checked against a live run,
    # 2026-12-09), so neither key column is null in practice.
    "ohlc": StructType(
        [
            StructField("curve_name", StringType(), False),
            StructField("traded_at", StringType(), False),
            StructField("period", StringType(), False),
            StructField("front", LongType(), True),
            StructField("delivery", StringType(), True),
            StructField("open", DoubleType(), True),
            StructField("high", DoubleType(), True),
            StructField("low", DoubleType(), True),
            StructField("close", DoubleType(), True),
            StructField("settlement", DoubleType(), True),
            StructField("volume", DoubleType(), True),
            StructField("open_interest", DoubleType(), True),
            StructField("unit", StringType(), True),
            StructField("denominator", StringType(), True),
            StructField("curve", EMBEDDED_CURVE_STRUCT, True),
        ]
    ),
    # ---- /srmc/{curve_name}/timeseries/ ----
    # Daily SRMC values for the configured contract.  All PK columns
    # (curve_name / date / period / contract_key) are flat.
    # ``contract_key`` is ``front:<n>`` or ``delivery:<date>`` — see
    # ``TABLE_METADATA["srmc"]``.  ``efficiency`` and
    # ``carbon_emissions`` are hoisted out of the response ``options``
    # block for auditability while the full struct is retained too.
    "srmc": StructType(
        [
            StructField("curve_name", StringType(), False),
            StructField("date", StringType(), False),
            StructField("value", DoubleType(), True),
            StructField("period", StringType(), False),
            StructField("contract_key", StringType(), False),
            StructField("front", LongType(), True),
            StructField("delivery", StringType(), True),
            StructField("efficiency", DoubleType(), True),
            StructField("carbon_emissions", DoubleType(), True),
            StructField("unit", StringType(), True),
            StructField("denominator", StringType(), True),
            StructField("frequency", StringType(), True),
            StructField("timezone", StringType(), True),
            StructField("options", SRMC_OPTIONS_STRUCT, True),
            StructField("curve", EMBEDDED_CURVE_STRUCT, True),
        ]
    ),
}


# =============================================================================
# Table Metadata
# =============================================================================
#
# ``primary_keys`` lists flat top-level columns.  Dotted paths are not
# permitted by the framework, so anything nested has been hoisted in
# the schema above.

TABLE_METADATA: dict[str, dict] = {
    "curves": {
        "primary_keys": ["name"],
        "ingestion_type": "snapshot",
    },
    "timeseries": {
        "primary_keys": ["curve_name", "datetime"],
        # cdc with a lookback, like ``periods``: forecast and actual
        # values can be revised or published late, so recent days are
        # re-read and the newest read (``fetched_at``) wins.
        "cursor_field": "fetched_at",
        "ingestion_type": "cdc",
    },
    "instances": {
        "primary_keys": ["curve_name", "issued", "tag", "datetime"],
        "cursor_field": "issued",
        "ingestion_type": "append",
    },
    "periods": {
        "primary_keys": ["curve_name", "begin"],
        # The framework uses ``cursor_field`` as the CDC ``sequence_by``.
        # A revised period keeps its ``begin``, so sequencing on
        # ``begin`` would tie old and new versions; ``fetched_at``
        # (UTC read time) makes the newest read win.  The read range
        # itself is still driven by ``begin`` (RANGE_TABLE_TIME_FIELDS).
        "cursor_field": "fetched_at",
        "ingestion_type": "cdc",
    },
    "ohlc": {
        "primary_keys": ["curve_name", "traded_at", "period", "front", "delivery"],
        "cursor_field": "traded_at",
        "ingestion_type": "append",
    },
    "srmc": {
        # Neither `front` nor `delivery` is a PK column. The SRMC API's
        # `contract` block only includes whichever of the two the caller
        # queried with, so the other is null, and a null key value never
        # compares equal, which breaks de-duplication on the key.
        # `contract_key` is always populated (`front:<n>` when queried by
        # front, `delivery:<date>` when queried by delivery), so both
        # query styles produce valid, distinct keys.
        "primary_keys": ["curve_name", "date", "period", "contract_key"],
        "cursor_field": "date",
        "ingestion_type": "append",
    },
}


SUPPORTED_TABLES: list[str] = list(TABLE_SCHEMAS.keys())


# =============================================================================
# Endpoint classification
# =============================================================================

# Range-query (begin/end) tables and the record field that places each
# row in time.  This is the single list of range tables: the connector
# dispatches reads from it, and these are the tables split across
# partitions.  ``instances`` uses a backward-walking cursor and
# ``curves`` is a single paginated catalog; both stay on the single-
# driver path.
RANGE_TABLE_TIME_FIELDS: dict[str, str] = {
    "timeseries": "datetime",
    "periods": "begin",
    "ohlc": "traded_at",
    "srmc": "date",
}
PARTITIONED_TABLES: frozenset[str] = frozenset(RANGE_TABLE_TIME_FIELDS)


# =============================================================================
# Retry & request constants
# =============================================================================

# Energy Quantified's public SDK retries on connection / 5xx errors,
# not on 429.  The connector also retries 429 (fair-use throttling),
# honouring ``Retry-After``, alongside 5xx, dropped connections and
# read timeouts, with exponential backoff + jitter.
RETRIABLE_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})
MAX_RETRIES = 5

# Upper bound on one wait before a retry, including an honoured
# ``Retry-After`` (a longer server-requested wait is cut to this).
MAX_RETRY_AFTER_SECONDS = 300.0

INITIAL_BACKOFF = 1.0  # seconds; doubled after each retry
REQUEST_CONNECT_TIMEOUT = 5
REQUEST_READ_TIMEOUT = 30

# Proactive rate limiting.  The official SDK enforces ~15 req/s by
# sleeping 0.0667s between calls; the connector replicates this so a
# single Spark driver can't out-shoot Energy Quantified's per-account
# quota.  Per-executor pacing is independent because each partition
# constructs its own client.
MIN_INTERVAL_BETWEEN_REQUESTS = 0.0667  # seconds (~15 req/s)


# =============================================================================
# Defaults
# =============================================================================

API_BASE_URL = "https://app.energyquantified.com/api"

# Default lookback window for ``periods`` (a CDC table) when no
# explicit ``lookback_days`` is provided.  EQ periods can be revised
# (notably outages), so we re-scan a small recent window to catch
# updates.  Seven days matches the recommendation in the api_doc.
DEFAULT_LOOKBACK_DAYS = 7

# CDC range tables re-read ``lookback_days`` before a saved cursor.
LOOKBACK_TABLES: frozenset[str] = frozenset({"periods", "timeseries"})

# ``instances`` per-tag marks: a mark more than this many days behind the
# newest one is dropped, so the query floor never trails further than
# this.  Tune with the ``tag_max_age_days`` table option.
DEFAULT_TAG_MAX_AGE_DAYS = 7

# ``instances``: the query floor sits this far below the oldest kept tag
# mark.  EQ publishes tags of one issue time separately, hours apart, so
# a tag first seen at (or just after) the oldest mark is still read; the
# per-tag marks skip the instances already read in that margin.
INSTANCES_PUBLISH_MARGIN_DAYS = 1

# CDC range tables that may read past today (``forward_days``): values
# dated in the future (weather and scenario curves) are re-read on each
# run that reaches today and merge on ``fetched_at``.
FORWARD_TABLES: frozenset[str] = frozenset({"periods", "timeseries"})
DEFAULT_FORWARD_DAYS = 0
MAX_FORWARD_DAYS = 366

# Default partition window for range-query tables.  Each partition
# covers up to this many days of data; tune via the
# ``partition_days`` table option per workload.
DEFAULT_PARTITION_DAYS = 30

# Default initial start date for range-query tables when the user has
# not supplied ``start_date`` AND no checkpoint exists.  EQ's trial
# accounts are capped at 30 days, paying accounts at full history;
# 30 days is a safe default that works for both.
DEFAULT_INITIAL_LOOKBACK_DAYS = 30

# First-sync probe window for ``ohlc``: a range this long with no
# trades suggests ``start_date`` is outside the subscription's history
# (``/ohlc/`` returns an empty 200 there, not an error), so the
# connector logs a warning.
OHLC_HISTORY_PROBE_DAYS = 7

# Catalog page size.  EQ's own default is 50; the live API accepts
# only 10-250 and returns 400 "Must be a number between 10 and 250"
# otherwise (verified 2026-12-09).  Use the maximum to minimise
# round trips; user values are clamped into range.
MIN_CURVES_PAGE_SIZE = 10
MAX_CURVES_PAGE_SIZE = 250
DEFAULT_CURVES_PAGE_SIZE = MAX_CURVES_PAGE_SIZE

# Per-call instance list cap.  EQ docs cap this at 25 (or 10 with
# ensembles); the connector uses 25 and walks backward via
# ``issued-at-latest`` for incremental reads.
DEFAULT_INSTANCES_LIMIT = 25
MAX_INSTANCES_LIMIT = 25

# Default ``max_records_per_batch`` for ``instances``.  Each batch is
# held in memory on the driver before it is returned, so a first sync
# over a long ``start_date`` must not read the whole window at once.
# ``max_records_per_batch=0`` removes the cap.
DEFAULT_INSTANCES_MAX_RECORDS = 50_000

# Default ``max_records_per_batch`` for the range tables on the
# single-driver path (``read_table``); a batch holds whole windows.
# Partitioned reads are sized by ``partition_days`` instead.
DEFAULT_RANGE_MAX_RECORDS = 50_000
