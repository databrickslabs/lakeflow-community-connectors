"""Static schema and metadata definitions for the Klaviyo connector.

Schemas were derived from Klaviyo JSON:API revision ``2024-10-15`` and
are checked against the pinned revision ``2026-07-15`` by the live drift
report.  See ``klaviyo_api_doc.md`` for field references and
per-table edge cases.

Schema design choices
---------------------

* **Flatten the JSON:API envelope.**  Klaviyo wraps records as
  ``{"type", "id", "attributes": {...}, "relationships": {...}}``.
  We hoist ``id`` and ``type`` to the top level alongside every
  attribute field, so primary keys (``id``) are flat top-level columns
  and don't carry dotted paths.  The runtime engine requires PKs to be
  flat names.

* **``StructType`` for shape-stable nested objects.**  Things like
  ``location`` on profiles, ``audiences`` / ``send_options`` on
  campaigns, and ``integration`` on metrics have a documented closed
  set of fields and merit explicit ``StructType``.

* **``VariantType``** for the free-form JSON objects whose schema
  cannot be pinned: ``event_properties`` on events, ``properties`` on
  profiles and ``definition`` (a nested condition tree) on segments.
  A string map would turn nested values, lists and booleans into
  Python text (``{'a': 1}``, ``True``), which is not JSON; a variant
  keeps them queryable (``event_properties:$value::double``).  The
  connector sends them as JSON strings and the framework converts them.

* **No dotted PKs.**  All primary keys are flat top-level columns.

* **Datetimes as ``StringType``.**  Klaviyo emits ISO 8601 RFC 3339
  strings; we store them as strings and let downstream consumers cast.
  This matches the Shopify and Alchemy connectors in this repo.

* **``LongType``** for integer fields (e.g. ``timestamp`` on events
  in Unix-epoch-seconds).  ``IntegerType`` is too small for some
  numeric IDs and timestamps.
"""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
    VariantType,
)


# =============================================================================
# Reusable nested struct definitions
# =============================================================================

# profiles.location — closed-set address-shape object.
PROFILE_LOCATION_STRUCT = StructType(
    [
        StructField("address1", StringType(), True),
        StructField("address2", StringType(), True),
        StructField("city", StringType(), True),
        StructField("country", StringType(), True),
        StructField("region", StringType(), True),
        StructField("zip", StringType(), True),
        StructField("timezone", StringType(), True),
        # API emits these as strings despite being numeric — match the
        # API shape and let downstream cast if desired.
        StructField("latitude", StringType(), True),
        StructField("longitude", StringType(), True),
        StructField("ip", StringType(), True),
    ]
)

# campaigns.audiences — list-of-ID arrays.
CAMPAIGN_AUDIENCES_STRUCT = StructType(
    [
        StructField("included", ArrayType(StringType()), True),
        StructField("excluded", ArrayType(StringType()), True),
    ]
)

# campaigns.send_options — boolean flags.
CAMPAIGN_SEND_OPTIONS_STRUCT = StructType(
    [
        StructField("use_smart_sending", BooleanType(), True),
        StructField("ignore_unsubscribes", BooleanType(), True),
    ]
)

# campaigns.tracking_options.custom_tracking_params[*]
#
# Verified live against API revision 2024-10-15: the field is
# ``custom_tracking_params``, not ``utm_params``.  Each entry has
# ``type`` ("static" or "dynamic") and ``value``; ``name`` is only
# present on dynamic entries.  We keep ``name`` nullable to cover both.
CUSTOM_TRACKING_PARAM_STRUCT = StructType(
    [
        StructField("type", StringType(), True),
        StructField("name", StringType(), True),
        StructField("value", StringType(), True),
    ]
)

# campaigns.tracking_options — booleans plus optional tracking-param array.
#
# Verified live: the boolean field is ``add_tracking_params`` (not
# ``is_add_utm``) and the array field is ``custom_tracking_params``
# (not ``utm_params``).  The Klaviyo docs mis-document this; the real
# response shape comes straight from the 2024-10-15 cassette.
CAMPAIGN_TRACKING_OPTIONS_STRUCT = StructType(
    [
        StructField("add_tracking_params", BooleanType(), True),
        StructField(
            "custom_tracking_params",
            ArrayType(CUSTOM_TRACKING_PARAM_STRUCT),
            True,
        ),
        StructField("is_tracking_clicks", BooleanType(), True),
        StructField("is_tracking_opens", BooleanType(), True),
    ]
)

# campaigns.send_strategy.options_static
CAMPAIGN_SEND_STRATEGY_OPTIONS_STATIC_STRUCT = StructType(
    [
        StructField("datetime", StringType(), True),
        StructField("is_local", BooleanType(), True),
        StructField("send_past_recipients_immediately", BooleanType(), True),
    ]
)

# campaigns.send_strategy.options_throttled
CAMPAIGN_SEND_STRATEGY_OPTIONS_THROTTLED_STRUCT = StructType(
    [
        StructField("datetime", StringType(), True),
        StructField("throttle_percentage", LongType(), True),
    ]
)

# campaigns.send_strategy.options_sto (send-time optimization)
CAMPAIGN_SEND_STRATEGY_OPTIONS_STO_STRUCT = StructType(
    [
        StructField("date", StringType(), True),
    ]
)

# campaigns.send_strategy.options (revision 2025-01-15 and later; static only)
CAMPAIGN_SEND_STRATEGY_OPTIONS_STRUCT = StructType(
    [
        StructField("is_local", BooleanType(), True),
        StructField("send_past_recipients_immediately", BooleanType(), True),
    ]
)

# campaigns.send_strategy
#
# The shape depends on the revision, and ``api_revision`` can be pinned,
# so this struct holds both; each revision fills its own fields and
# leaves the others null.
#
# * 2024-10-15 (verified live): ``method`` selects one of
#   ``options_static`` / ``options_throttled`` / ``options_sto``; the
#   inactive ones are present but null.
# * 2026-07-15 (verified live, and Klaviyo's OpenAPI spec for that
#   revision): flat by method — ``datetime`` (static, throttled),
#   ``options`` (static: ``is_local``, ``send_past_recipients_immediately``),
#   ``throttle_percentage`` (throttled) and ``date`` (smart_send_time).
CAMPAIGN_SEND_STRATEGY_STRUCT = StructType(
    [
        StructField("method", StringType(), True),
        StructField("datetime", StringType(), True),
        StructField("date", StringType(), True),
        StructField("throttle_percentage", LongType(), True),
        StructField("options", CAMPAIGN_SEND_STRATEGY_OPTIONS_STRUCT, True),
        StructField(
            "options_static",
            CAMPAIGN_SEND_STRATEGY_OPTIONS_STATIC_STRUCT,
            True,
        ),
        StructField(
            "options_throttled",
            CAMPAIGN_SEND_STRATEGY_OPTIONS_THROTTLED_STRUCT,
            True,
        ),
        StructField(
            "options_sto",
            CAMPAIGN_SEND_STRATEGY_OPTIONS_STO_STRUCT,
            True,
        ),
    ]
)

# metrics.integration — sub-object identifying the source integration.
#
# Verified live against API revision 2024-10-15: the response includes
# ``object`` (constant ``"integration"``) and ``key`` (slug, e.g.
# ``"klaviyo"``) alongside ``id``, ``name``, ``category``.
METRIC_INTEGRATION_STRUCT = StructType(
    [
        StructField("object", StringType(), True),
        StructField("id", StringType(), True),
        StructField("key", StringType(), True),
        StructField("name", StringType(), True),
        StructField("category", StringType(), True),
    ]
)


# =============================================================================
# Table schemas
# =============================================================================
#
# Each table's record shape after the connector flattens the JSON:API
# envelope.  The connector hoists ``id`` and ``type`` from the outer
# wrapper and unwraps every key under ``attributes`` to the top level.
# Relationship IDs (where the api_doc documents them) are added as
# discrete columns.

TABLE_SCHEMAS: dict[str, StructType] = {
    # ----- profiles ----------------------------------------------------- #
    "profiles": StructType(
        [
            StructField("id", StringType(), False),
            StructField("type", StringType(), True),
            StructField("email", StringType(), True),
            StructField("phone_number", StringType(), True),
            StructField("external_id", StringType(), True),
            # Verified live: ``anonymous_id`` is returned alongside
            # ``external_id`` on the 2024-10-15 revision.
            StructField("anonymous_id", StringType(), True),
            StructField("first_name", StringType(), True),
            StructField("last_name", StringType(), True),
            StructField("organization", StringType(), True),
            StructField("locale", StringType(), True),
            StructField("title", StringType(), True),
            StructField("image", StringType(), True),
            StructField("created", StringType(), True),
            StructField("updated", StringType(), True),
            StructField("last_event_date", StringType(), True),
            StructField("location", PROFILE_LOCATION_STRUCT, True),
            # ``properties`` is an open-ended user-defined object (values
            # can be nested, lists or booleans) — a variant keeps it JSON.
            StructField("properties", VariantType(), True),
        ]
    ),
    # ----- events ------------------------------------------------------- #
    "events": StructType(
        [
            StructField("id", StringType(), False),
            StructField("type", StringType(), True),
            # Unix epoch seconds — LongType to be safe.
            StructField("timestamp", LongType(), True),
            StructField("datetime", StringType(), True),
            StructField("uuid", StringType(), True),
            # event_properties is an arbitrary (often nested) per-event
            # payload; a variant keeps nested values queryable.
            StructField("event_properties", VariantType(), True),
            # Hoisted relationship FKs.
            StructField("profile_id", StringType(), True),
            StructField("metric_id", StringType(), True),
        ]
    ),
    # ----- lists -------------------------------------------------------- #
    "lists": StructType(
        [
            StructField("id", StringType(), False),
            StructField("type", StringType(), True),
            StructField("name", StringType(), True),
            StructField("created", StringType(), True),
            StructField("updated", StringType(), True),
            StructField("opt_in_process", StringType(), True),
        ]
    ),
    # ----- campaigns ---------------------------------------------------- #
    "campaigns": StructType(
        [
            StructField("id", StringType(), False),
            StructField("type", StringType(), True),
            # Channel is hoisted from the queried filter so callers can
            # join / partition by it without re-parsing ``messages``.
            StructField("channel", StringType(), True),
            StructField("name", StringType(), True),
            StructField("status", StringType(), True),
            StructField("archived", BooleanType(), True),
            StructField("audiences", CAMPAIGN_AUDIENCES_STRUCT, True),
            StructField("send_options", CAMPAIGN_SEND_OPTIONS_STRUCT, True),
            StructField(
                "tracking_options",
                CAMPAIGN_TRACKING_OPTIONS_STRUCT,
                True,
            ),
            StructField("send_strategy", CAMPAIGN_SEND_STRATEGY_STRUCT, True),
            StructField("created_at", StringType(), True),
            StructField("scheduled_at", StringType(), True),
            StructField("updated_at", StringType(), True),
            StructField("send_time", StringType(), True),
        ]
    ),
    # ----- metrics ------------------------------------------------------ #
    "metrics": StructType(
        [
            StructField("id", StringType(), False),
            StructField("type", StringType(), True),
            StructField("name", StringType(), True),
            StructField("created", StringType(), True),
            StructField("updated", StringType(), True),
            StructField("integration", METRIC_INTEGRATION_STRUCT, True),
        ]
    ),
    # ----- flows -------------------------------------------------------- #
    "flows": StructType(
        [
            StructField("id", StringType(), False),
            StructField("type", StringType(), True),
            StructField("name", StringType(), True),
            StructField("status", StringType(), True),
            StructField("archived", BooleanType(), True),
            StructField("created", StringType(), True),
            StructField("updated", StringType(), True),
            StructField("trigger_type", StringType(), True),
        ]
    ),
    # ----- segments ----------------------------------------------------- #
    "segments": StructType(
        [
            StructField("id", StringType(), False),
            StructField("type", StringType(), True),
            StructField("name", StringType(), True),
            # ``definition`` is a nested condition tree of arbitrary
            # shape — a variant keeps the tree queryable.
            StructField("definition", VariantType(), True),
            StructField("created", StringType(), True),
            StructField("updated", StringType(), True),
            StructField("is_active", BooleanType(), True),
            StructField("is_processing", BooleanType(), True),
            StructField("is_starred", BooleanType(), True),
        ]
    ),
    # ----- templates ---------------------------------------------------- #
    "templates": StructType(
        [
            StructField("id", StringType(), False),
            StructField("type", StringType(), True),
            StructField("name", StringType(), True),
            StructField("editor_type", StringType(), True),
            StructField("html", StringType(), True),
            StructField("text", StringType(), True),
            StructField("amp", StringType(), True),
            StructField("created", StringType(), True),
            StructField("updated", StringType(), True),
        ]
    ),
}


# =============================================================================
# Table metadata — ingestion type, PK, cursor
# =============================================================================
#
# Per api_doc:
#   - profiles   cdc       cursor=updated
#   - events     cdc       cursor=datetime  (time windows + lookback)
#   - lists      cdc       cursor=updated  (greater-than-only filter)
#   - campaigns  cdc       cursor=updated_at  (channel fan-out)
#   - metrics    snapshot  (no time filter available)
#   - flows      cdc       cursor=updated
#   - segments   cdc       cursor=updated  (greater-than-only filter)
#   - templates  cdc       cursor=updated

TABLE_METADATA: dict[str, dict] = {
    "profiles": {
        "primary_keys": ["id"],
        "cursor_field": "updated",
        "ingestion_type": "cdc",
    },
    "events": {
        "primary_keys": ["id"],
        "cursor_field": "datetime",
        "ingestion_type": "cdc",
    },
    "lists": {
        "primary_keys": ["id"],
        "cursor_field": "updated",
        "ingestion_type": "cdc",
    },
    "campaigns": {
        "primary_keys": ["id"],
        "cursor_field": "updated_at",
        "ingestion_type": "cdc",
    },
    "metrics": {
        "primary_keys": ["id"],
        "ingestion_type": "snapshot",
    },
    "flows": {
        "primary_keys": ["id"],
        "cursor_field": "updated",
        "ingestion_type": "cdc",
    },
    "segments": {
        "primary_keys": ["id"],
        "cursor_field": "updated",
        "ingestion_type": "cdc",
    },
    "templates": {
        "primary_keys": ["id"],
        "cursor_field": "updated",
        "ingestion_type": "cdc",
    },
}


SUPPORTED_TABLES: list[str] = list(TABLE_SCHEMAS.keys())


# =============================================================================
# Per-table API hints
# =============================================================================
#
# Centralises the per-table API quirks the connector consults at runtime.
# Kept in the schemas module so all the source-shape knowledge lives in
# one place.

# Maximum page size the Klaviyo API allows per endpoint.
#
# A value of 0 means the endpoint rejects the ``page[size]`` parameter
# at runtime — the connector omits it for those tables and lets the
# server pick its own page size.  Verified live against the 2024-10-15
# API revision: both ``metrics`` and ``campaigns`` return HTTP 400
# ``'page_size' is not a valid field for the resource 'metric'/'campaign'``
# when ``page[size]`` is supplied.  This contradicts the older
# documentation entries for those endpoints but matches reality.  Both
# still support cursor pagination via ``page[cursor]``.
MAX_PAGE_SIZE: dict[str, int] = {
    "profiles": 100,
    "events": 1000,
    "lists": 10,
    "campaigns": 0,
    "metrics": 0,
    "flows": 50,
    "segments": 10,
    "templates": 10,
}

# Filter dialects (verified live on revision 2024-10-15): ``profiles``,
# ``lists`` and ``segments`` reject ``greater-or-equal`` on ``updated``
# (HTTP 400 "Allowed operators are greater-than[, less-than]"); the
# other cursor tables accept it.  Either way the connector asks for a
# superset (one second below the cursor for ``greater-than``) and
# filters exactly client-side, skipping ids already emitted at the
# cursor timestamp.
GREATER_THAN_ONLY_TABLES: frozenset[str] = frozenset({"profiles", "lists", "segments"})

# A single-driver batch must be read in full before its offset is known,
# so bound it by default; later batches continue from the offset.
DEFAULT_MAX_RECORDS_PER_BATCH = 10_000

# The offset keeps every id emitted at the cursor timestamp, so ties are
# never lost or repeated.  Above this many ids at one timestamp the
# connector logs a warning, because the offset grows with that count.
SEEN_IDS_WARN_THRESHOLD = 1_000

# Klaviyo can record events with a back-dated ``datetime``.  ``events``
# is a CDC table (merged on ``id``), so after a read reaches the init
# time the next one re-reads this many seconds before the cursor to pick
# up late arrivals; re-read rows merge harmlessly.
EVENTS_DEFAULT_LOOKBACK_SECONDS = 3600

# ``events`` reads (both paths): window size, and the most windows one
# microbatch covers, counted after the lookback (the next microbatch
# continues where it stopped).
EVENTS_DEFAULT_WINDOW_SECONDS = 86400
EVENTS_MAX_WINDOWS_PER_BATCH = 500

# A batch read of ``events`` (no offsets) plans every window from the
# first start to the init time at once.  Above this many windows the read
# raises (naming ``window_seconds`` / ``start_timestamp``) instead of
# planning millions of partitions on the driver.  10,000 one-day windows
# is over 27 years.
EVENTS_MAX_BATCH_WINDOWS = 10_000

# ``campaigns`` reads (both paths): ``updated_at`` window size, and the
# most windows one microbatch covers.  ``read_table`` also stops after
# the window that reaches ``max_records_per_batch``.
CAMPAIGNS_WINDOW_SECONDS = 30 * 86400
CAMPAIGNS_MAX_WINDOWS_PER_BATCH = 12

# ``campaigns`` is a CDC table (merged on ``id``).  After a read reaches
# the init time, the next one re-reads this many seconds before the
# cursor, so an update stamped just before the init time but visible to
# the API only after its window was read is still picked up.
CAMPAIGNS_DEFAULT_LOOKBACK_SECONDS = 300

# Channel values the connector fans-out over for ``campaigns``.  The
# Klaviyo API requires a ``messages.channel`` filter on every campaigns
# request, so the connector issues one request per channel and unions
# the results.
#
# Revision 2024-10-15 accepted only ``email`` and ``sms`` (verified live:
# ``mobile_push`` returned HTTP 400).  Push campaigns were added in
# revision 2025-01-15, so on the pinned revision (``2026-07-15``) the
# filter takes ``mobile_push`` too.  Revision 2026-10-15 drops the channel
# filter (omnichannel campaigns); moving to it needs a campaigns rewrite.
CAMPAIGN_CHANNELS: tuple[str, ...] = ("email", "sms", "mobile_push")

# The first revision whose campaigns filter accepts ``mobile_push``.
PUSH_CAMPAIGNS_REVISION = "2025-01-15"


def campaign_channels(revision: str) -> tuple[str, ...]:
    """The channels to read on ``revision`` (``YYYY-MM-DD``, maybe ``.pre``).

    A pinned revision before ``PUSH_CAMPAIGNS_REVISION`` rejects
    ``mobile_push`` with HTTP 400, so it reads ``email`` and ``sms`` only.
    """
    if revision[:10] < PUSH_CAMPAIGNS_REVISION:
        return tuple(c for c in CAMPAIGN_CHANNELS if c != "mobile_push")
    return CAMPAIGN_CHANNELS

# Per-table cursor field (after flattening), derived from
# ``TABLE_METADATA`` so the two cannot drift.  Requests sort by the same
# field (``sort=<cursor field>``).
CURSOR_FIELD: dict[str, str] = {
    table: meta["cursor_field"] for table, meta in TABLE_METADATA.items() if "cursor_field" in meta
}
