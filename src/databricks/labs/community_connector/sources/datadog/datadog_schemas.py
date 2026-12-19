"""Static schemas, metadata and request configuration for the Datadog connector."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

_STR = StringType()
_LONG = LongType()
_BOOL = BooleanType()
_TS = TimestampType()

# Free-form objects are stored as JSON strings (see JSON_FIELDS).
_CREATOR = StructType(
    [
        StructField("email", _STR, True),
        StructField("handle", _STR, True),
        StructField("name", _STR, True),
    ]
)

_NAME_IMAGE = StructType(
    [
        StructField("name", _STR, True),
        StructField("image_48_px", _STR, True),
    ]
)

TABLE_SCHEMAS: dict[str, StructType] = {
    "monitors": StructType(
        [
            StructField("id", _LONG, False),
            StructField("name", _STR, True),
            StructField("type", _STR, True),
            StructField("query", _STR, True),
            StructField("message", _STR, True),
            StructField("tags", ArrayType(_STR), True),
            StructField("priority", _LONG, True),
            StructField("created", _TS, True),
            StructField("modified", _TS, True),
            StructField("deleted", _TS, True),
            StructField("multi", _BOOL, True),
            StructField("overall_state", _STR, True),
            StructField("draft_status", _STR, True),
            StructField("restricted_roles", ArrayType(_STR), True),
            StructField("creator", _CREATOR, True),
            StructField(
                "matching_downtimes",
                ArrayType(
                    StructType(
                        [
                            StructField("id", _LONG, True),
                            StructField("scope", ArrayType(_STR), True),
                            StructField("start", _LONG, True),
                            StructField("end", _LONG, True),
                        ]
                    )
                ),
                True,
            ),
            StructField(
                "assets",
                ArrayType(
                    StructType(
                        [
                            StructField("category", _STR, True),
                            StructField("name", _STR, True),
                            StructField("resource_key", _STR, True),
                            StructField("resource_type", _STR, True),
                            StructField("url", _STR, True),
                        ]
                    )
                ),
                True,
            ),
            StructField("state", _STR, True),
            StructField("options", _STR, True),
        ]
    ),
    "dashboards": StructType(
        [
            StructField("id", _STR, False),
            StructField("title", _STR, True),
            StructField("description", _STR, True),
            StructField("author_handle", _STR, True),
            StructField("created_at", _TS, True),
            StructField("modified_at", _TS, True),
            StructField("url", _STR, True),
            StructField("is_read_only", _BOOL, True),
            StructField("layout_type", _STR, True),
        ]
    ),
    "incidents": StructType(
        [
            StructField("id", _STR, False),
            StructField("type", _STR, True),
            StructField(
                "attributes",
                StructType(
                    [
                        StructField("public_id", _LONG, True),
                        StructField("title", _STR, True),
                        StructField("state", _STR, True),
                        StructField("severity", _STR, True),
                        StructField("visibility", _STR, True),
                        StructField("created", _TS, True),
                        StructField("declared", _TS, True),
                        StructField("detected", _TS, True),
                        StructField("modified", _TS, True),
                        StructField("resolved", _TS, True),
                        StructField("archived", _TS, True),
                        StructField("customer_impacted", _BOOL, True),
                        StructField("customer_impact_scope", _STR, True),
                        StructField("customer_impact_start", _TS, True),
                        StructField("customer_impact_end", _TS, True),
                        StructField("customer_impact_duration", _LONG, True),
                        StructField("time_to_detect", _LONG, True),
                        StructField("time_to_internal_response", _LONG, True),
                        StructField("time_to_repair", _LONG, True),
                        StructField("time_to_resolve", _LONG, True),
                        StructField("case_id", _LONG, True),
                        StructField("declared_by", _NAME_IMAGE, True),
                        StructField("declared_by_uuid", _STR, True),
                        StructField("non_datadog_creator", _NAME_IMAGE, True),
                        StructField(
                            "notification_handles",
                            ArrayType(
                                StructType(
                                    [
                                        StructField("display_name", _STR, True),
                                        StructField("handle", _STR, True),
                                    ]
                                )
                            ),
                            True,
                        ),
                        StructField("incident_type_uuid", _STR, True),
                        StructField("is_test", _BOOL, True),
                        StructField("fields", _STR, True),
                    ]
                ),
                True,
            ),
            StructField("relationships", _STR, True),
        ]
    ),
    "service_level_objectives": StructType(
        [
            StructField("id", _STR, False),
            StructField("name", _STR, True),
            StructField("description", _STR, True),
            StructField("type", _STR, True),
            StructField("tags", ArrayType(_STR), True),
            StructField("groups", ArrayType(_STR), True),
            StructField("monitor_ids", ArrayType(_LONG), True),
            StructField("monitor_tags", ArrayType(_STR), True),
            StructField(
                "query",
                StructType(
                    [
                        StructField("numerator", _STR, True),
                        StructField("denominator", _STR, True),
                    ]
                ),
                True,
            ),
            StructField("sli_specification", _STR, True),
            StructField(
                "thresholds",
                ArrayType(
                    StructType(
                        [
                            StructField("timeframe", _STR, True),
                            StructField("target", DoubleType(), True),
                            StructField("target_display", _STR, True),
                            StructField("warning", DoubleType(), True),
                            StructField("warning_display", _STR, True),
                        ]
                    )
                ),
                True,
            ),
            StructField("timeframe", _STR, True),
            StructField("target_threshold", DoubleType(), True),
            StructField("warning_threshold", DoubleType(), True),
            StructField("created_at", _LONG, True),
            StructField("modified_at", _LONG, True),
            StructField("creator", _CREATOR, True),
        ]
    ),
    "users": StructType(
        [
            StructField("id", _STR, False),
            StructField("type", _STR, True),
            StructField(
                "attributes",
                StructType(
                    [
                        StructField("uuid", _STR, True),
                        StructField("email", _STR, True),
                        StructField("handle", _STR, True),
                        StructField("name", _STR, True),
                        StructField("title", _STR, True),
                        StructField("icon", _STR, True),
                        StructField("status", _STR, True),
                        StructField("disabled", _BOOL, True),
                        StructField("verified", _BOOL, True),
                        StructField("service_account", _BOOL, True),
                        StructField("mfa_enabled", _BOOL, True),
                        StructField("created_at", _TS, True),
                        StructField("modified_at", _TS, True),
                        StructField("last_login_time", _TS, True),
                    ]
                ),
                True,
            ),
            StructField("relationships", _STR, True),
        ]
    ),
    "synthetics_tests": StructType(
        [
            StructField("public_id", _STR, False),
            StructField("name", _STR, True),
            StructField("type", _STR, True),
            StructField("subtype", _STR, True),
            StructField("status", _STR, True),
            StructField("message", _STR, True),
            StructField("tags", ArrayType(_STR), True),
            StructField("locations", ArrayType(_STR), True),
            StructField("monitor_id", _LONG, True),
            StructField("creator", _CREATOR, True),
            StructField("config", _STR, True),
            StructField("options", _STR, True),
        ]
    ),
}

PRIMARY_KEYS: dict[str, list[str]] = {
    "monitors": ["id"],
    "dashboards": ["id"],
    "incidents": ["id"],
    "service_level_objectives": ["id"],
    "users": ["id"],
    "synthetics_tests": ["public_id"],
}

# Top-level (or dotted, for nested) fields holding free-form objects that are
# serialised to JSON strings instead of being given a struct type.
JSON_FIELDS: dict[str, list[str]] = {
    "monitors": ["state", "options"],
    "dashboards": [],
    "incidents": ["attributes.fields", "relationships"],
    "service_level_objectives": ["sli_specification"],
    "users": ["relationships"],
    "synthetics_tests": ["config", "options"],
}

# Per-table request configuration.
#   path: endpoint path under /api
#   records_key: key holding the list in the response (None = bare array)
#   page_param / size_param: pagination query parameter names
#   page_mode: "page" (0-based page number) or "offset" (record offset)
#   page_size: records requested per page (API maximum or documented default)
#   options: table option name -> query parameter name forwarded to the API
TABLE_REQUESTS: dict[str, dict] = {
    "monitors": {
        "path": "/v1/monitor",
        "records_key": None,
        "page_param": "page",
        "size_param": "page_size",
        "page_mode": "page",
        "page_size": 1000,
        "options": {
            "name": "name",
            "tags": "tags",
            "monitor_tags": "monitor_tags",
            "group_states": "group_states",
            "with_downtimes": "with_downtimes",
        },
    },
    "dashboards": {
        "path": "/v1/dashboard",
        "records_key": "dashboards",
        "page_param": "start",
        "size_param": "count",
        "page_mode": "offset",
        "page_size": 100,
        "options": {
            "filter_shared": "filter[shared]",
            "filter_deleted": "filter[deleted]",
        },
    },
    "incidents": {
        "path": "/v2/incidents",
        "records_key": "data",
        "page_param": "page[offset]",
        "size_param": "page[size]",
        "page_mode": "offset",
        "page_size": 100,
        "options": {},
    },
    "service_level_objectives": {
        "path": "/v1/slo",
        "records_key": "data",
        "page_param": "offset",
        "size_param": "limit",
        "page_mode": "offset",
        "page_size": 1000,
        "options": {
            "ids": "ids",
            "query": "query",
            "tags_query": "tags_query",
            "metrics_query": "metrics_query",
            "is_deleted": "is_deleted",
        },
    },
    "users": {
        "path": "/v2/users",
        "records_key": "data",
        "page_param": "page[number]",
        "size_param": "page[size]",
        "page_mode": "page",
        "page_size": 100,
        "options": {
            "filter": "filter",
            "filter_status": "filter[status]",
            "sort": "sort",
            "sort_dir": "sort_dir",
        },
    },
    "synthetics_tests": {
        "path": "/v1/synthetics/tests",
        "records_key": "tests",
        "page_param": "page_number",
        "size_param": "page_size",
        "page_mode": "page",
        "page_size": 100,
        "options": {},
    },
}

DEFAULT_SITE = "datadoghq.com"
REQUEST_TIMEOUT = 30
MAX_RETRIES = 5
INITIAL_BACKOFF = 1.0
MAX_BACKOFF = 60.0
MAX_ERROR_BODY_CHARS = 300
