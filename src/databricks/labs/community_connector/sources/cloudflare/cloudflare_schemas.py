"""Static schemas and metadata for the Cloudflare connector."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# Timestamps are kept as the raw RFC3339 strings returned by the API.
# Free-form objects whose sub-fields vary (meta, plan, settings, data,
# metadata, ...) are stored as JSON strings.

_S = StringType()

ACCOUNTS_SCHEMA = StructType(
    [
        StructField("id", _S, False),
        StructField("name", _S, True),
        StructField("type", _S, True),
        StructField("created_on", _S, True),
        StructField("settings", _S, True),
        StructField("managed_by", _S, True),
        StructField("legacy_flags", _S, True),
    ]
)

ZONES_SCHEMA = StructType(
    [
        StructField("id", _S, False),
        StructField("name", _S, True),
        StructField("status", _S, True),
        StructField("type", _S, True),
        StructField("paused", BooleanType(), True),
        StructField(
            "account",
            StructType([StructField("id", _S, True), StructField("name", _S, True)]),
            True,
        ),
        StructField(
            "owner",
            StructType(
                [
                    StructField("id", _S, True),
                    StructField("type", _S, True),
                    StructField("email", _S, True),
                ]
            ),
            True,
        ),
        StructField("name_servers", ArrayType(_S), True),
        StructField("original_name_servers", ArrayType(_S), True),
        StructField("vanity_name_servers", ArrayType(_S), True),
        StructField("created_on", _S, True),
        StructField("modified_on", _S, True),
        StructField("activated_on", _S, True),
        StructField("development_mode", LongType(), True),
        StructField("meta", _S, True),
        StructField("plan", _S, True),
        StructField("permissions", ArrayType(_S), True),
        StructField("original_dnshost", _S, True),
        StructField("original_registrar", _S, True),
        StructField("cname_suffix", _S, True),
        StructField("verification_key", _S, True),
        StructField("tenant", _S, True),
        StructField("tenant_unit", _S, True),
    ]
)

DNS_RECORDS_SCHEMA = StructType(
    [
        StructField("id", _S, False),
        StructField("zone_id", _S, True),
        StructField("zone_name", _S, True),
        StructField("type", _S, True),
        StructField("name", _S, True),
        StructField("content", _S, True),
        StructField("ttl", LongType(), True),
        StructField("proxied", BooleanType(), True),
        StructField("proxiable", BooleanType(), True),
        StructField("priority", LongType(), True),
        StructField("comment", _S, True),
        StructField("comment_modified_on", _S, True),
        StructField("tags", ArrayType(_S), True),
        StructField("tags_modified_on", _S, True),
        StructField("created_on", _S, True),
        StructField("modified_on", _S, True),
        StructField("meta", _S, True),
        StructField("settings", _S, True),
        StructField("data", _S, True),
    ]
)

AUDIT_LOGS_SCHEMA = StructType(
    [
        StructField("id", _S, False),
        StructField("account_id", _S, True),
        StructField("when", _S, True),
        StructField(
            "action",
            StructType([StructField("type", _S, True), StructField("result", BooleanType(), True)]),
            True,
        ),
        StructField(
            "actor",
            StructType(
                [
                    StructField("id", _S, True),
                    StructField("email", _S, True),
                    StructField("ip", _S, True),
                    StructField("type", _S, True),
                ]
            ),
            True,
        ),
        StructField("interface", _S, True),
        StructField("metadata", _S, True),
        StructField("newValue", _S, True),
        StructField("oldValue", _S, True),
        StructField("owner", StructType([StructField("id", _S, True)]), True),
        StructField(
            "resource",
            StructType([StructField("id", _S, True), StructField("type", _S, True)]),
            True,
        ),
    ]
)

TABLE_SCHEMAS = {
    "accounts": ACCOUNTS_SCHEMA,
    "zones": ZONES_SCHEMA,
    "dns_records": DNS_RECORDS_SCHEMA,
    "audit_logs": AUDIT_LOGS_SCHEMA,
}

TABLE_METADATA = {
    "accounts": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "zones": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "dns_records": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "audit_logs": {
        "primary_keys": ["id"],
        "cursor_field": "when",
        "ingestion_type": "append",
    },
}

# Fields holding free-form objects that are stored as JSON strings.
JSON_STRING_FIELDS = {
    "accounts": ("settings", "managed_by", "legacy_flags"),
    "zones": ("meta", "plan", "tenant", "tenant_unit"),
    "dns_records": ("meta", "settings", "data"),
    "audit_logs": ("metadata",),
}

SUPPORTED_TABLES = list(TABLE_SCHEMAS)
