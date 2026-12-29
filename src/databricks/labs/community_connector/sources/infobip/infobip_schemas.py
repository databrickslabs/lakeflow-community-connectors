"""Static schemas, metadata and constants for the Infobip connector."""

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# table name -> endpoint path
TABLE_ENDPOINTS = {
    "sms_logs": "/sms/3/logs",
    "email_logs": "/email/1/logs",
}

RETRIABLE_STATUS_CODES = {429, 500, 502, 503, 504}
MAX_RETRIES = 6
INITIAL_BACKOFF = 1.0
# Upper bound on any single wait, including a server-supplied Retry-After.
MAX_RETRY_DELAY = 60.0
REQUEST_TIMEOUT = 30

# Infobip keeps message logs for 48 hours only.
RETENTION_SECONDS = 48 * 3600


def _s(name):
    return StructField(name, StringType(), True)


def _l(name):
    return StructField(name, LongType(), True)


STATUS_STRUCT = StructType(
    [_l("groupId"), _s("groupName"), _l("id"), _s("name"), _s("description"), _s("action")]
)
ERROR_STRUCT = StructType(
    [
        _l("groupId"),
        _s("groupName"),
        _l("id"),
        _s("name"),
        _s("description"),
        StructField("permanent", BooleanType(), True),
    ]
)
PRICE_STRUCT = StructType(
    [StructField("pricePerMessage", DoubleType(), True), _s("currency")]
)
SMS_CONTENT_STRUCT = StructType([_s("text"), _l("dataCoding"), _s("hex")])
PLATFORM_STRUCT = StructType([_s("entityId"), _s("applicationId")])

SMS_LOGS_SCHEMA = StructType(
    [
        _s("messageId"),
        _s("bulkId"),
        _s("sender"),
        _s("destination"),
        _l("messageCount"),
        StructField("content", SMS_CONTENT_STRUCT, True),
        _s("sentAt"),
        _s("doneAt"),
        _s("mccMnc"),
        StructField("price", PRICE_STRUCT, True),
        StructField("status", STATUS_STRUCT, True),
        StructField("error", ERROR_STRUCT, True),
        StructField("platform", PLATFORM_STRUCT, True),
        _s("campaignReferenceId"),
        _s("_ingested_at"),
    ]
)

EMAIL_LOGS_SCHEMA = StructType(
    [
        _s("messageId"),
        _s("bulkId"),
        _s("to"),
        _s("from"),
        _s("text"),
        _s("sentAt"),
        _s("doneAt"),
        _l("messageCount"),
        StructField("price", PRICE_STRUCT, True),
        StructField("status", STATUS_STRUCT, True),
        StructField("error", ERROR_STRUCT, True),
        _s("applicationId"),
        _s("entityId"),
        _s("campaignReferenceId"),
        _s("browserLink"),
        _s("sendingIp"),
        _l("attemptCount"),
        _l("timeToFirstAttempt"),
        _s("callbackData"),
        _s("_ingested_at"),
    ]
)

TABLE_SCHEMAS = {
    "sms_logs": SMS_LOGS_SCHEMA,
    "email_logs": EMAIL_LOGS_SCHEMA,
}

TABLE_METADATA = {
    "sms_logs": {
        "primary_keys": ["messageId"],
        "cursor_field": "_ingested_at",
        "ingestion_type": "cdc",
    },
    "email_logs": {
        "primary_keys": ["messageId"],
        "cursor_field": "_ingested_at",
        "ingestion_type": "cdc",
    },
}
