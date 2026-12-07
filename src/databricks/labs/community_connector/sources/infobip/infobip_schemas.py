"""Static schemas, metadata and constants for the Infobip connector."""

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# (table name -> (endpoint path, ingestion kind))
TABLE_ENDPOINTS = {
    "sms_logs": "/sms/3/logs",
    "sms_delivery_reports": "/sms/3/reports",
    "email_logs": "/email/1/logs",
    "email_delivery_reports": "/email/1/reports",
}
LOG_TABLES = {"sms_logs", "email_logs"}
REPORT_TABLES = {"sms_delivery_reports", "email_delivery_reports"}

RETRIABLE_STATUS_CODES = {429, 500, 502, 503, 504}
MAX_RETRIES = 6
INITIAL_BACKOFF = 1.0
REQUEST_TIMEOUT = 30

# Infobip keeps message logs / reports for 48 hours only.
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
SMS_CONTENT_STRUCT = StructType([_l("dataCoding"), _s("hex")])

SMS_LOGS_SCHEMA = StructType(
    [
        _s("messageId"),
        _s("bulkId"),
        _s("to"),
        _s("from"),
        _s("text"),
        StructField("content", SMS_CONTENT_STRUCT, True),
        _s("sentAt"),
        _s("doneAt"),
        _l("smsCount"),
        _s("mccMnc"),
        StructField("price", PRICE_STRUCT, True),
        StructField("status", STATUS_STRUCT, True),
        StructField("error", ERROR_STRUCT, True),
        _s("entityId"),
        _s("applicationId"),
        _s("campaignReferenceId"),
        _s("_ingested_at"),
    ]
)

SMS_REPORTS_SCHEMA = StructType(
    [
        _s("messageId"),
        _s("bulkId"),
        _s("to"),
        _s("sentAt"),
        _s("doneAt"),
        _l("smsCount"),
        _l("messageCount"),
        StructField("price", PRICE_STRUCT, True),
        StructField("status", STATUS_STRUCT, True),
        StructField("error", ERROR_STRUCT, True),
        _s("callbackData"),
        _s("entityId"),
        _s("applicationId"),
        _s("campaignReferenceId"),
        _s("mccMnc"),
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

EMAIL_REPORTS_SCHEMA = StructType(
    [
        _s("messageId"),
        _s("bulkId"),
        _s("to"),
        _s("sentAt"),
        _s("doneAt"),
        _l("messageCount"),
        StructField("price", PRICE_STRUCT, True),
        StructField("status", STATUS_STRUCT, True),
        StructField("error", ERROR_STRUCT, True),
        _s("channel"),
        _s("callbackData"),
        _s("campaignReferenceId"),
        _s("applicationId"),
        _s("entityId"),
    ]
)

TABLE_SCHEMAS = {
    "sms_logs": SMS_LOGS_SCHEMA,
    "sms_delivery_reports": SMS_REPORTS_SCHEMA,
    "email_logs": EMAIL_LOGS_SCHEMA,
    "email_delivery_reports": EMAIL_REPORTS_SCHEMA,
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
    "sms_delivery_reports": {"primary_keys": ["messageId"], "ingestion_type": "append"},
    "email_delivery_reports": {"primary_keys": ["messageId"], "ingestion_type": "append"},
}
