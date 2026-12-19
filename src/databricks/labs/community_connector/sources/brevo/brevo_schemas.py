"""Schemas, metadata and per-table configuration for the Brevo connector.

Brevo has no schema-discovery endpoint, so schemas are hard-coded from the
documented v3 response shapes (see ``brevo_api_doc.md``).

Conventions:
- Integers use ``LongType``; fractional rates use ``DoubleType``.
- Timestamps stay ``StringType`` (the raw UTC strings from the API); the
  connector parses them only where it needs to compare cursors.
- Contact ``attributes`` have an account-specific key set, so they are a
  ``MapType(String, String)``; the connector stringifies non-string values.
"""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)

MAX_ATTEMPTS = 5
INITIAL_BACKOFF = 1.0  # seconds; doubled after each attempt
MAX_SLEEP_SECONDS = 300.0
REQUEST_TIMEOUT_SECONDS = 60
ERROR_BODY_LIMIT = 300

CONTACTS_PAGE_LIMIT = 1000
LISTS_PAGE_LIMIT = 50
CAMPAIGNS_PAGE_LIMIT = 100
EVENTS_PAGE_LIMIT = 5000

DEFAULT_WINDOW_DAYS = 30
MAX_WINDOW_DAYS = 90  # Brevo caps the events date range at 90 days.

_STATS_FIELDS = StructType(
    [
        StructField("appleMppOpens", LongType(), True),
        StructField("clickers", LongType(), True),
        StructField("complaints", LongType(), True),
        StructField("delivered", LongType(), True),
        StructField("hardBounces", LongType(), True),
        StructField("softBounces", LongType(), True),
        StructField("opensRate", DoubleType(), True),
        StructField("sent", LongType(), True),
        StructField("trackableViews", LongType(), True),
        StructField("trackableViewsRate", DoubleType(), True),
        StructField("uniqueClicks", LongType(), True),
        StructField("uniqueViews", LongType(), True),
        StructField("unsubscriptions", LongType(), True),
        StructField("viewed", LongType(), True),
        StructField("estimatedViews", LongType(), True),
        StructField("deferred", LongType(), True),
    ]
)

_CAMPAIGN_STATS_FIELDS = StructType(
    list(_STATS_FIELDS.fields) + [StructField("listId", LongType(), True)]
)

CONTACTS_SCHEMA = StructType(
    [
        StructField("id", LongType(), False),
        StructField("email", StringType(), True),
        StructField("emailBlacklisted", BooleanType(), True),
        StructField("smsBlacklisted", BooleanType(), True),
        StructField("whatsappBlacklisted", BooleanType(), True),
        StructField("createdAt", StringType(), True),
        StructField("modifiedAt", StringType(), True),
        StructField("listIds", ArrayType(LongType()), True),
        StructField("listUnsubscribed", ArrayType(LongType()), True),
        StructField("consentGroups", ArrayType(StringType()), True),
        StructField("attributes", MapType(StringType(), StringType()), True),
    ]
)

LISTS_SCHEMA = StructType(
    [
        StructField("id", LongType(), False),
        StructField("name", StringType(), True),
        StructField("folderId", LongType(), True),
        StructField("totalSubscribers", LongType(), True),
        StructField("totalBlacklisted", LongType(), True),
        StructField("uniqueSubscribers", LongType(), True),
    ]
)

EMAIL_CAMPAIGNS_SCHEMA = StructType(
    [
        StructField("id", LongType(), False),
        StructField("name", StringType(), True),
        StructField("subject", StringType(), True),
        StructField("subjectA", StringType(), True),
        StructField("subjectB", StringType(), True),
        StructField("type", StringType(), True),
        StructField("status", StringType(), True),
        StructField("createdAt", StringType(), True),
        StructField("modifiedAt", StringType(), True),
        StructField("scheduledAt", StringType(), True),
        StructField("sentDate", StringType(), True),
        StructField("htmlContent", StringType(), True),
        StructField("header", StringType(), True),
        StructField("footer", StringType(), True),
        StructField("previewText", StringType(), True),
        StructField("replyTo", StringType(), True),
        StructField("toField", StringType(), True),
        StructField("tag", StringType(), True),
        StructField("shareLink", StringType(), True),
        StructField("testSent", BooleanType(), True),
        StructField("abTesting", BooleanType(), True),
        StructField("mirrorActive", BooleanType(), True),
        StructField("inlineImageActivation", BooleanType(), True),
        StructField("sendAtBestTime", BooleanType(), True),
        StructField("splitRule", LongType(), True),
        StructField("winnerCriteria", StringType(), True),
        StructField("winnerDelay", LongType(), True),
        StructField("utmCampaignValue", StringType(), True),
        StructField("utmMedium", StringType(), True),
        StructField("utmSource", StringType(), True),
        StructField(
            "sender",
            StructType(
                [
                    StructField("id", LongType(), True),
                    StructField("name", StringType(), True),
                    StructField("email", StringType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "recipients",
            StructType(
                [
                    StructField("lists", ArrayType(LongType()), True),
                    StructField("exclusionLists", ArrayType(LongType()), True),
                    StructField("segments", ArrayType(LongType()), True),
                    StructField("excludedSegments", ArrayType(LongType()), True),
                ]
            ),
            True,
        ),
        StructField(
            "emailExpirationDate",
            StructType(
                [
                    StructField("duration", LongType(), True),
                    StructField("unit", StringType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "statistics",
            StructType(
                [
                    StructField("globalStats", _STATS_FIELDS, True),
                    StructField("campaignStats", ArrayType(_CAMPAIGN_STATS_FIELDS), True),
                    StructField("linksStats", MapType(StringType(), LongType()), True),
                    StructField("statsByDomain", MapType(StringType(), _STATS_FIELDS), True),
                    StructField("mirrorClick", LongType(), True),
                    StructField("remaining", LongType(), True),
                ]
            ),
            True,
        ),
    ]
)

SENDERS_SCHEMA = StructType(
    [
        StructField("id", LongType(), False),
        StructField("name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("active", BooleanType(), True),
        StructField(
            "ips",
            ArrayType(
                StructType(
                    [
                        StructField("ip", StringType(), True),
                        StructField("domain", StringType(), True),
                        StructField("weight", LongType(), True),
                    ]
                )
            ),
            True,
        ),
    ]
)

EMAIL_EVENTS_SCHEMA = StructType(
    [
        StructField("date", StringType(), False),
        StructField("email", StringType(), False),
        StructField("event", StringType(), False),
        StructField("messageId", StringType(), False),
        StructField("link", StringType(), False),
        StructField("from", StringType(), True),
        StructField("ip", StringType(), True),
        StructField("reason", StringType(), True),
        StructField("subject", StringType(), True),
        StructField("tag", StringType(), True),
        StructField("templateId", LongType(), True),
    ]
)

TABLE_SCHEMAS = {
    "contacts": CONTACTS_SCHEMA,
    "lists": LISTS_SCHEMA,
    "email_campaigns": EMAIL_CAMPAIGNS_SCHEMA,
    "senders": SENDERS_SCHEMA,
    "email_events": EMAIL_EVENTS_SCHEMA,
}

TABLE_METADATA = {
    "contacts": {
        "primary_keys": ["id"],
        "cursor_field": "modifiedAt",
        "ingestion_type": "cdc",
    },
    "lists": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "email_campaigns": {
        "primary_keys": ["id"],
        "cursor_field": "modifiedAt",
        "ingestion_type": "cdc",
    },
    "senders": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "email_events": {
        "primary_keys": ["messageId", "event", "date", "email", "link"],
        "cursor_field": "date",
        "ingestion_type": "append",
    },
}
