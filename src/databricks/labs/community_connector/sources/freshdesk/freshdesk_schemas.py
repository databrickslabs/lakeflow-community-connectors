"""Static schemas and metadata for the Freshdesk connector tables."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
    VariantType,
)


def _str(name: str) -> StructField:
    return StructField(name, StringType(), True)


def _long(name: str) -> StructField:
    return StructField(name, LongType(), True)


def _bool(name: str) -> StructField:
    return StructField(name, BooleanType(), True)


def _ts(name: str) -> StructField:
    return StructField(name, TimestampType(), True)


def _str_array(name: str) -> StructField:
    return StructField(name, ArrayType(StringType(), True), True)


def _variant(name: str) -> StructField:
    return StructField(name, VariantType(), True)


_ATTACHMENT = StructType(
    [
        _long("id"),
        _str("name"),
        _str("content_type"),
        _long("size"),
        _str("attachment_url"),
        _ts("created_at"),
        _ts("updated_at"),
    ]
)

TICKETS_SCHEMA = StructType(
    [
        _long("id"),
        _str("subject"),
        _str("description"),
        _str("description_text"),
        _variant("structured_description"),
        _long("status"),
        _long("priority"),
        _long("source"),
        _variant("source_info"),
        _str("type"),
        _long("requester_id"),
        _long("responder_id"),
        _long("group_id"),
        _long("company_id"),
        _long("product_id"),
        _long("email_config_id"),
        _long("association_type"),
        _long("associated_tickets_count"),
        _str_array("cc_emails"),
        _str_array("fwd_emails"),
        _str_array("reply_cc_emails"),
        _str_array("ticket_cc_emails"),
        _str_array("to_emails"),
        _bool("spam"),
        _bool("is_escalated"),
        _bool("fr_escalated"),
        _bool("nr_escalated"),
        _ts("due_by"),
        _ts("fr_due_by"),
        _ts("nr_due_by"),
        _str_array("tags"),
        _variant("custom_fields"),
        _ts("created_at"),
        _ts("updated_at"),
        StructField(
            "requester",
            StructType([_long("id"), _str("name"), _str("email"), _str("mobile"), _str("phone")]),
            True,
        ),
        StructField(
            "stats",
            StructType(
                [
                    _ts("agent_responded_at"),
                    _ts("requester_responded_at"),
                    _ts("first_responded_at"),
                    _ts("status_updated_at"),
                    _ts("reopened_at"),
                    _ts("resolved_at"),
                    _ts("closed_at"),
                    _ts("pending_since"),
                ]
            ),
            True,
        ),
    ]
)

CONVERSATIONS_SCHEMA = StructType(
    [
        _long("id"),
        _long("ticket_id"),
        _long("user_id"),
        _str("body"),
        _str("body_text"),
        _variant("structured_body"),
        _bool("incoming"),
        _bool("private"),
        _long("source"),
        _long("category"),
        _str("support_email"),
        _str("from_email"),
        _str_array("to_emails"),
        _str_array("cc_emails"),
        _str_array("bcc_emails"),
        StructField("attachments", ArrayType(_ATTACHMENT, True), True),
        _variant("source_additional_info"),
        _ts("last_edited_at"),
        _long("last_edited_user_id"),
        _ts("created_at"),
        _ts("updated_at"),
    ]
)

TIME_ENTRIES_SCHEMA = StructType(
    [
        _long("id"),
        _long("ticket_id"),
        _long("agent_id"),
        _long("company_id"),
        _bool("billable"),
        _str("note"),
        _bool("timer_running"),
        _str("time_spent"),
        _ts("executed_at"),
        _ts("start_time"),
        _ts("created_at"),
        _ts("updated_at"),
    ]
)

SATISFACTION_RATINGS_SCHEMA = StructType(
    [
        _long("id"),
        _long("survey_id"),
        _long("ticket_id"),
        _long("user_id"),
        _long("agent_id"),
        _long("group_id"),
        _str("feedback"),
        StructField("ratings", MapType(StringType(), LongType(), True), True),
        _ts("created_at"),
        _ts("updated_at"),
    ]
)

CONTACTS_SCHEMA = StructType(
    [
        _long("id"),
        _str("name"),
        _str("email"),
        _str("phone"),
        _str("mobile"),
        _str("twitter_id"),
        _str("unique_external_id"),
        _str("address"),
        _str("description"),
        _str("job_title"),
        _str("language"),
        _str("time_zone"),
        _long("company_id"),
        _variant("other_companies"),
        _bool("active"),
        _bool("deleted"),
        _str("contact_type"),
        _variant("social_handler"),
        _long("facebook_id"),
        _long("csat_rating"),
        _str("preferred_source"),
        _variant("custom_fields"),
        _ts("created_at"),
        _ts("updated_at"),
    ]
)

COMPANIES_SCHEMA = StructType(
    [
        _long("id"),
        _str("name"),
        _str("description"),
        _str("note"),
        _str_array("domains"),
        _str("health_score"),
        _str("account_tier"),
        _str("industry"),
        _ts("renewal_date"),
        _variant("custom_fields"),
        _ts("created_at"),
        _ts("updated_at"),
    ]
)

AGENTS_SCHEMA = StructType(
    [
        _long("id"),
        _bool("available"),
        _ts("available_since"),
        _bool("occasional"),
        _str("signature"),
        _long("ticket_scope"),
        _str("type"),
        _bool("focus_mode"),
        _ts("last_active_at"),
        StructField(
            "contact",
            StructType(
                [
                    _bool("active"),
                    _str("email"),
                    _str("job_title"),
                    _str("language"),
                    _ts("last_login_at"),
                    _str("mobile"),
                    _str("name"),
                    _str("phone"),
                    _str("time_zone"),
                    _ts("created_at"),
                    _ts("updated_at"),
                ]
            ),
            True,
        ),
        _ts("created_at"),
        _ts("updated_at"),
    ]
)

GROUPS_SCHEMA = StructType(
    [
        _long("id"),
        _str("name"),
        _str("description"),
        _long("business_hour_id"),
        _long("escalate_to"),
        _str("unassigned_for"),
        _long("auto_ticket_assign"),
        _str("group_type"),
        _ts("created_at"),
        _ts("updated_at"),
    ]
)

TABLE_SCHEMAS = {
    "tickets": TICKETS_SCHEMA,
    "conversations": CONVERSATIONS_SCHEMA,
    "time_entries": TIME_ENTRIES_SCHEMA,
    "satisfaction_ratings": SATISFACTION_RATINGS_SCHEMA,
    "contacts": CONTACTS_SCHEMA,
    "companies": COMPANIES_SCHEMA,
    "agents": AGENTS_SCHEMA,
    "groups": GROUPS_SCHEMA,
}

_CDC = {"primary_keys": ["id"], "cursor_field": "updated_at", "ingestion_type": "cdc"}
_SNAPSHOT = {"primary_keys": ["id"], "ingestion_type": "snapshot"}

TABLE_METADATA = {
    "tickets": _CDC,
    "conversations": _CDC,
    "time_entries": _SNAPSHOT,
    "satisfaction_ratings": _CDC,
    "contacts": _CDC,
    "companies": _SNAPSHOT,
    "agents": _SNAPSHOT,
    "groups": _SNAPSHOT,
}
