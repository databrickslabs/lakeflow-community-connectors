"""Static schemas, metadata and constants for the Calendly connector."""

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

BASE_URL = "https://api.calendly.com"
PAGE_SIZE = 100
REQUEST_TIMEOUT = 30
MAX_ATTEMPTS = 5
BACKOFF_BASE_SECONDS = 1.0
BACKOFF_MAX_SECONDS = 60.0


def _s(name):
    return StructField(name, StringType(), True)


def _ts(name):
    return StructField(name, TimestampType(), True)


def _b(name):
    return StructField(name, BooleanType(), True)


def _l(name):
    return StructField(name, LongType(), True)


def _d(name):
    return StructField(name, DoubleType(), True)


def _struct(name, *fields):
    return StructField(name, StructType(list(fields)), True)


def _array(name, element):
    return StructField(name, ArrayType(element), True)


_CANCELLATION = _struct(
    "cancellation", _s("canceled_by"), _s("canceler_type"), _s("reason"), _ts("created_at")
)

SCHEDULED_EVENTS_SCHEMA = StructType(
    [
        _s("uri"),
        _s("id"),
        _s("name"),
        _s("status"),
        _ts("start_time"),
        _ts("end_time"),
        _s("event_type"),
        _ts("created_at"),
        _ts("updated_at"),
        _s("meeting_notes_plain"),
        _s("meeting_notes_html"),
        _struct(
            "location",
            _s("type"),
            _s("location"),
            _s("join_url"),
            _s("status"),
            _s("additional_info"),
            _s("data"),
        ),
        _struct("invitees_counter", _l("active"), _l("limit"), _l("total")),
        _array(
            "event_memberships",
            StructType(
                [
                    _s("user"),
                    _s("user_email"),
                    _s("user_name"),
                    _ts("buffered_start_time"),
                    _ts("buffered_end_time"),
                ]
            ),
        ),
        _array(
            "event_guests", StructType([_s("email"), _ts("created_at"), _ts("updated_at")])
        ),
        _struct("calendar_event", _s("kind"), _s("external_id")),
        _CANCELLATION,
    ]
)

EVENT_INVITEES_SCHEMA = StructType(
    [
        _s("uri"),
        _s("id"),
        _s("scheduled_event_id"),
        _s("event"),
        _s("email"),
        _s("name"),
        _s("first_name"),
        _s("last_name"),
        _s("status"),
        _s("timezone"),
        _ts("created_at"),
        _ts("updated_at"),
        _b("rescheduled"),
        _s("old_invitee"),
        _s("new_invitee"),
        _s("cancel_url"),
        _s("reschedule_url"),
        _s("text_reminder_number"),
        _s("invitee_scheduled_by"),
        _s("scheduling_method"),
        _s("routing_form_submission"),
        _array(
            "questions_and_answers",
            StructType([_s("question"), _s("answer"), _l("position")]),
        ),
        _struct(
            "tracking",
            _s("utm_campaign"),
            _s("utm_source"),
            _s("utm_medium"),
            _s("utm_content"),
            _s("utm_term"),
            _s("salesforce_uuid"),
        ),
        _struct(
            "payment",
            _s("external_id"),
            _s("provider"),
            _d("amount"),
            _s("currency"),
            _s("terms"),
            _b("successful"),
        ),
        _struct("no_show", _s("uri"), _ts("created_at")),
        _struct("reconfirmation", _ts("created_at"), _ts("confirmed_at")),
        _CANCELLATION,
    ]
)

EVENT_TYPES_SCHEMA = StructType(
    [
        _s("uri"),
        _s("name"),
        _s("slug"),
        _s("color"),
        _s("kind"),
        _s("type"),
        _s("pooling_type"),
        _s("booking_method"),
        _s("locale"),
        _s("internal_note"),
        _b("active"),
        _b("admin_managed"),
        _b("secret"),
        _b("is_paid"),
        _d("duration"),
        _array("duration_options", LongType()),
        _l("position"),
        _s("scheduling_url"),
        _s("description_plain"),
        _s("description_html"),
        _ts("created_at"),
        _ts("updated_at"),
        _ts("deleted_at"),
        _struct("profile", _s("type"), _s("name"), _s("owner")),
        _array(
            "locations",
            StructType([_s("kind"), _s("location"), _s("additional_info"), _s("phone_number")]),
        ),
        _array(
            "custom_questions",
            StructType(
                [
                    _s("type"),
                    _s("name"),
                    _l("position"),
                    _b("enabled"),
                    _b("required"),
                    _b("include_other"),
                    _array("answer_choices", StringType()),
                ]
            ),
        ),
    ]
)

ORGANIZATION_MEMBERSHIPS_SCHEMA = StructType(
    [
        _s("uri"),
        _s("role"),
        _s("organization"),
        _ts("created_at"),
        _ts("updated_at"),
        _struct(
            "user",
            _s("uri"),
            _s("name"),
            _s("email"),
            _s("slug"),
            _s("avatar_url"),
            _s("scheduling_url"),
            _s("timezone"),
            _s("locale"),
            _s("time_notation"),
            _ts("created_at"),
            _ts("updated_at"),
        ),
    ]
)

TABLE_SCHEMAS = {
    "scheduled_events": SCHEDULED_EVENTS_SCHEMA,
    "event_invitees": EVENT_INVITEES_SCHEMA,
    "event_types": EVENT_TYPES_SCHEMA,
    "organization_memberships": ORGANIZATION_MEMBERSHIPS_SCHEMA,
}

TABLE_METADATA = {
    "scheduled_events": {
        "primary_keys": ["uri"],
        "cursor_field": "updated_at",
        "ingestion_type": "cdc",
    },
    "event_invitees": {
        "primary_keys": ["uri"],
        "cursor_field": "updated_at",
        "ingestion_type": "cdc",
    },
    "event_types": {
        "primary_keys": ["uri"],
        "cursor_field": "updated_at",
        "ingestion_type": "cdc",
    },
    "organization_memberships": {
        "primary_keys": ["uri"],
        "ingestion_type": "snapshot",
    },
}
