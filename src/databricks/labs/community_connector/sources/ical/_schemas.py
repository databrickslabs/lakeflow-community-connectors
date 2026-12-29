"""Spark schemas for the iCalendar connector tables.

Every field is nullable. Structs are used instead of maps, and LongType instead of
IntegerType, so nothing overflows and nested values stay queryable. No column records
when the feed was read: a snapshot row must change only when the feed content does.
"""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

PERSON_STRUCT = StructType(
    [
        StructField("cn", StringType(), True),
        StructField("email", StringType(), True),
    ]
)

ATTENDEE_STRUCT = StructType(
    [
        StructField("cn", StringType(), True),
        StructField("email", StringType(), True),
        StructField("role", StringType(), True),
        StructField("partstat", StringType(), True),
        StructField("rsvp", BooleanType(), True),
    ]
)

GEO_STRUCT = StructType(
    [
        StructField("lat", DoubleType(), True),
        StructField("lon", DoubleType(), True),
    ]
)

ALARM_STRUCT = StructType(
    [
        StructField("action", StringType(), True),
        StructField("trigger", StringType(), True),
        StructField("description", StringType(), True),
    ]
)

# Timing columns shared by events and occurrences. Timed events fill the *_at columns,
# all-day events fill the *_date columns; the other pair is null.
_TIMING_FIELDS = [
    StructField("is_all_day", BooleanType(), True),
    StructField("start_at", TimestampType(), True),
    StructField("end_at", TimestampType(), True),
    StructField("start_date", DateType(), True),
    StructField("end_date", DateType(), True),
    StructField("duration_seconds", LongType(), True),
]

EVENTS_SCHEMA = StructType(
    [
        StructField("calendar_key", StringType(), True),
        StructField("uid", StringType(), True),
        StructField("recurrence_id", StringType(), True),
        StructField("summary", StringType(), True),
        StructField("description", StringType(), True),
        StructField("location", StringType(), True),
        StructField("status", StringType(), True),
        StructField("transp", StringType(), True),
        StructField("class", StringType(), True),
        StructField("categories", ArrayType(StringType(), True), True),
        StructField("organizer", PERSON_STRUCT, True),
        StructField("attendees", ArrayType(ATTENDEE_STRUCT, True), True),
        StructField("url", StringType(), True),
        *_TIMING_FIELDS,
        StructField("tzid", StringType(), True),
        StructField("rrule", StringType(), True),
        StructField("rdates", ArrayType(StringType(), True), True),
        StructField("exdates", ArrayType(StringType(), True), True),
        StructField("sequence", LongType(), True),
        StructField("created_at", TimestampType(), True),
        StructField("last_modified_at", TimestampType(), True),
        StructField("dtstamp", TimestampType(), True),
        StructField("geo", GEO_STRUCT, True),
        StructField("alarms", ArrayType(ALARM_STRUCT, True), True),
        StructField("raw_properties", StringType(), True),
    ]
)

OCCURRENCES_SCHEMA = StructType(
    [
        StructField("calendar_key", StringType(), True),
        StructField("uid", StringType(), True),
        StructField("recurrence_id", StringType(), True),
        StructField("is_override", BooleanType(), True),
        StructField("is_cancelled", BooleanType(), True),
        *_TIMING_FIELDS,
        StructField("summary", StringType(), True),
        StructField("description", StringType(), True),
        StructField("location", StringType(), True),
        StructField("url", StringType(), True),
        StructField("status", StringType(), True),
        StructField("expansion_error", StringType(), True),
    ]
)

CALENDARS_SCHEMA = StructType(
    [
        StructField("calendar_key", StringType(), True),
        StructField("name", StringType(), True),
        StructField("description", StringType(), True),
        StructField("timezone", StringType(), True),
        StructField("prodid", StringType(), True),
        StructField("version", StringType(), True),
        StructField("method", StringType(), True),
        StructField("refresh_interval", StringType(), True),
        StructField("event_count", LongType(), True),
        # Integrity counters. Non-zero values mean the feed had content this read
        # could not use; the default read fails instead, so they show up in partial reads.
        StructField("content_sha256", StringType(), True),
        StructField("charset", StringType(), True),
        StructField("charset_fallback", BooleanType(), True),
        StructField("rejected_events", LongType(), True),
        StructField("damaged_components", LongType(), True),
        StructField("skipped_lines", LongType(), True),
        StructField("duplicate_events", LongType(), True),
        StructField("unresolved_timezones", ArrayType(StringType(), True), True),
    ]
)
