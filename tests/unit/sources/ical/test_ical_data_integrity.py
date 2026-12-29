"""Regression tests for snapshot safety, time zones, charsets and row keys.

Every table is a snapshot, so a feed that drops or mangles events makes the next
run delete them. The tests here pin the behaviour that prevents that.
"""

import hashlib
import logging
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

import pytest
import responses

from databricks.labs.community_connector.sources.ical import ical as ical_module
from databricks.labs.community_connector.sources.ical._calendar import CalendarIntegrityError
from databricks.labs.community_connector.sources.ical._schemas import (
    CALENDARS_SCHEMA,
    EVENTS_SCHEMA,
    OCCURRENCES_SCHEMA,
)
from databricks.labs.community_connector.sources.ical.ical import IcalLakeflowConnect

FIXTURES = Path(__file__).parent / "fixtures"
CAL_URL = "https://calendar.example.com/ical/team.ics"
CRLF = "\r\n"


@pytest.fixture
def mock_http():
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        yield mock


def _ics(*lines: str) -> bytes:
    return (CRLF.join(lines) + CRLF).encode("utf-8")


def _vevent(uid: str, *lines: str) -> list:
    return ["BEGIN:VEVENT", f"UID:{uid}", *lines, "END:VEVENT"]


@contextmanager
def _clock(now: datetime):
    """Pin the connector's notion of 'now' for the duration of a read."""

    class _Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz) if tz else now

    original = ical_module.datetime
    ical_module.datetime = _Clock
    try:
        yield
    finally:
        ical_module.datetime = original


def _rows(table: str, now: datetime = None, **options) -> list:
    connector = IcalLakeflowConnect({})
    table_options = {"calendar_url": CAL_URL, **options}
    if now is None:
        iterator, _ = connector.read_table(table, None, table_options)
        return list(iterator)
    with _clock(now):
        iterator, _ = connector.read_table(table, None, table_options)
        return list(iterator)


UTC_JAN_1 = datetime(2026, 1, 1, tzinfo=timezone.utc)
UTC_MAR_1 = datetime(2026, 3, 1, tzinfo=timezone.utc)


# ----------------------------------------------------------------------
# 1. Unbalanced components must not swallow later events
# ----------------------------------------------------------------------

UNCLOSED_VEVENT_FEED = _ics(
    "BEGIN:VCALENDAR",
    "VERSION:2.0",
    "PRODID:-//test//EN",
    "BEGIN:VEVENT",
    "UID:a@t",
    "DTSTART:20261210T090000Z",
    "SUMMARY:first, END:VEVENT missing",
    *_vevent("b@t", "DTSTART:20261211T090000Z", "SUMMARY:second"),
    *_vevent("c@t", "DTSTART:20261212T090000Z", "SUMMARY:third"),
    "END:VCALENDAR",
)


def test_unclosed_vevent_fails_the_read_by_default(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=UNCLOSED_VEVENT_FEED)
    with pytest.raises(ValueError, match="allow_partial_calendar"):
        _rows("events")


def test_unclosed_vevent_keeps_later_events_when_partial_is_allowed(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=UNCLOSED_VEVENT_FEED)
    rows = _rows("events", allow_partial_calendar="true")
    assert sorted(row["uid"] for row in rows) == ["b@t", "c@t"]


def test_partial_read_reports_damage_in_the_calendars_row(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=UNCLOSED_VEVENT_FEED)
    (row,) = _rows("calendars", allow_partial_calendar="true")
    assert row["damaged_components"] == 1
    assert row["rejected_events"] == 0
    assert row["event_count"] == 2


def test_unclosed_vtimezone_does_not_swallow_later_events(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR",
        "VERSION:2.0",
        "BEGIN:VTIMEZONE",
        "TZID:Europe/Berlin",
        *_vevent("x@t", "DTSTART:20261210T090000Z"),
        *_vevent("y@t", "DTSTART:20261211T090000Z"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    with pytest.raises(ValueError, match="allow_partial_calendar"):
        _rows("events")


# ----------------------------------------------------------------------
# 2. Rejected or missing events must not become a silent empty snapshot
# ----------------------------------------------------------------------

ALL_REJECTED_FEED = _ics(
    "BEGIN:VCALENDAR",
    "VERSION:2.0",
    *_vevent("p@t", "DTSTART:2026-12-10T09:00:00Z"),
    *_vevent("q@t", "DTSTART:2026-12-11T09:00:00Z"),
    "END:VCALENDAR",
)


def test_every_event_rejected_fails_the_read_by_default(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=ALL_REJECTED_FEED)
    with pytest.raises(ValueError, match="allow_partial_calendar"):
        _rows("events")


def test_every_event_rejected_is_still_an_error_when_partial_is_allowed(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=ALL_REJECTED_FEED)
    with pytest.raises(ValueError, match="allow_empty_calendar"):
        _rows("events", allow_partial_calendar="true")


EMPTY_CALENDAR_FEED = _ics("BEGIN:VCALENDAR", "VERSION:2.0", "END:VCALENDAR")


def test_empty_calendar_fails_the_read_by_default(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=EMPTY_CALENDAR_FEED)
    with pytest.raises(ValueError, match="allow_empty_calendar"):
        _rows("events")


def test_empty_calendar_is_a_zero_row_snapshot_when_explicitly_allowed(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=EMPTY_CALENDAR_FEED)
    assert not _rows("events", allow_empty_calendar="true")
    (row,) = _rows("calendars", allow_empty_calendar="true")
    assert row["event_count"] == 0


def test_invalid_boolean_option_names_the_option(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=EMPTY_CALENDAR_FEED)
    with pytest.raises(ValueError, match="allow_partial_calendar' must be 'true' or 'false'"):
        IcalLakeflowConnect({}).read_table(
            "events", None, {"calendar_url": CAL_URL, "allow_partial_calendar": "yes"}
        )


@pytest.mark.parametrize(
    "body",
    [
        # Text before BEGIN:VCALENDAR: an iCalendar stream starts with it (RFC 5545 3.4).
        b"Maintenance window, try again later\r\n"
        + _ics("BEGIN:VCALENDAR", "VERSION:2.0", *_vevent("m@t", "DTSTART:20261210T090000Z"),
               "END:VCALENDAR"),
        b'{"error": "rate limited"}',
        b"BEGIN:VCARD\r\nVERSION:3.0\r\nFN:Someone\r\nEND:VCARD\r\n",
    ],
)
def test_non_icalendar_200_bodies_are_rejected(mock_http, body):
    mock_http.add(responses.GET, CAL_URL, body=body)
    with pytest.raises(ValueError, match="did not return an iCalendar document"):
        _rows("events")


def test_event_outside_any_vcalendar_is_counted_as_damage(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0", *_vevent("in@t", "DTSTART:20261210T090000Z"),
        "END:VCALENDAR",
        *_vevent("orphan@t", "DTSTART:20261211T090000Z"),
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    with pytest.raises(ValueError, match="allow_partial_calendar"):
        _rows("events")
    assert [r["uid"] for r in _rows("events", allow_partial_calendar="true")] == ["in@t"]


def test_second_truncated_vcalendar_is_rejected(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0", *_vevent("ok@t", "DTSTART:20261210T090000Z"),
        "END:VCALENDAR",
        "BEGIN:VCALENDAR", "VERSION:2.0", *_vevent("cut@t", "DTSTART:20261211T090000Z"),
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    with pytest.raises(ValueError, match="truncated"):
        _rows("events")


# ----------------------------------------------------------------------
# 3. Floating values on a TZID series resolve in DTSTART's zone
# ----------------------------------------------------------------------

LA_SERIES_HEAD = [
    "BEGIN:VCALENDAR",
    "VERSION:2.0",
    "BEGIN:VEVENT",
    "UID:series@t",
    "DTSTART;TZID=America/Los_Angeles:20260105T090000",
    "DTEND;TZID=America/Los_Angeles:20260105T100000",
]


def _occurrence_ids(rows: list, uid: str = "series@t") -> list:
    return sorted(row["recurrence_id"] for row in rows if row["uid"] == uid)


def test_floating_until_on_a_tzid_series_is_read_in_dtstart_zone(mock_http):
    body = _ics(*LA_SERIES_HEAD, "RRULE:FREQ=DAILY;UNTIL=20260108T090000", "END:VEVENT",
                "END:VCALENDAR")
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=UTC_JAN_1, expand_past_days="0", expand_future_days="31")
    # 09:00 Pacific on 8 January is 17:00 UTC, so that instance is still inside UNTIL.
    assert _occurrence_ids(rows) == [
        "2026-01-05T17:00:00Z",
        "2026-01-06T17:00:00Z",
        "2026-01-07T17:00:00Z",
        "2026-01-08T17:00:00Z",
    ]


def test_utc_until_on_a_tzid_series_compares_in_utc(mock_http):
    body = _ics(*LA_SERIES_HEAD, "RRULE:FREQ=DAILY;UNTIL=20260108T165959Z", "END:VEVENT",
                "END:VCALENDAR")
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=UTC_JAN_1, expand_past_days="0", expand_future_days="31")
    # 17:00 UTC on 8 January is one second after UNTIL, so 7 January is the last instance.
    assert _occurrence_ids(rows)[-1] == "2026-01-07T17:00:00Z"


def test_floating_exdate_on_a_tzid_series_removes_the_local_instance(mock_http):
    body = _ics(*LA_SERIES_HEAD, "RRULE:FREQ=DAILY;COUNT=4", "EXDATE:20260106T090000",
                "END:VEVENT", "END:VCALENDAR")
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=UTC_JAN_1, expand_past_days="0", expand_future_days="31")
    # COUNT still counts the excluded instance, as in test_occurrences_apply_exdate....
    assert _occurrence_ids(rows) == [
        "2026-01-05T17:00:00Z", "2026-01-07T17:00:00Z", "2026-01-08T17:00:00Z",
    ]


def test_floating_recurrence_id_on_a_tzid_series_replaces_the_original(mock_http):
    body = _ics(
        *LA_SERIES_HEAD, "RRULE:FREQ=DAILY;COUNT=3", "END:VEVENT",
        "BEGIN:VEVENT", "UID:series@t", "RECURRENCE-ID:20260106T090000",
        "DTSTART;TZID=America/Los_Angeles:20260106T100000",
        "DTEND;TZID=America/Los_Angeles:20260106T110000", "SUMMARY:moved", "END:VEVENT",
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=UTC_JAN_1, expand_past_days="0", expand_future_days="31")
    assert _occurrence_ids(rows) == [
        "2026-01-05T17:00:00Z", "2026-01-06T17:00:00Z", "2026-01-07T17:00:00Z",
    ]
    replaced = [r for r in rows if r["recurrence_id"] == "2026-01-06T17:00:00Z"][0]
    assert replaced["is_override"] is True
    assert replaced["start_at"] == "2026-01-06T18:00:00+00:00"


def test_daylight_saving_keeps_local_time_and_utc_until_is_exact(mock_http):
    # DST starts on 8 March in New York: 09:00 local is 14:00 UTC before and 13:00 after.
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0", "BEGIN:VEVENT", "UID:dst@t",
        "DTSTART;TZID=America/New_York:20260307T090000",
        "DTEND;TZID=America/New_York:20260307T100000",
        "RRULE:FREQ=DAILY;UNTIL=20260309T130000Z", "END:VEVENT", "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=UTC_MAR_1, expand_past_days="0", expand_future_days="30")
    assert _occurrence_ids(rows, "dst@t") == [
        "2026-03-07T14:00:00Z", "2026-03-08T13:00:00Z", "2026-03-09T13:00:00Z",
    ]


def test_utc_until_one_second_early_excludes_the_last_instance_across_dst(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0", "BEGIN:VEVENT", "UID:dst@t",
        "DTSTART;TZID=America/New_York:20260307T090000",
        "DTEND;TZID=America/New_York:20260307T100000",
        "RRULE:FREQ=DAILY;UNTIL=20260309T125959Z", "END:VEVENT", "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=UTC_MAR_1, expand_past_days="0", expand_future_days="30")
    assert _occurrence_ids(rows, "dst@t") == ["2026-03-07T14:00:00Z", "2026-03-08T13:00:00Z"]


def test_timezone_variants_of_one_recurrence_id_map_to_one_key(mock_http):
    # 05:00 New York on 9 March (EDT) is 09:00 UTC.
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("tz@t", "DTSTART:20260302T090000Z", "RRULE:FREQ=WEEKLY;COUNT=3"),
        "BEGIN:VEVENT", "UID:tz@t", "RECURRENCE-ID;TZID=America/New_York:20260309T050000",
        "DTSTART:20260309T100000Z", "DTEND:20260309T110000Z", "SUMMARY:moved", "END:VEVENT",
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=UTC_MAR_1, expand_past_days="30", expand_future_days="30")
    assert _occurrence_ids(rows, "tz@t") == [
        "2026-03-02T09:00:00Z", "2026-03-09T09:00:00Z", "2026-03-16T09:00:00Z",
    ]
    replaced = [r for r in rows if r["recurrence_id"] == "2026-03-09T09:00:00Z"][0]
    assert replaced["is_override"] is True


# ----------------------------------------------------------------------
# 4. DATE-typed EXDATE and RECURRENCE-ID on a timed series
# ----------------------------------------------------------------------


def test_date_exdate_on_a_timed_series_removes_the_instance_on_that_date(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("ex@t", "DTSTART:20260302T090000Z", "RRULE:FREQ=WEEKLY;COUNT=3",
                 "EXDATE;VALUE=DATE:20260309"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=UTC_MAR_1, expand_past_days="30", expand_future_days="30")
    assert _occurrence_ids(rows, "ex@t") == ["2026-03-02T09:00:00Z", "2026-03-16T09:00:00Z"]
    (event,) = [r for r in _rows("events") if r["uid"] == "ex@t"]
    assert event["exdates"] == ["2026-03-09T09:00:00Z"]


def test_date_recurrence_id_on_a_timed_series_replaces_the_instance(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("rid@t", "DTSTART:20260302T090000Z", "RRULE:FREQ=WEEKLY;COUNT=3",
                 "SUMMARY:master"),
        "BEGIN:VEVENT", "UID:rid@t", "RECURRENCE-ID;VALUE=DATE:20260309",
        "DTSTART:20260309T100000Z", "DTEND:20260309T110000Z", "SUMMARY:moved", "END:VEVENT",
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=UTC_MAR_1, expand_past_days="30", expand_future_days="30")
    assert _occurrence_ids(rows, "rid@t") == [
        "2026-03-02T09:00:00Z", "2026-03-09T09:00:00Z", "2026-03-16T09:00:00Z",
    ]
    replaced = [r for r in rows if r["recurrence_id"] == "2026-03-09T09:00:00Z"][0]
    assert replaced["summary"] == "moved"
    assert replaced["is_override"] is True
    events = [r for r in _rows("events") if r["uid"] == "rid@t"]
    assert sorted(r["recurrence_id"] for r in events) == ["", "2026-03-09T09:00:00Z"]


# ----------------------------------------------------------------------
# 5. Charsets: honour the declared charset, a BOM, then UTF-8, never replace silently
# ----------------------------------------------------------------------

LATIN1_FEED = (
    "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:café-1\r\n"
    "DTSTART:20260302T090000Z\r\nSUMMARY:Réunion\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
).encode("latin-1")


def test_declared_latin1_charset_is_honoured(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=LATIN1_FEED,
                  content_type="text/calendar; charset=ISO-8859-1")
    (row,) = _rows("events")
    assert row["uid"] == "café-1"
    assert row["summary"] == "Réunion"


def test_undeclared_non_utf8_body_falls_back_and_is_flagged(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=LATIN1_FEED, content_type="text/calendar")
    (row,) = _rows("events")
    assert row["summary"] == "Réunion"
    (calendar,) = _rows("calendars")
    assert calendar["charset_fallback"] is True
    assert calendar["charset"] == "cp1252"


def test_utf8_bom_is_removed_and_the_body_is_not_flagged(mock_http):
    body = b"\xef\xbb\xbf" + _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0", *_vevent("bom@t", "DTSTART:20260302T090000Z",
                                                    "SUMMARY:Café"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body, content_type="text/calendar")
    (row,) = _rows("events")
    assert row["uid"] == "bom@t"
    (calendar,) = _rows("calendars")
    assert calendar["charset_fallback"] is False
    assert calendar["charset"] == "utf-8"


def test_body_that_does_not_decode_in_its_declared_charset_is_rejected(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=LATIN1_FEED,
                  content_type="text/calendar; charset=UTF-8")
    with pytest.raises(ValueError, match="declared charset"):
        _rows("events")


def test_uids_that_differ_only_in_non_ascii_bytes_stay_distinct(mock_http):
    body = (
        "BEGIN:VCALENDAR\r\nVERSION:2.0\r\n"
        "BEGIN:VEVENT\r\nUID:caf\xe9-1\r\nDTSTART:20260302T090000Z\r\nEND:VEVENT\r\n"
        "BEGIN:VEVENT\r\nUID:caf\xe8-1\r\nDTSTART:20260303T090000Z\r\nEND:VEVENT\r\n"
        "END:VCALENDAR\r\n"
    ).encode("latin-1")
    mock_http.add(responses.GET, CAL_URL, body=body, content_type="text/calendar")
    uids = [r["uid"] for r in _rows("events")]
    assert len(uids) == 2
    assert set(uids) == {"café-1", "cafè-1"}


def test_unknown_timezone_names_are_listed_in_the_calendars_row(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=(FIXTURES / "outlook_export.ics").read_bytes())
    (row,) = _rows("calendars")
    assert row["unresolved_timezones"] == ["Nowhere/Unknown"]


def test_calendars_row_carries_a_digest_of_the_body(mock_http):
    body = (FIXTURES / "google_export.ics").read_bytes()
    mock_http.add(responses.GET, CAL_URL, body=body)
    (row,) = _rows("calendars")
    assert row["content_sha256"] == hashlib.sha256(body).hexdigest()


# ----------------------------------------------------------------------
# 6. Every column is a function of the feed content
# ----------------------------------------------------------------------


def test_fetched_at_is_not_a_column_of_any_table():
    for schema in (EVENTS_SCHEMA, OCCURRENCES_SCHEMA, CALENDARS_SCHEMA):
        assert "fetched_at" not in {field.name for field in schema.fields}


def test_rows_do_not_change_when_the_feed_is_read_again(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=(FIXTURES / "recurrence.ics").read_bytes())
    early = datetime(2026, 3, 1, 12, 0, 0, tzinfo=timezone.utc)
    later = datetime(2026, 3, 1, 12, 0, 5, tzinfo=timezone.utc)
    for table in ("events", "calendars"):
        assert _rows(table, now=early) == _rows(table, now=later)
    occ_options = {"expand_past_days": "30", "expand_future_days": "60"}
    assert _rows("occurrences", now=early, **occ_options) == _rows(
        "occurrences", now=later, **occ_options
    )


# ----------------------------------------------------------------------
# 7. Duplicate keys within one feed resolve deterministically
# ----------------------------------------------------------------------


def test_duplicate_uid_without_sequence_prefers_the_newer_dtstamp(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("dup@t", "DTSTART:20260302T090000Z", "DTSTAMP:20260301T000000Z",
                 "SUMMARY:old"),
        *_vevent("dup@t", "DTSTART:20260302T090000Z", "DTSTAMP:20260310T000000Z",
                 "SUMMARY:new"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    (row,) = _rows("events")
    assert row["summary"] == "new"


def test_duplicate_uid_prefers_higher_sequence_then_later_last_modified(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("seq@t", "DTSTART:20260302T090000Z", "SEQUENCE:2",
                 "LAST-MODIFIED:20260101T000000Z", "SUMMARY:same sequence, older"),
        *_vevent("seq@t", "DTSTART:20260302T090000Z", "SEQUENCE:1",
                 "LAST-MODIFIED:20260601T000000Z", "SUMMARY:lower sequence"),
        *_vevent("seq@t", "DTSTART:20260302T090000Z", "SEQUENCE:2",
                 "LAST-MODIFIED:20260301T000000Z", "SUMMARY:winner"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    (row,) = _rows("events")
    assert row["summary"] == "winner"
    assert row["sequence"] == 2


def test_unsupported_rule_with_an_override_at_dtstart_emits_one_row(mock_http, caplog):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("hourly@t", "DTSTART:20260101T100000Z", "RRULE:FREQ=HOURLY"),
        *_vevent("hourly@t", "RECURRENCE-ID:20260101T100000Z",
                 "DTSTART:20260101T110000Z", "SUMMARY:moved"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    with caplog.at_level(logging.WARNING):
        rows = _rows("occurrences", now=UTC_JAN_1, expand_past_days="0", expand_future_days="2")
    assert [r["recurrence_id"] for r in rows] == ["2026-01-01T10:00:00Z"]
    assert rows[0]["is_override"] is True
    assert rows[0]["expansion_error"] == "unsupported RRULE FREQ HOURLY"
    assert "duplicate primary key" not in caplog.text


# ----------------------------------------------------------------------
# 8. Window and UNTIL edge cases, pinned so they stay correct
# ----------------------------------------------------------------------


def test_instance_in_progress_at_window_start_is_included(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0", "BEGIN:VEVENT", "UID:run@t",
        "DTSTART:20260310T090000Z", "DTEND:20260310T120000Z",
        "RRULE:FREQ=DAILY;COUNT=2", "END:VEVENT", "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=datetime(2026, 3, 10, 10, 30, tzinfo=timezone.utc),
                 expand_past_days="0", expand_future_days="1")
    assert _occurrence_ids(rows, "run@t") == ["2026-03-10T09:00:00Z", "2026-03-11T09:00:00Z"]


def test_until_is_inclusive_of_an_instance_at_exactly_that_time(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0", "BEGIN:VEVENT", "UID:u@t",
        "DTSTART:20260302T090000Z", "RRULE:FREQ=WEEKLY;UNTIL=20260316T090000Z",
        "END:VEVENT", "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=UTC_MAR_1, expand_past_days="0", expand_future_days="30")
    assert _occurrence_ids(rows, "u@t") == [
        "2026-03-02T09:00:00Z", "2026-03-09T09:00:00Z", "2026-03-16T09:00:00Z",
    ]


# ----------------------------------------------------------------------
# 9. Partial reads report what was skipped
# ----------------------------------------------------------------------


def test_partial_read_counts_rejected_events_in_the_calendars_row(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("ok@t", "DTSTART:20261210T090000Z"),
        *_vevent("bad@t", "DTSTART:2026-12-10T09:00:00Z"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    (row,) = _rows("calendars", allow_partial_calendar="true")
    assert row["rejected_events"] == 1
    assert row["damaged_components"] == 0
    assert row["event_count"] == 1
    with pytest.raises(ValueError, match="allow_partial_calendar"):
        _rows("calendars")


def test_schema_exposes_the_integrity_counters():
    names = {field.name for field in CALENDARS_SCHEMA.fields}
    assert {"rejected_events", "damaged_components", "skipped_lines", "duplicate_events",
            "unresolved_timezones", "content_sha256", "charset",
            "charset_fallback"} <= names


# ----------------------------------------------------------------------
# Round 2: stray END lines, UTC series, all-day series, key order, log counts
# ----------------------------------------------------------------------


def test_stray_end_after_garbled_begin_is_damage(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("a@t", "DTSTART:20261210T090000Z"),
        "BEGlN:VEVENT", "UID:b@t", "DTSTART:20261211T090000Z", "END:VEVENT",
        *_vevent("c@t", "DTSTART:20261212T090000Z"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    with pytest.raises(ValueError, match="allow_partial_calendar"):
        _rows("events")
    rows = _rows("events", allow_partial_calendar="true")
    assert sorted(r["uid"] for r in rows) == ["a@t", "c@t"]
    (calendar,) = _rows("calendars", allow_partial_calendar="true")
    assert calendar["damaged_components"] == 1


def test_unclosed_vtimezone_keeps_later_events_in_a_partial_read(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0", "BEGIN:VTIMEZONE", "TZID:Europe/Berlin",
        *_vevent("x@t", "DTSTART:20261210T090000Z"),
        *_vevent("y@t", "DTSTART:20261211T090000Z"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("events", allow_partial_calendar="true")
    assert sorted(r["uid"] for r in rows) == ["x@t", "y@t"]
    (row,) = _rows("calendars", allow_partial_calendar="true")
    assert row["damaged_components"] == 1


def test_utc_series_reads_floating_until_and_exdate_in_utc(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0", "X-WR-TIMEZONE:Asia/Tokyo",
        "BEGIN:VEVENT", "UID:utc@t", "DTSTART:20250301T170000Z",
        "DTEND:20250301T180000Z", "RRULE:FREQ=DAILY;UNTIL=20250305T170000",
        "EXDATE:20250303T170000", "END:VEVENT", "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=datetime(2025, 2, 28, tzinfo=timezone.utc),
                 expand_past_days="0", expand_future_days="14")
    assert _occurrence_ids(rows, "utc@t") == [
        "2025-03-01T17:00:00Z", "2025-03-02T17:00:00Z",
        "2025-03-04T17:00:00Z", "2025-03-05T17:00:00Z",
    ]


def test_duplicate_uid_keeps_the_newer_copy_wherever_it_sits_in_the_feed(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("d@t", "DTSTART:20260302T090000Z", "SEQUENCE:3", "SUMMARY:newer"),
        *_vevent("d@t", "DTSTART:20260302T090000Z", "SEQUENCE:2", "SUMMARY:older"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    (row,) = _rows("events")
    assert row["summary"] == "newer"
    (calendar,) = _rows("calendars")
    assert calendar["duplicate_events"] == 1


def test_exact_tie_between_duplicates_keeps_the_later_copy(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("t@t", "DTSTART:20260302T090000Z", "SEQUENCE:1", "SUMMARY:first copy"),
        *_vevent("t@t", "DTSTART:20260302T090000Z", "SEQUENCE:1", "SUMMARY:later copy"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    (row,) = _rows("events")
    assert row["summary"] == "later copy"


def test_all_day_series_with_timed_exdate_and_override_keys_by_date(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        "BEGIN:VEVENT", "UID:allday@t", "DTSTART;VALUE=DATE:20260302",
        "RRULE:FREQ=WEEKLY;COUNT=3", "EXDATE;TZID=Europe/Berlin:20260309T000000", "END:VEVENT",
        "BEGIN:VEVENT", "UID:allday@t", "RECURRENCE-ID;TZID=Europe/Berlin:20260316T000000",
        "DTSTART;VALUE=DATE:20260317", "DTEND;VALUE=DATE:20260318", "SUMMARY:moved",
        "END:VEVENT", "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=UTC_MAR_1, expand_past_days="0", expand_future_days="60")
    assert _occurrence_ids(rows, "allday@t") == ["2026-03-02", "2026-03-16"]
    moved = [r for r in rows if r["recurrence_id"] == "2026-03-16"][0]
    assert moved["is_override"] is True
    assert moved["start_date"] == "2026-03-17"
    (event,) = [r for r in _rows("events") if r["uid"] == "allday@t" and r["recurrence_id"] == ""]
    assert event["exdates"] == ["2026-03-09"]


@pytest.mark.parametrize("override_first", [False, True], ids=["master-first", "override-first"])
def test_floating_recurrence_id_keys_the_same_whichever_order_the_feed_lists_it(
    mock_http, override_first
):
    header, master_head = LA_SERIES_HEAD[:2], LA_SERIES_HEAD[2:]
    master = [*master_head, "RRULE:FREQ=DAILY;COUNT=3", "END:VEVENT"]
    override = [
        "BEGIN:VEVENT", "UID:series@t", "RECURRENCE-ID:20260106T090000",
        "DTSTART;TZID=America/Los_Angeles:20260106T100000",
        "DTEND;TZID=America/Los_Angeles:20260106T110000", "SUMMARY:moved", "END:VEVENT",
    ]
    parts = override + master if override_first else master + override
    body = _ics(*header, *parts, "END:VCALENDAR")
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=UTC_JAN_1, expand_past_days="0", expand_future_days="31")
    assert _occurrence_ids(rows) == [
        "2026-01-05T17:00:00Z", "2026-01-06T17:00:00Z", "2026-01-07T17:00:00Z",
    ]


def test_unsupported_rule_is_logged_with_a_count(mock_http, caplog):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        "BEGIN:VEVENT", "UID:h@t", "DTSTART:20260101T100000Z", "RRULE:FREQ=HOURLY", "END:VEVENT",
        "BEGIN:VEVENT", "UID:cap@t", "DTSTART:20260101T100000Z", "RRULE:FREQ=DAILY",
        "END:VEVENT", "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    with caplog.at_level(logging.WARNING):
        _rows("occurrences", now=UTC_JAN_1, expand_past_days="0", expand_future_days="2",
              max_occurrences_per_event="1")
    assert "1 series could not be expanded and 1 truncated" in caplog.text


def test_merged_build_reads_all_day_series_with_timed_exdate(mock_http):
    # The merged single-file source is what Spark ships; its module namespace differs
    # from the per-module one (it does `import time`), so it needs its own check.
    import importlib  # pylint: disable=import-outside-toplevel
    from types import SimpleNamespace  # pylint: disable=import-outside-toplevel

    merged = importlib.import_module(
        "databricks.labs.community_connector.sources.ical._generated_ical_python_source"
    )
    registered = []
    merged.register_lakeflow_source(
        SimpleNamespace(dataSource=SimpleNamespace(register=registered.append))
    )
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        "BEGIN:VEVENT", "UID:merged@t", "DTSTART;VALUE=DATE:20260302",
        "RRULE:FREQ=WEEKLY;COUNT=3", "EXDATE;TZID=Europe/Berlin:20260309T000000", "END:VEVENT",
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    options = {"tableName": "events", "calendar_url": CAL_URL}
    instance = registered[0](options)
    iterator, _ = instance.lakeflow_connect.read_table("events", None, options)
    (row,) = list(iterator)
    assert row["exdates"] == ["2026-03-09"]


def test_lost_parent_begin_before_an_alarm_keeps_the_calendar_open(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("a@t", "DTSTART:20261210T090000Z"),
        "UID:b@t", "DTSTART:20261211T090000Z",
        "BEGIN:VALARM", "ACTION:DISPLAY", "TRIGGER:-PT15M", "END:VALARM",
        "END:VEVENT",
        *_vevent("c@t", "DTSTART:20261212T090000Z"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    with pytest.raises(ValueError, match="allow_partial_calendar"):
        _rows("events")
    rows = _rows("events", allow_partial_calendar="true")
    assert sorted(r["uid"] for r in rows) == ["a@t", "c@t"]


def test_series_outside_the_window_that_cannot_expand_is_counted(mock_http, caplog):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0", "BEGIN:VEVENT", "UID:old-h@t",
        "DTSTART:20250101T100000Z", "RRULE:FREQ=HOURLY", "END:VEVENT", "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    with caplog.at_level(logging.WARNING):
        _rows("occurrences", now=datetime(2026, 12, 17, tzinfo=timezone.utc),
              expand_past_days="0", expand_future_days="2")
    assert "1 series could not be expanded" in caplog.text


# ----------------------------------------------------------------------
# 11. Review round 2: damage, overflow, zones, ordering and scope
# ----------------------------------------------------------------------

BROKEN_RECURRENCE_ID_FEED = _ics(
    "BEGIN:VCALENDAR", "VERSION:2.0",
    *_vevent("s@t", "DTSTART:20260302T090000Z", "DTEND:20260302T100000Z",
             "RRULE:FREQ=DAILY;COUNT=5"),
    # The unbalanced quote makes this RECURRENCE-ID line unreadable. Kept without it, the
    # override would be a second master and replace the whole series.
    *_vevent("s@t", 'RECURRENCE-ID;TZID="Europe/Berlin:20260303T090000',
             "DTSTART:20260303T100000Z", "DTEND:20260303T110000Z", "SUMMARY:moved"),
    "END:VCALENDAR",
)


def test_malformed_line_inside_a_vevent_fails_the_read_by_default(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=BROKEN_RECURRENCE_ID_FEED)
    with pytest.raises(ValueError, match="damaged component"):
        _rows("occurrences", now=UTC_MAR_1)


def test_malformed_line_inside_a_vevent_drops_it_under_partial_without_a_second_master(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("s@t", "DTSTART:20260302T090000Z", "DTEND:20260302T100000Z",
                 "RRULE:FREQ=DAILY;COUNT=5"),
        *_vevent("s@t", 'RECURRENCE-ID;TZID="Europe/Berlin:20260303T090000',
                 "DTSTART:20260303T100000Z", "DTEND:20260303T110000Z", "SUMMARY:moved"),
        *_vevent("other@t", "DTSTART:20260304T090000Z", "DTEND:20260304T100000Z"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=UTC_MAR_1, allow_partial_calendar="true")
    # The intact master keeps its instances; the damaged override is dropped, so the
    # 2026-03-03 instance is the master's, not the moved one.
    instance = [
        row for row in rows
        if row["uid"] == "s@t" and row["recurrence_id"] == "2026-03-03T09:00:00Z"
    ]
    assert len(instance) == 1
    assert instance[0]["start_at"] == "2026-03-03T09:00:00+00:00"
    events = _rows("events", now=UTC_MAR_1, allow_partial_calendar="true")
    assert "other@t" in {row["uid"] for row in events}


def test_event_whose_times_overflow_is_rejected_without_failing_a_partial_read(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("good@t", "DTSTART:20260302T090000Z", "DTEND:20260302T100000Z"),
        *_vevent("huge@t", "DTSTART:20260302T090000Z", "DURATION:P9999999999W"),
        *_vevent("edge@t", "DTSTART;TZID=Asia/Tokyo:00010101T000000", "DTEND:20260302T100000Z"),
        *_vevent("end@t", "DTSTART:99991231T000000Z", "DURATION:P2D"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("events", now=UTC_MAR_1, allow_partial_calendar="true")
    assert [row["uid"] for row in rows] == ["good@t"]


def test_malformed_duration_rejects_the_event_instead_of_keeping_it_without_an_end(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("d@t", "DTSTART:20260302T090000Z", "DURATION:P9999999999W"),
        *_vevent("ok@t", "DTSTART:20260302T090000Z", "DTEND:20260302T100000Z"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("events", now=UTC_MAR_1, allow_partial_calendar="true")
    assert [row["uid"] for row in rows] == ["ok@t"]


def test_series_whose_span_overflows_is_rejected_and_the_rest_still_read(mock_http):
    # The series' end (start plus span) is past datetime.max, so the series is rejected
    # as one event rather than failing the read.
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("far@t", "DTSTART:99991230T090000Z", "DURATION:P2D",
                 "RRULE:FREQ=WEEKLY;COUNT=3"),
        *_vevent("ok@t", "DTSTART:20260302T090000Z", "DTEND:20260302T100000Z"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    with pytest.raises(ValueError, match="could not be read"):
        _rows("occurrences", now=UTC_MAR_1)
    rows = _rows("events", now=UTC_MAR_1, allow_partial_calendar="true")
    assert {row["uid"] for row in rows} == {"ok@t"}


def test_empty_until_is_a_malformed_rule_not_an_open_series(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("u@t", "DTSTART:20260302T090000Z", "DTEND:20260302T100000Z",
                 "RRULE:FREQ=DAILY;UNTIL="),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=UTC_MAR_1)
    assert len(rows) == 1
    assert "UNTIL" in rows[0]["expansion_error"]


def test_outlook_central_europe_zone_name_is_mapped_not_read_as_utc(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("z@t", 'DTSTART;TZID="Central Europe Standard Time":20250106T090000',
                 'DTEND;TZID="Central Europe Standard Time":20250106T100000'),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    (row,) = _rows("events", now=UTC_JAN_1)
    assert row["start_at"] == "2025-01-06T08:00:00+00:00"


def test_two_closed_vcalendars_contribute_all_their_events(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("a@t", "DTSTART:20260302T090000Z", "DTEND:20260302T100000Z"),
        "END:VCALENDAR",
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("b@t", "DTSTART:20260303T090000Z", "DTEND:20260303T100000Z"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("events", now=UTC_MAR_1)
    assert sorted(row["uid"] for row in rows) == ["a@t", "b@t"]


def test_multi_day_instance_in_progress_at_window_start_survives_the_lookback(mock_http):
    # The instance starting 2026-03-09 runs until 2026-03-13 11:00, so it overlaps the
    # window start at 2026-03-13 00:00. Its span is longer than the lookback margin.
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("run@t", "DTSTART:20260301T090000Z", "DTEND:20260305T110000Z",
                 "RRULE:FREQ=DAILY"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=datetime(2026, 3, 13, tzinfo=timezone.utc),
                 expand_past_days="0", expand_future_days="1")
    assert "2026-03-09T09:00:00Z" in _occurrence_ids(rows, "run@t")


def test_newer_copy_listed_first_wins_on_dtstamp(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("dup@t", "DTSTART:20260302T090000Z", "DTSTAMP:20260310T000000Z",
                 "SUMMARY:new"),
        *_vevent("dup@t", "DTSTART:20260302T090000Z", "DTSTAMP:20260301T000000Z",
                 "SUMMARY:old"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    (row,) = _rows("events")
    assert row["summary"] == "new"


def test_newer_last_modified_listed_first_wins_at_equal_sequence(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("dup@t", "DTSTART:20260302T090000Z", "SEQUENCE:2",
                 "LAST-MODIFIED:20260310T000000Z", "SUMMARY:new"),
        *_vevent("dup@t", "DTSTART:20260302T090000Z", "SEQUENCE:2",
                 "LAST-MODIFIED:20260301T000000Z", "SUMMARY:old"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    (row,) = _rows("events")
    assert row["summary"] == "new"


def test_all_day_until_on_the_last_instance_keeps_that_instance(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("allday@t", "DTSTART;VALUE=DATE:20260302", "DTEND;VALUE=DATE:20260303",
                 "RRULE:FREQ=WEEKLY;UNTIL=20260316"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=UTC_JAN_1)
    assert _occurrence_ids(rows, "allday@t") == ["2026-03-02", "2026-03-09", "2026-03-16"]


def test_override_moved_out_of_the_window_removes_its_original_instance(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("mv@t", "DTSTART:20260302T090000Z", "DTEND:20260302T100000Z",
                 "RRULE:FREQ=WEEKLY;COUNT=5"),
        *_vevent("mv@t", "RECURRENCE-ID:20260309T090000Z", "DTSTART:20260601T090000Z",
                 "DTEND:20260601T100000Z"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("occurrences", now=UTC_MAR_1, expand_future_days="30")
    assert _occurrence_ids(rows, "mv@t") == [
        "2026-03-02T09:00:00Z", "2026-03-16T09:00:00Z",
        "2026-03-23T09:00:00Z", "2026-03-30T09:00:00Z",
    ]


def test_unique_by_key_refuses_a_duplicate_key_instead_of_dropping_a_row():
    rows = [{"uid": "a", "n": 1}, {"uid": "a", "n": 2}]
    with pytest.raises(CalendarIntegrityError, match="primary key"):
        ical_module._unique_by_key(rows, ["uid"], "k")


def test_clean_read_logs_its_size_and_digest(mock_http, caplog):
    body = _ics("BEGIN:VCALENDAR", "VERSION:2.0",
                *_vevent("l@t", "DTSTART:20260302T090000Z", "DTEND:20260302T100000Z"),
                "END:VCALENDAR")
    mock_http.add(responses.GET, CAL_URL, body=body)
    caplog.set_level(logging.INFO, logger=ical_module.__name__)
    _rows("events", now=UTC_MAR_1)
    assert any("table events: 1 VEVENT(s), 1 row(s)" in r.getMessage() for r in caplog.records)


OVERFLOWING_KEY_LINES = [
    "EXDATE;VALUE=DATE:99991231",
    "EXDATE:99991231T200000",
    "RDATE;VALUE=DATE:99991231",
]


@pytest.mark.parametrize("table", ["events", "occurrences"])
@pytest.mark.parametrize("bad_line", OVERFLOWING_KEY_LINES)
def test_value_that_overflows_when_keyed_rejects_only_its_event(mock_http, table, bad_line):
    # Keys are built against the series' zone after the build step, so this overflow must
    # be caught there too; otherwise one value fails the read for the whole feed.
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("bad@t", "DTSTART;TZID=America/Los_Angeles:20240101T200000",
                 "DTEND;TZID=America/Los_Angeles:20240101T210000",
                 "RRULE:FREQ=DAILY;COUNT=2", bad_line),
        *_vevent("good@t", "DTSTART:20260302T090000Z", "DTEND:20260302T100000Z"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    with pytest.raises(ValueError, match="could not be read"):
        _rows(table, now=UTC_MAR_1)
    rows = _rows(table, now=UTC_MAR_1, allow_partial_calendar="true")
    uids = {row["uid"] for row in rows}
    assert "bad@t" not in uids
    if table == "events":
        assert uids == {"good@t"}


def test_malformed_lines_outside_identity_properties_keep_the_event(mock_http):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        "BEGIN:VEVENT", "UID:a@t", "DTSTART:20260302T090000Z", "DTEND:20260302T100000Z",
        "DESCRIPTION:Agenda", "Bring laptops",
        "END:VEVENT",
        *_vevent("b@t", "DTSTART:20260303T090000Z", "DTEND:20260303T100000Z",
                 'ATTENDEE;CN="Smith, John:mailto:john@example.com'),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    rows = _rows("events", now=UTC_MAR_1)
    assert sorted(row["uid"] for row in rows) == ["a@t", "b@t"]


def test_read_table_refuses_duplicate_primary_keys_from_the_expander(mock_http, monkeypatch):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("dupe@t", "DTSTART:20260302T090000Z", "DTEND:20260302T100000Z",
                 "RRULE:FREQ=DAILY;COUNT=2"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    expand = ical_module.occurrence_rows

    def expand_with_a_repeated_row(*args, **kwargs):
        rows = expand(*args, **kwargs)
        return rows + rows[:1]

    monkeypatch.setattr(ical_module, "occurrence_rows", expand_with_a_repeated_row)
    with pytest.raises(ValueError, match="primary key"):
        _rows("occurrences", now=UTC_MAR_1)


@pytest.mark.parametrize("table", ["events", "occurrences"])
def test_floating_end_overflowing_in_the_series_zone_rejects_only_its_event(mock_http, table):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("bad@t", "DTSTART;TZID=America/Los_Angeles:99991231T100000",
                 "DTEND:99991231T235900", "RRULE:FREQ=DAILY;COUNT=1"),
        *_vevent("good@t", "DTSTART:20260302T090000Z", "DTEND:20260302T100000Z"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    with pytest.raises(ValueError, match="could not be read"):
        _rows(table, now=UTC_MAR_1)
    rows = _rows(table, now=UTC_MAR_1, allow_partial_calendar="true")
    assert "bad@t" not in {row["uid"] for row in rows}


@pytest.mark.parametrize("table", ["events", "occurrences"])
def test_override_start_overflowing_in_the_series_zone_leaves_the_master_intact(mock_http, table):
    body = _ics(
        "BEGIN:VCALENDAR", "VERSION:2.0",
        *_vevent("ser@t", "DTSTART;TZID=America/Los_Angeles:20250101T100000",
                 "DTEND;TZID=America/Los_Angeles:20250101T110000", "RRULE:FREQ=DAILY;COUNT=3"),
        *_vevent("ser@t", "RECURRENCE-ID;TZID=America/Los_Angeles:20250102T100000",
                 "DTSTART:99991231T233000", "DTEND:99991231T235900"),
        *_vevent("good@t", "DTSTART:20260302T090000Z", "DTEND:20260302T100000Z"),
        "END:VCALENDAR",
    )
    mock_http.add(responses.GET, CAL_URL, body=body)
    with pytest.raises(ValueError, match="could not be read"):
        _rows(table, now=UTC_MAR_1)
    rows = _rows(table, now=UTC_MAR_1, allow_partial_calendar="true")
    assert not any((row["start_at"] or "").startswith("9999") for row in rows)
    if table == "events":
        assert "good@t" in {row["uid"] for row in rows}


# ----------------------------------------------------------------------
# 12. Pipeline fixtures: a good run, then a damaged feed on the same table
# ----------------------------------------------------------------------

GOOD_FIXTURE = FIXTURES / "google_export.ics"
DAMAGED_FIXTURE = FIXTURES / "damaged_unclosed_vevent.ics"
EMPTY_FIXTURE = FIXTURES / "empty_calendar.ics"
# raw.githubusercontent.com serves .ics as text/plain, and a valid calendar must still read.
RAW_GITHUB_CONTENT_TYPE = "text/plain; charset=utf-8"


def test_good_fixture_served_as_raw_github_text_plain_is_read(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=GOOD_FIXTURE.read_bytes(),
                  content_type=RAW_GITHUB_CONTENT_TYPE)
    assert _rows("events")


def test_damaged_fixture_fails_the_read_and_drops_only_the_unclosed_event_when_partial(mock_http):
    # second@fixture never closes, so it is the damaged component. third@fixture is intact
    # and is read, not swallowed by second.
    mock_http.add(responses.GET, CAL_URL, body=DAMAGED_FIXTURE.read_bytes(),
                  content_type=RAW_GITHUB_CONTENT_TYPE)
    with pytest.raises(ValueError, match="damaged component"):
        _rows("events")
    rows = _rows("events", allow_partial_calendar="true")
    assert [row["uid"] for row in rows] == ["first@fixture", "third@fixture"]


def test_empty_fixture_fails_the_read_unless_empty_is_allowed(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=EMPTY_FIXTURE.read_bytes(),
                  content_type=RAW_GITHUB_CONTENT_TYPE)
    with pytest.raises(ValueError, match="allow_empty_calendar"):
        _rows("events")
    assert not _rows("events", allow_empty_calendar="true")


def test_damaged_second_run_fails_and_leaves_the_first_run_rows_untouched():
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        mock.add(responses.GET, CAL_URL, body=GOOD_FIXTURE.read_bytes(),
                 content_type=RAW_GITHUB_CONTENT_TYPE)
        first_run = _rows("events")
    assert first_run
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        mock.add(responses.GET, CAL_URL, body=DAMAGED_FIXTURE.read_bytes(),
                 content_type=RAW_GITHUB_CONTENT_TYPE)
        # The read raises before any rows are produced, so the destination keeps run 1.
        with pytest.raises(ValueError, match="damaged component"):
            _rows("events")
