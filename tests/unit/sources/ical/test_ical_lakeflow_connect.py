"""Tests for the iCalendar LakeflowConnect connector.

Everything here is hermetic. The focused tests mock HTTP with ``responses`` and read
the fixture calendars next to this file. The shared ``LakeflowConnectTests`` harness
runs the interface contract against the simulator spec in
``source_simulator/specs/ical``, which serves the corpus as a VCALENDAR.
"""

import hashlib
import importlib
import json
import pickle
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest
import requests
import responses
from pyspark.sql.types import ArrayType, MapType, StructType

from databricks.labs.community_connector.libs.utils import parse_value
from databricks.labs.community_connector.sources.ical import _http
from databricks.labs.community_connector.sources.ical import ical as ical_module
from databricks.labs.community_connector.sources.ical._schemas import (
    CALENDARS_SCHEMA,
    EVENTS_SCHEMA,
    OCCURRENCES_SCHEMA,
)
from databricks.labs.community_connector.sources.ical.ical import (
    IcalLakeflowConnect,
    calendar_key,
)
from tests.unit.sources.test_suite import LakeflowConnectTests

FIXTURES = Path(__file__).parent / "fixtures"
CAL_URL = "https://calendar.example.com/ical/team.ics"
CAL_BASE = "https://calendar.example.com"
SECRET_TOKEN = "s3cr3t-feed-token-XYZ"
SECRET_URL = (
    "https://calendar.example.com/calendar/ical/user%40example.com/"
    f"private-{SECRET_TOKEN}/basic.ics"
)


def _fixture(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def _opts(**extra) -> dict:
    return {"calendar_url": CAL_URL, **extra}


def _read(connector, table, opts):
    iterator, offset = connector.read_table(table, None, opts)
    return list(iterator), offset


def _by_uid(rows, uid, recurrence_id=""):
    matches = [r for r in rows if r["uid"] == uid and r["recurrence_id"] == recurrence_id]
    assert len(matches) == 1, f"expected one row for {uid!r} / {recurrence_id!r}"
    return matches[0]


@pytest.fixture
def sleeps(monkeypatch):
    """Record backoff sleeps instead of waiting."""
    waits: list = []
    monkeypatch.setattr(_http, "time", SimpleNamespace(sleep=waits.append))
    return waits


@pytest.fixture
def mock_http():
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        yield mock


# ----------------------------------------------------------------------
# Metadata, schemas and option validation
# ----------------------------------------------------------------------


def test_list_tables_and_metadata():
    connector = IcalLakeflowConnect({})
    assert connector.list_tables() == ["events", "occurrences", "calendars"]
    assert connector.read_table_metadata("events", _opts()) == {
        "primary_keys": ["calendar_key", "uid", "recurrence_id"],
        "ingestion_type": "snapshot",
    }
    assert connector.read_table_metadata("occurrences", _opts())["primary_keys"] == [
        "calendar_key", "uid", "recurrence_id",
    ]
    assert connector.read_table_metadata("calendars", _opts()) == {
        "primary_keys": ["calendar_key"],
        "ingestion_type": "snapshot",
    }


def test_schemas_use_structs_and_longs_not_maps():
    connector = IcalLakeflowConnect({})
    for table, expected in (
        ("events", EVENTS_SCHEMA),
        ("occurrences", OCCURRENCES_SCHEMA),
        ("calendars", CALENDARS_SCHEMA),
    ):
        schema = connector.get_table_schema(table, _opts())
        assert schema == expected
        names = [f.name for f in schema.fields]
        assert len(names) == len(set(names))

    def walk(data_type):
        assert not isinstance(data_type, MapType), "Use StructType, not MapType"
        if isinstance(data_type, StructType):
            for field in data_type.fields:
                walk(field.dataType)
        if isinstance(data_type, ArrayType):
            walk(data_type.elementType)

    for field in EVENTS_SCHEMA.fields:
        walk(field.dataType)
    assert EVENTS_SCHEMA["sequence"].dataType.typeName() == "long"
    assert EVENTS_SCHEMA["attendees"].dataType.elementType["rsvp"].dataType.typeName() == "boolean"


@pytest.mark.parametrize("value", ["", "   "])
def test_missing_calendar_url_is_rejected(value):
    with pytest.raises(ValueError, match="calendar_url"):
        IcalLakeflowConnect({}).read_table("events", None, {"calendar_url": value})


@pytest.mark.parametrize("bad", ["ftp://calendar.example.com/x.ics", "not a url", "https://"])
def test_non_http_calendar_url_is_rejected(bad):
    with pytest.raises(ValueError, match="calendar_url"):
        IcalLakeflowConnect({}).read_table("events", None, {"calendar_url": bad})


def test_bad_calendar_url_error_does_not_echo_it():
    with pytest.raises(ValueError) as exc:
        bad_url = "ftp://x/" + SECRET_TOKEN
        IcalLakeflowConnect({}).read_table("events", None, {"calendar_url": bad_url})
    assert SECRET_TOKEN not in str(exc.value)


@pytest.mark.parametrize(
    "option, value",
    [
        ("max_calendar_bytes", "0"),
        ("max_calendar_bytes", "lots"),
        ("expand_past_days", "-1"),
        ("expand_future_days", "-5"),
        ("max_occurrences_per_event", "0"),
    ],
)
def test_bad_table_option_names_the_option(option, value):
    with pytest.raises(ValueError, match=option):
        IcalLakeflowConnect({}).get_table_schema("occurrences", _opts(**{option: value}))


def test_unknown_table_is_rejected():
    with pytest.raises(ValueError, match="not supported"):
        IcalLakeflowConnect({}).read_table("nope", None, _opts())


@pytest.mark.parametrize(
    "options, message",
    [
        ({"auth_type": "basic", "username": "u"}, "requires the 'username' and 'password'"),
        ({"auth_type": "bearer"}, "requires the 'token'"),
        ({"auth_type": "oauth"}, "auth_type"),
        ({"extra_headers": "not-json"}, "extra_headers"),
        ({"extra_headers": '{"X-Count": 3}'}, "extra_headers"),
        ({"timeout_seconds": "0"}, "timeout_seconds"),
    ],
)
def test_connection_options_are_validated(options, message):
    with pytest.raises(ValueError, match=message):
        IcalLakeflowConnect(options)


def test_extra_headers_error_does_not_echo_value():
    with pytest.raises(ValueError) as exc:
        IcalLakeflowConnect({"extra_headers": '{"Authorization": "SECRET-VALUE"'})
    assert "SECRET-VALUE" not in str(exc.value)


def test_connector_survives_pickling_without_a_live_session(mock_http):
    connector = IcalLakeflowConnect({"auth_type": "bearer", "token": "t", "base_url": CAL_BASE})
    _ = connector._client  # create the session so pickling must drop it
    clone = pickle.loads(pickle.dumps(connector))
    mock_http.add(responses.GET, CAL_URL, body=_fixture("google_export.ics"))
    rows, _ = _read(clone, "calendars", _opts())
    assert rows[0]["name"] == "Family Calendar"


# ----------------------------------------------------------------------
# Calendar identity and secrets
# ----------------------------------------------------------------------


def test_calendar_key_is_a_digest_and_webcal_maps_to_https(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("google_export.ics"))
    rows, _ = _read(IcalLakeflowConnect({}), "calendars", _opts())
    expected = hashlib.sha256(CAL_URL.encode()).hexdigest()[:32]
    assert rows[0]["calendar_key"] == expected
    webcal_url = "webcal://calendar.example.com/ical/team.ics"
    webcal = ical_module._calendar_url_option({"calendar_url": webcal_url})
    assert calendar_key(webcal) == expected


def test_webcal_scheme_is_fetched_over_https(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("google_export.ics"))
    webcal_opts = _opts(calendar_url="webcal://calendar.example.com/ical/team.ics")
    rows, _ = _read(IcalLakeflowConnect({}), "calendars", webcal_opts)
    assert rows[0]["event_count"] == 3
    assert mock_http.calls[0].request.url == CAL_URL


def test_secret_url_never_reaches_rows_offsets_or_errors(mock_http):
    mock_http.add(responses.GET, SECRET_URL, status=404)
    connector = IcalLakeflowConnect({})
    with pytest.raises(RuntimeError) as exc:
        connector.read_table("events", None, {"calendar_url": SECRET_URL})
    assert SECRET_TOKEN not in str(exc.value)
    assert "calendar.example.com" in str(exc.value)

    mock_http.replace(responses.GET, SECRET_URL, body=_fixture("google_export.ics"))
    rows, offset = _read(connector, "events", {"calendar_url": SECRET_URL})
    assert offset == {}
    assert SECRET_TOKEN not in json.dumps(rows, default=str)
    assert SECRET_TOKEN not in json.dumps(offset)


def test_offset_is_empty_for_snapshot_tables(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("google_export.ics"))
    for table in ("events", "occurrences", "calendars"):
        _, offset = _read(IcalLakeflowConnect({}), table, _opts())
        assert offset == {}


# ----------------------------------------------------------------------
# Parsing the three publishers
# ----------------------------------------------------------------------


def test_google_export_events(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("google_export.ics"))
    rows, _ = _read(IcalLakeflowConnect({}), "events", _opts())
    assert len(rows) == 3

    timed = _by_uid(rows, "g-evt-1@google.com")
    assert timed["summary"] == "Dentist, Dr. Smith; follow-up"
    assert timed["description"] == "Bring the, the; snacks\nand \\ the map"
    assert timed["location"] == "Kitchen, upstairs"
    assert timed["start_at"] == "2026-03-15T10:00:00+00:00"
    assert timed["end_at"] == "2026-03-15T11:00:00+00:00"
    assert timed["duration_seconds"] == 3600
    assert timed["is_all_day"] is False
    assert timed["start_date"] is None and timed["end_date"] is None
    assert timed["categories"] == ["Health", "Family"]
    assert timed["organizer"] == {"cn": "Alice Example", "email": "alice@example.com"}
    assert timed["attendees"] == [
        {"cn": "Bob", "email": "bob@example.com", "role": "REQ-PARTICIPANT",
         "partstat": "ACCEPTED", "rsvp": True},
        {"cn": "Doe, Jane: Ops", "email": "jane@example.com", "role": None,
         "partstat": "NEEDS-ACTION", "rsvp": None},
    ]
    assert timed["geo"] == {"lat": pytest.approx(37.386013), "lon": pytest.approx(-122.082932)}
    assert timed["sequence"] == 2
    assert timed["url"] == "https://example.com/appointments/1"
    assert timed["alarms"] == [
        {"action": "DISPLAY", "trigger": "-PT30M", "description": "Reminder"}
    ]
    assert json.loads(timed["raw_properties"]) == {
        "X-GOOGLE-CONFERENCE": "https://meet.example.com/abc"
    }
    assert timed["recurrence_id"] == ""
    assert timed["last_modified_at"] == "2026-03-01T08:00:00+00:00"
    assert timed["created_at"] == "2026-02-01T12:00:00+00:00"


def test_all_day_event_uses_date_columns(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("google_export.ics"))
    rows, _ = _read(IcalLakeflowConnect({}), "events", _opts())
    holiday = _by_uid(rows, "g-allday-1@google.com")
    assert holiday["is_all_day"] is True
    assert holiday["start_at"] is None and holiday["end_at"] is None
    assert holiday["start_date"] == "2026-03-20"
    assert holiday["end_date"] == "2026-03-22"
    assert holiday["duration_seconds"] == 2 * 86400


def test_folded_line_is_unfolded_and_duration_is_used(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("google_export.ics"))
    rows, _ = _read(IcalLakeflowConnect({}), "events", _opts())
    wrapped = _by_uid(rows, "g-long-summary@google.com")
    assert wrapped["summary"] == (
        "This is a deliberately long summary line that wraps across two physical lines in the feed"
    )
    assert wrapped["end_at"] == "2026-03-16T09:15:00+00:00"
    assert wrapped["duration_seconds"] == 2700


def test_outlook_windows_zone_names_and_fallback(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("outlook_export.ics"))
    rows, _ = _read(IcalLakeflowConnect({}), "events", _opts())
    # Duplicate UID: the copy with SEQUENCE:0 beats the original, which has no SEQUENCE.
    assert len(rows) == 3
    assert all(r["summary"] != "Design review" for r in rows)
    # W. Europe Standard Time maps to Europe/Berlin: 09:00 CET is 08:00 UTC.
    design = _by_uid(rows, "o-1@outlook.example")
    assert design["summary"] == "Higher sequence duplicate wins"
    assert design["start_at"] == "2026-02-01T08:00:00+00:00"
    assert design["end_at"] == "2026-02-01T09:00:00+00:00"
    assert design["tzid"] == "W. Europe Standard Time"

    us = _by_uid(rows, "o-2@outlook.example")
    assert us["start_at"] == "2026-03-16T13:00:00+00:00"

    unknown = _by_uid(rows, "o-3@outlook.example")
    assert unknown["start_at"] == "2026-03-16T08:00:00+00:00"
    assert unknown["tzid"] == "Nowhere/Unknown"


def test_calendars_row_has_metadata(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("google_export.ics"))
    rows, _ = _read(IcalLakeflowConnect({}), "calendars", _opts())
    assert rows == [
        {
            "calendar_key": hashlib.sha256(CAL_URL.encode()).hexdigest()[:32],
            "name": "Family Calendar",
            "description": "Shared events",
            "timezone": "Europe/London",
            "prodid": "-//Google Inc//Google Calendar 70.9054//EN",
            "version": "2.0",
            "method": "PUBLISH",
            "refresh_interval": None,
            "event_count": 3,
            "content_sha256": hashlib.sha256(_fixture("google_export.ics")).hexdigest(),
            "charset": "utf-8",
            "charset_fallback": False,
            "rejected_events": 0,
            "damaged_components": 0,
            "skipped_lines": 0,
            "duplicate_events": 0,
            "unresolved_timezones": [],
        }
    ]


def test_vtodo_is_ignored_in_events_and_occurrences(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("recurrence.ics"))
    rows, _ = _read(IcalLakeflowConnect({}), "events", _opts())
    assert all(r["uid"] != "todo-1@t" for r in rows)
    assert len(rows) == 6


def test_malformed_lines_are_tolerated_and_counted(mock_http, caplog):
    body = (
        "BEGIN:VCALENDAR\r\nVERSION:2.0\r\n"
        "this line has no property separator\r\n"
        "BEGIN:VEVENT\r\nUID:ok@t\r\nDTSTART:20260301T100000Z\r\nSUMMARY:Fine\r\nEND:VEVENT\r\n"
        "END:VCALENDAR\r\n"
    ).encode()
    mock_http.add(responses.GET, CAL_URL, body=body)
    with caplog.at_level("WARNING"):
        rows, _ = _read(IcalLakeflowConnect({}), "events", _opts())
    assert [r["uid"] for r in rows] == ["ok@t"]
    assert "skipped 1 malformed line(s)" in caplog.text
    assert CAL_URL not in caplog.text


def test_html_error_page_with_200_is_rejected_not_an_empty_snapshot(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=b"<html><body>Please sign in</body></html>",
                  content_type="text/html")
    with pytest.raises(ValueError, match="did not return an iCalendar document"):
        _read(IcalLakeflowConnect({}), "events", _opts())


# ----------------------------------------------------------------------
# Occurrences: expansion, overrides, EXDATE, cancellations
# ----------------------------------------------------------------------

def _occurrences_at(mock_http, now, **options):
    """Read occurrences with a fixed clock by patching the connector's datetime."""

    class _Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz) if tz else now

    original = ical_module.datetime
    ical_module.datetime = _Clock
    try:
        rows, _ = _read(IcalLakeflowConnect({}), "occurrences", _opts(**options))
    finally:
        ical_module.datetime = original
    return rows


def test_occurrences_apply_exdate_overrides_and_cancellations(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("recurrence.ics"))
    now = datetime(2026, 3, 1, tzinfo=timezone.utc)
    rows = _occurrences_at(mock_http, now, expand_past_days="30", expand_future_days="60")

    weekly = sorted(
        (r for r in rows if r["uid"] == "weekly@t"), key=lambda r: r["recurrence_id"]
    )
    # COUNT=5 counts the excluded 9 March, so only four rows are left.
    assert [r["recurrence_id"] for r in weekly] == [
        "2026-03-02T14:00:00Z",
        "2026-03-16T13:00:00Z",
        "2026-03-23T13:00:00Z",
        "2026-03-30T13:00:00Z",
    ]
    moved = weekly[1]
    assert moved["is_override"] is True
    assert moved["is_cancelled"] is False
    assert moved["start_at"] == "2026-03-16T15:00:00+00:00"
    assert moved["summary"] == "Weekly sync (moved)"
    cancelled = weekly[2]
    assert cancelled["is_override"] is True
    assert cancelled["is_cancelled"] is True
    assert weekly[0]["is_override"] is False and weekly[0]["is_cancelled"] is False


def test_nth_and_last_weekday_rules_with_until(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("recurrence.ics"))
    now = datetime(2026, 3, 1, tzinfo=timezone.utc)
    rows = _occurrences_at(mock_http, now, expand_past_days="90", expand_future_days="120")

    second_monday = sorted(
        r["start_at"] for r in rows if r["uid"] == "second-monday@t"
    )
    assert second_monday == [
        "2026-01-12T15:00:00+00:00",
        "2026-02-09T15:00:00+00:00",
        "2026-03-09T15:00:00+00:00",
        "2026-04-13T15:00:00+00:00",
    ]
    last_friday = sorted(r["start_at"] for r in rows if r["uid"] == "last-friday@t")
    # UNTIL=31 May includes the 29 May instance and nothing after it.
    assert last_friday == [
        "2026-01-30T17:00:00+00:00",
        "2026-02-27T17:00:00+00:00",
        "2026-03-27T17:00:00+00:00",
        "2026-04-24T17:00:00+00:00",
        "2026-05-29T17:00:00+00:00",
    ]


def test_unsupported_rule_reports_error_on_master_only(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("recurrence.ics"))
    now = datetime(2026, 3, 1, tzinfo=timezone.utc)
    rows = _occurrences_at(mock_http, now, expand_past_days="0", expand_future_days="10")
    hourly = [r for r in rows if r["uid"] == "hourly@t"]
    assert len(hourly) == 1
    assert hourly[0]["expansion_error"] == "unsupported RRULE FREQ HOURLY"
    assert hourly[0]["recurrence_id"] == "2026-03-01T00:00:00Z"


def test_occurrence_cap_marks_every_row_of_the_series(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("recurrence.ics"))
    now = datetime(2026, 3, 1, tzinfo=timezone.utc)
    rows = _occurrences_at(mock_http, now, expand_past_days="90", expand_future_days="120",
                           max_occurrences_per_event="2")
    capped = [r for r in rows if r["uid"] == "second-monday@t"]
    assert len(capped) == 2
    assert all(
        r["expansion_error"] == "truncated at max_occurrences_per_event=2" for r in capped
    )


def test_occurrences_outside_the_window_are_not_emitted(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("recurrence.ics"))
    now = datetime(2026, 7, 1, tzinfo=timezone.utc)
    rows = _occurrences_at(mock_http, now, expand_past_days="0", expand_future_days="10")
    # Only the unsupported series' marker row remains: it reports the failure even though
    # its DTSTART is outside the window, so the series is never absent without a trace.
    assert [(r["uid"], r["expansion_error"] is not None) for r in rows] == [("hourly@t", True)]


def test_events_are_a_snapshot_of_the_feed(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("recurrence.ics"))
    first, _ = _read(IcalLakeflowConnect({}), "events", _opts())
    mock_http.replace(responses.GET, CAL_URL, body=_fixture("google_export.ics"))
    second, _ = _read(IcalLakeflowConnect({}), "events", _opts())
    assert {r["uid"] for r in first} == {"second-monday@t", "last-friday@t", "weekly@t", "hourly@t"}
    assert {r["uid"] for r in second} == {
        "g-evt-1@google.com", "g-allday-1@google.com", "g-long-summary@google.com",
    }


# ----------------------------------------------------------------------
# HTTP: retries, bounds, credentials
# ----------------------------------------------------------------------


def test_429_retries_and_honours_retry_after(mock_http, sleeps):
    mock_http.add(responses.GET, CAL_URL, status=429, headers={"Retry-After": "2"})
    mock_http.add(responses.GET, CAL_URL, body=_fixture("google_export.ics"))
    rows, _ = _read(IcalLakeflowConnect({}), "calendars", _opts())
    assert rows[0]["event_count"] == 3
    assert sleeps == [2.0]


def test_retry_after_is_capped(mock_http, sleeps):
    mock_http.add(responses.GET, CAL_URL, status=503, headers={"Retry-After": "86400"})
    mock_http.add(responses.GET, CAL_URL, body=_fixture("google_export.ics"))
    _read(IcalLakeflowConnect({}), "calendars", _opts())
    assert sleeps == [120.0]


def test_connection_error_is_retried(mock_http, sleeps):
    mock_http.add(responses.GET, CAL_URL, body=requests.ConnectionError("reset"))
    mock_http.add(responses.GET, CAL_URL, body=_fixture("google_export.ics"))
    rows, _ = _read(IcalLakeflowConnect({}), "calendars", _opts())
    assert rows[0]["event_count"] == 3
    assert sleeps == [1.0]


def test_retries_are_bounded_and_then_raise(mock_http, sleeps):
    for _ in range(4):
        mock_http.add(responses.GET, CAL_URL, status=500)
    with pytest.raises(RuntimeError, match="returned HTTP 500 after 4 attempt"):
        _read(IcalLakeflowConnect({"max_retries": "3"}), "events", _opts())
    assert sleeps == [1.0, 2.0, 4.0]


def test_client_error_raises_instead_of_returning_no_rows(mock_http, sleeps):
    mock_http.add(responses.GET, CAL_URL, status=403)
    with pytest.raises(RuntimeError, match="returned HTTP 403"):
        _read(IcalLakeflowConnect({}), "events", _opts())
    assert sleeps == []


def test_oversize_declared_length_is_rejected(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("google_export.ics"),
                  headers={"Content-Length": "5000000"})
    with pytest.raises(ValueError, match="max_calendar_bytes"):
        _read(IcalLakeflowConnect({}), "events", _opts(max_calendar_bytes="1000"))


def test_oversize_streamed_body_is_rejected(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("google_export.ics"))
    with pytest.raises(ValueError, match="exceeds max_calendar_bytes"):
        _read(IcalLakeflowConnect({}), "events", _opts(max_calendar_bytes="100"))


def test_basic_auth_is_sent_to_the_calendar_host_only(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("google_export.ics"))
    connector = IcalLakeflowConnect({
        "auth_type": "basic", "username": "u", "password": "p", "base_url": CAL_BASE,
    })
    _read(connector, "calendars", _opts())
    assert mock_http.calls[0].request.headers["Authorization"].startswith("Basic ")


def test_credentials_are_dropped_on_cross_host_redirect(mock_http):
    mock_http.add(responses.GET, CAL_URL, status=302,
                  headers={"Location": "https://cdn.other.example/feed.ics"})
    mock_http.add(responses.GET, "https://cdn.other.example/feed.ics",
                  body=_fixture("google_export.ics"))
    connector = IcalLakeflowConnect({"auth_type": "bearer", "token": "T-123",
                                     "extra_headers": '{"X-Api-Key": "K-456"}',
                                     "base_url": CAL_BASE})
    rows, _ = _read(connector, "calendars", _opts())
    assert rows[0]["event_count"] == 3
    first, second = mock_http.calls[0].request, mock_http.calls[1].request
    assert first.headers["Authorization"] == "Bearer T-123"
    assert first.headers["X-Api-Key"] == "K-456"
    assert "Authorization" not in second.headers
    assert "X-Api-Key" not in second.headers


def test_same_host_redirect_keeps_credentials(mock_http):
    mock_http.add(responses.GET, CAL_URL, status=301,
                  headers={"Location": "/ical/team-v2.ics"})
    mock_http.add(responses.GET, "https://calendar.example.com/ical/team-v2.ics",
                  body=_fixture("google_export.ics"))
    connector = IcalLakeflowConnect({"auth_type": "bearer", "token": "T-123",
                                     "base_url": CAL_BASE})
    _read(connector, "calendars", _opts())
    assert mock_http.calls[1].request.headers["Authorization"] == "Bearer T-123"


def test_redirect_loop_is_bounded(mock_http):
    mock_http.add(responses.GET, CAL_URL, status=302, headers={"Location": CAL_URL})
    with pytest.raises(RuntimeError, match="exceeded 5 redirects"):
        _read(IcalLakeflowConnect({}), "events", _opts())


def test_every_request_has_a_user_agent(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("google_export.ics"))
    _read(IcalLakeflowConnect({"user_agent": "custom/9"}), "calendars", _opts())
    assert mock_http.calls[0].request.headers["User-Agent"] == "custom/9"


# ----------------------------------------------------------------------
# Interface contract through the shared harness
# ----------------------------------------------------------------------


HARNESS_NOW = datetime(2026, 3, 10, 12, tzinfo=timezone.utc)


class _HarnessClock(datetime):
    """Fixed clock for the simulated read; the corpus series are dated around HARNESS_NOW."""

    @classmethod
    def now(cls, tz=None):
        return HARNESS_NOW.astimezone(tz) if tz else HARNESS_NOW


class TestIcalContract(LakeflowConnectTests):
    """Runs the shared interface checks against the simulated calendar, offline.

    The simulator serves ``specs/ical/corpus/team_calendar.json`` as a VCALENDAR at
    ``/ical/team.ics``. The occurrence window depends on the clock, so the clock is
    pinned for the class to keep the results deterministic.
    """

    connector_class = IcalLakeflowConnect
    simulator_source = "ical"
    # Stand-in values for every connection option __init__ reads. The simulator does not
    # check them; bearer auth with base_url makes the reads send and scope credentials.
    replay_config = {
        "auth_type": "bearer",
        "token": "replay-only-token",
        "username": "replay-only-user",
        "password": "replay-only-password",
        "base_url": CAL_BASE,
        "extra_headers": '{"X-Api-Version": "2"}',
        "user_agent": "lakeflow-ical-connector/0.1",
        "timeout_seconds": "30",
        "max_retries": "3",
    }
    table_configs = {
        "events": {"calendar_url": CAL_URL},
        "occurrences": {"calendar_url": CAL_URL, "expand_past_days": "60",
                        "expand_future_days": "120"},
        "calendars": {"calendar_url": CAL_URL},
    }
    sample_records = 50
    _clock_patch = None

    @classmethod
    def setup_class(cls):
        clock_patch = mock.patch.object(ical_module, "datetime", _HarnessClock)
        clock_patch.start()
        try:
            super().setup_class()
        except Exception:
            clock_patch.stop()
            raise
        cls._clock_patch = clock_patch

    @classmethod
    def teardown_class(cls):
        super().teardown_class()
        if cls._clock_patch is not None:
            cls._clock_patch.stop()
            cls._clock_patch = None


def test_fixture_rows_parse_against_declared_schemas(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("outlook_export.ics"))
    connector = IcalLakeflowConnect({})
    for table, schema in (("events", EVENTS_SCHEMA), ("calendars", CALENDARS_SCHEMA)):
        rows, _ = _read(connector, table, _opts())
        for row in rows:
            for field in schema.fields:
                parse_value(row.get(field.name), field.dataType)


def test_all_expected_columns_present_in_each_row(mock_http):
    mock_http.add(responses.GET, CAL_URL, body=_fixture("recurrence.ics"))
    # A fixed clock: on the real clock the fixture's window can be empty, and an empty
    # result would make the column check pass without checking anything.
    rows = _occurrences_at(
        mock_http, datetime(2026, 3, 10, 12, tzinfo=timezone.utc), expand_future_days="400"
    )
    assert rows
    expected = {f.name for f in OCCURRENCES_SCHEMA.fields}
    assert all(set(row) == expected for row in rows)


# ----------------------------------------------------------------------
# Snapshot safety and transport hardening
# ----------------------------------------------------------------------


def test_truncated_download_is_rejected_not_a_partial_snapshot(mock_http):
    body = _fixture("recurrence.ics").replace(b"END:VCALENDAR", b"")
    mock_http.add(responses.GET, CAL_URL, body=body)
    with pytest.raises(ValueError, match="truncated"):
        _read(IcalLakeflowConnect({}), "events", _opts())


def test_credentials_are_not_sent_over_plain_http(mock_http):
    url = "http://calendar.example.com/ical/team.ics"
    mock_http.add(responses.GET, url, body=_fixture("recurrence.ics"))
    connector = IcalLakeflowConnect({"auth_type": "bearer", "token": "tok-SECRET-VALUE",
                                     "base_url": CAL_BASE})
    with pytest.raises(ValueError, match="same origin as base_url"):
        _read(connector, "events", {"calendar_url": url})
    assert not mock_http.calls


def test_redirect_to_non_http_scheme_is_refused_without_echoing_the_url(mock_http):
    mock_http.add(
        responses.GET,
        SECRET_URL,
        status=302,
        headers={"Location": f"ftp://files.example.com/{SECRET_TOKEN}/x.ics"},
    )
    with pytest.raises(_http.CalendarFetchError, match="non-http") as info:
        _read(IcalLakeflowConnect({}), "events", {"calendar_url": SECRET_URL})
    assert SECRET_TOKEN not in str(info.value)


def test_window_and_retry_options_have_upper_bounds(mock_http):
    with pytest.raises(ValueError, match="expand_future_days.*at most"):
        _read(IcalLakeflowConnect({}), "occurrences", _opts(expand_future_days="36501"))
    with pytest.raises(ValueError, match="max_retries.*at most"):
        IcalLakeflowConnect({"max_retries": "11"})


def test_rule_beyond_date_max_yields_its_start_and_no_error(mock_http):
    ics = (
        b"BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:far@t\r\n"
        b"DTSTART:20260105T090000\r\nDTEND:20260105T100000\r\n"
        b"RRULE:FREQ=MONTHLY;INTERVAL=1000;BYMONTH=2;BYMONTHDAY=30\r\n"
        b"END:VEVENT\r\nEND:VCALENDAR\r\n"
    )
    mock_http.add(responses.GET, CAL_URL, body=ics)
    rows = _occurrences_at(mock_http, datetime(2026, 1, 10, tzinfo=timezone.utc))
    assert [row["recurrence_id"] for row in rows] == ["2026-01-05T09:00:00Z"]
    assert rows[0]["expansion_error"] is None


def test_rdate_adds_instances_and_a_repeated_one_appears_once(mock_http):
    ics = (
        b"BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:rd@t\r\n"
        b"DTSTART:20260302T090000Z\r\nDTEND:20260302T100000Z\r\n"
        b"RRULE:FREQ=WEEKLY;COUNT=3\r\n"
        b"RDATE:20260309T090000Z,20260320T090000Z\r\n"
        b"END:VEVENT\r\nBEGIN:VEVENT\r\nUID:rdonly@t\r\n"
        b"DTSTART:20260310T100000Z\r\nDTEND:20260310T110000Z\r\n"
        b"RDATE:20260312T100000Z,20260314T100000Z\r\n"
        b"END:VEVENT\r\nEND:VCALENDAR\r\n"
    )
    mock_http.add(responses.GET, CAL_URL, body=ics)
    rows = _occurrences_at(mock_http, datetime(2026, 3, 1, 12, tzinfo=timezone.utc))
    ids = {row["uid"]: [] for row in rows}
    for row in rows:
        ids[row["uid"]].append(row["recurrence_id"])
    assert ids["rd@t"] == [
        "2026-03-02T09:00:00Z", "2026-03-09T09:00:00Z",
        "2026-03-16T09:00:00Z", "2026-03-20T09:00:00Z",
    ]
    assert ids["rdonly@t"] == [
        "2026-03-10T10:00:00Z", "2026-03-12T10:00:00Z", "2026-03-14T10:00:00Z",
    ]


def test_open_ended_rule_yields_only_instances_inside_the_window(mock_http):
    ics = (
        b"BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:weekly@t\r\n"
        b"DTSTART:20260302T090000Z\r\nDTEND:20260302T100000Z\r\n"
        b"RRULE:FREQ=WEEKLY\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
    )
    mock_http.add(responses.GET, CAL_URL, body=ics)
    # The window is [now, now + 14 days]: 3/9 is before it and 3/30 is after it.
    rows = _occurrences_at(
        mock_http,
        datetime(2026, 3, 10, 12, tzinfo=timezone.utc),
        expand_past_days="0",
        expand_future_days="14",
    )
    assert [row["recurrence_id"] for row in rows] == [
        "2026-03-16T09:00:00Z", "2026-03-23T09:00:00Z",
    ]
    assert all(row["expansion_error"] is None for row in rows)


# ----------------------------------------------------------------------
# Credentials go only to base_url's origin
# ----------------------------------------------------------------------


@pytest.mark.parametrize(
    "options, message",
    [
        ({"auth_type": "bearer", "token": "t"}, "'base_url' is required"),
        ({"extra_headers": '{"X-Api-Key": "k"}'}, "'base_url' is required"),
        ({"auth_type": "bearer", "token": "t", "base_url": "http://calendar.example.com"},
         "must be https"),
        ({"auth_type": "bearer", "token": "t", "base_url": "calendar.example.com"},
         "absolute URL"),
    ],
)
def test_base_url_is_required_and_https_when_credentials_are_set(options, message):
    with pytest.raises(ValueError, match=message):
        IcalLakeflowConnect(options)


@pytest.mark.parametrize(
    "other_calendar",
    [
        "https://evil.example.net/" + SECRET_TOKEN + ".ics",
        "http://calendar.example.com/" + SECRET_TOKEN + ".ics",
        "https://calendar.example.com:8443/" + SECRET_TOKEN + ".ics",
    ],
)
def test_calendar_on_another_origin_is_refused_when_credentials_are_set(mock_http, other_calendar):
    connector = IcalLakeflowConnect({"auth_type": "bearer", "token": SECRET_TOKEN,
                                     "base_url": CAL_BASE})
    with pytest.raises(ValueError, match="same origin as base_url") as exc:
        _read(connector, "events", {"calendar_url": other_calendar})
    assert SECRET_TOKEN not in str(exc.value)
    with pytest.raises(ValueError, match="same origin as base_url"):
        connector.read_table_metadata("occurrences", {"calendar_url": other_calendar})
    assert not mock_http.calls


def test_calendar_on_base_origin_gets_credentials(mock_http):
    mock_http.add(responses.GET, SECRET_URL, body=_fixture("google_export.ics"))
    connector = IcalLakeflowConnect({"auth_type": "bearer", "token": "T-123",
                                     "extra_headers": '{"X-Api-Key": "K-456"}',
                                     "base_url": CAL_BASE})
    _read(connector, "calendars", {"calendar_url": SECRET_URL})
    request = mock_http.calls[0].request
    assert request.headers["Authorization"] == "Bearer T-123"
    assert request.headers["X-Api-Key"] == "K-456"


def test_public_connection_allows_any_calendar(mock_http):
    url = "https://other.example.net/cal.ics"
    mock_http.add(responses.GET, url, body=_fixture("google_export.ics"))
    rows, _ = _read(IcalLakeflowConnect({}), "calendars", {"calendar_url": url})
    assert rows[0]["event_count"] == 3


def test_redirect_to_another_origin_receives_no_extra_headers(mock_http):
    mock_http.add(responses.GET, CAL_URL, status=302,
                  headers={"Location": "https://cdn.other.example/feed.ics"})
    mock_http.add(responses.GET, "https://cdn.other.example/feed.ics",
                  body=_fixture("google_export.ics"))
    connector = IcalLakeflowConnect({"auth_type": "basic", "username": "u", "password": "p",
                                     "extra_headers": '{"X-Api-Key": "K-456"}',
                                     "base_url": CAL_BASE})
    _read(connector, "calendars", _opts())
    first, second = mock_http.calls[0].request, mock_http.calls[1].request
    assert first.headers["X-Api-Key"] == "K-456"
    assert "Authorization" not in second.headers
    assert "X-Api-Key" not in second.headers


def test_merged_single_file_source_pickles_after_a_read(mock_http):
    """Spark ships the merged single-file build by value, so everything it reaches must pickle.

    The recurrence fixture has TZIDs, so the read also fills the zone lookups.
    """
    from pyspark import cloudpickle  # pylint: disable=import-outside-toplevel

    merged = importlib.import_module(
        "databricks.labs.community_connector.sources.ical._generated_ical_python_source"
    )
    registered = []
    merged.register_lakeflow_source(
        SimpleNamespace(dataSource=SimpleNamespace(register=registered.append))
    )
    source_cls = registered[0]
    mock_http.add(responses.GET, CAL_URL, body=_fixture("recurrence.ics"))
    options = {"tableName": "events", **_opts()}
    instance = source_cls(options)
    list(instance.lakeflow_connect.read_table("events", None, options)[0])

    for obj in (source_cls, instance, instance.lakeflow_connect):
        assert pickle.loads(cloudpickle.dumps(obj)) is not None
    restored_rows, _ = pickle.loads(cloudpickle.dumps(instance)).lakeflow_connect.read_table(
        "events", None, options
    )
    assert list(restored_rows)
