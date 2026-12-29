"""Unit tests for the RFC 5545 reader and the RRULE expander, without HTTP."""

import re
from datetime import datetime, timedelta
from itertools import islice, takewhile
from zoneinfo import ZoneInfo

import pytest

from databricks.labs.community_connector.sources.ical._parser import (
    parse_content_line,
    parse_document,
    parse_duration,
    parse_temporal,
    resolve_zone,
    split_text_list,
    unescape_text,
    unfold,
)
from databricks.labs.community_connector.sources.ical._recurrence import (
    RecurrenceError,
    iter_starts,
    parse_rrule,
)


def _take(rule_text, start, count, is_date=False):
    return list(islice(iter_starts(parse_rrule(rule_text), start, is_date), count))


# ----------------------------------------------------------------------
# Lines, escaping and values
# ----------------------------------------------------------------------


def test_unfold_joins_continuation_lines_and_drops_one_whitespace():
    lines = unfold("SUMMARY:wraps across \r\n two\r\n\r\nUID:x\n\tTAB\r\n")
    assert lines == ["SUMMARY:wraps across two", "UID:xTAB"]


def test_quoted_parameter_may_contain_colon_and_comma():
    line = parse_content_line('ATTENDEE;CN="Doe, Jane: Ops";ROLE=CHAIR:mailto:jane@example.com')
    assert line.name == "ATTENDEE"
    assert line.params == {"CN": "Doe, Jane: Ops", "ROLE": "CHAIR"}
    assert line.value == "mailto:jane@example.com"


def test_line_without_separator_is_not_a_property():
    assert parse_content_line("no separator here") is None


def test_text_unescaping():
    assert unescape_text(r"a\,b\;c\nd\\e") == "a,b;c\nd\\e"
    assert unescape_text(r"trailing\\") == "trailing\\"


def test_multi_valued_text_splits_on_unescaped_commas_only():
    assert split_text_list(r"Work\, personal,Travel") == ["Work, personal", "Travel"]


def test_unbalanced_end_is_counted_and_unclosed_component_survives():
    root, skipped = parse_document("BEGIN:VCALENDAR\nEND:VTODO\nBEGIN:VEVENT\nUID:a\n")
    assert skipped == 1
    calendar = root.components("VCALENDAR")[0]
    assert calendar.components("VEVENT")[0].first("UID").value == "a"


@pytest.mark.parametrize(
    "value, params, is_date, wall",
    [
        ("20260301", {}, True, datetime(2026, 3, 1)),
        ("20260301T093000", {"TZID": "Europe/Paris"}, False, datetime(2026, 3, 1, 9, 30)),
        ("20260301T093000Z", {}, False, datetime(2026, 3, 1, 9, 30)),
        ("20260301T093000", {}, False, datetime(2026, 3, 1, 9, 30)),
    ],
)
def test_temporal_forms(value, params, is_date, wall):
    parsed = parse_temporal(value, params)
    assert parsed.is_date is is_date
    assert parsed.wall == wall


@pytest.mark.parametrize("value", ["20261340", "20260230T100000", "2026-03-01", "garbage"])
def test_invalid_temporal_values_return_none(value):
    assert parse_temporal(value, {}) is None


@pytest.mark.parametrize(
    "text, expected",
    [
        ("PT45M", timedelta(minutes=45)),
        ("-P1DT2H", -timedelta(days=1, hours=2)),
        ("P2W", timedelta(weeks=2)),
        ("P", None),
        ("PT", None),
        ("nonsense", None),
    ],
)
def test_duration_parsing(text, expected):
    assert parse_duration(text) == expected


def test_zone_names_windows_and_vendor_prefixed_ids():
    assert resolve_zone("W. Europe Standard Time") == ZoneInfo("Europe/Berlin")
    assert resolve_zone("/mozilla.org/20050126_1/Europe/Berlin") == ZoneInfo("Europe/Berlin")
    assert resolve_zone("America/New_York") == ZoneInfo("America/New_York")
    assert resolve_zone("Mars/Olympus") is None


# ----------------------------------------------------------------------
# RRULE parsing
# ----------------------------------------------------------------------


@pytest.mark.parametrize(
    "rule, message",
    [
        ("FREQ=HOURLY", "unsupported RRULE FREQ HOURLY"),
        ("INTERVAL=2", re.escape("unsupported RRULE FREQ (missing)")),
        ("FREQ=YEARLY;BYYEARDAY=1", "unsupported RRULE part BYYEARDAY"),
        ("FREQ=WEEKLY;BYWEEKNO=3", "unsupported RRULE part BYWEEKNO"),
        ("FREQ=DAILY;FREQ=DAILY", "more than once"),
        ("FREQ=DAILY;COUNT=2;UNTIL=20260101", "both COUNT and UNTIL"),
        ("FREQ=DAILY;INTERVAL=0", "INTERVAL"),
        ("FREQ=MONTHLY;BYDAY=100MO", "BYDAY"),
        ("FREQ=MONTHLY;BYSETPOS=0", "BYSETPOS must not contain 0"),
        ("FREQ=MONTHLY;BYDAY=0MO", "ordinal must not be 0"),
        ("FREQ=MONTHLY;BYMONTHDAY=0", "BYMONTHDAY"),
        ("FREQ=DAILY;WKST=XX", "WKST"),
        ("FREQ=DAILY;BOGUS", "malformed RRULE part"),
    ],
)
def test_unsupported_or_malformed_rules_raise(rule, message):
    with pytest.raises(RecurrenceError, match=message):
        parse_rrule(rule)


def test_time_parts_are_rejected_for_date_times_and_ignored_for_dates():
    rule = parse_rrule("FREQ=DAILY;BYHOUR=9;COUNT=2")
    with pytest.raises(RecurrenceError, match="BYHOUR"):
        list(iter_starts(rule, datetime(2026, 3, 1, 9), False))
    assert len(_take("FREQ=DAILY;BYHOUR=9;COUNT=2", datetime(2026, 3, 1), 5, is_date=True)) == 2


def test_ordinal_byday_is_rejected_for_weekly_rules():
    with pytest.raises(RecurrenceError, match="ordinals"):
        list(iter_starts(parse_rrule("FREQ=WEEKLY;BYDAY=2MO"), datetime(2026, 3, 2), False))


# ----------------------------------------------------------------------
# RRULE expansion
# ----------------------------------------------------------------------


def test_dtstart_counts_as_first_instance_even_when_rule_would_not_produce_it():
    # 1 Mar 2026 is a Sunday, so it is not a Monday; RFC 5545 still counts it.
    starts = _take("FREQ=WEEKLY;BYDAY=MO;COUNT=3", datetime(2026, 3, 1, 9), 10)
    assert starts == [
        datetime(2026, 3, 1, 9),
        datetime(2026, 3, 2, 9),
        datetime(2026, 3, 9, 9),
    ]


def test_daily_interval_and_count():
    starts = _take("FREQ=DAILY;INTERVAL=2;COUNT=3", datetime(2026, 1, 1, 8), 10)
    assert [s.day for s in starts] == [1, 3, 5]


def test_monthly_bymonthday_31_skips_short_months():
    starts = _take("FREQ=MONTHLY;BYMONTHDAY=31;COUNT=4", datetime(2026, 1, 31, 8), 10)
    assert [(s.month, s.day) for s in starts] == [(1, 31), (3, 31), (5, 31), (7, 31)]


def test_yearly_leap_day_only_in_leap_years():
    starts = _take("FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=29;COUNT=3", datetime(2024, 2, 29, 8), 10)
    assert [s.year for s in starts] == [2024, 2028, 2032]


def test_last_weekday_of_month_with_bysetpos():
    starts = _take(
        "FREQ=MONTHLY;BYDAY=MO,TU,WE,TH,FR;BYSETPOS=-1;COUNT=3",
        datetime(2026, 1, 30, 8),
        10,
    )
    assert [(s.month, s.day) for s in starts] == [(1, 30), (2, 27), (3, 31)]


def test_weekly_interval_with_several_weekdays_and_wkst():
    starts = _take("FREQ=WEEKLY;INTERVAL=2;BYDAY=TU,TH;COUNT=4", datetime(2026, 3, 3, 8), 10)
    assert [(s.month, s.day) for s in starts] == [(3, 3), (3, 5), (3, 17), (3, 19)]


def test_yearly_nth_weekday_of_month_scope():
    # The 2nd Tuesday of November, each year (US Election Day style rule).
    starts = _take(
        "FREQ=YEARLY;BYMONTH=11;BYDAY=TU;BYSETPOS=1;COUNT=3", datetime(2026, 11, 3, 8), 10
    )
    assert [(s.year, s.day) for s in starts] == [(2026, 3), (2027, 2), (2028, 7)]


def test_negative_monthday_counts_from_month_end():
    starts = _take("FREQ=MONTHLY;BYMONTHDAY=-1;COUNT=3", datetime(2026, 1, 31, 8), 10)
    assert [(s.month, s.day) for s in starts] == [(1, 31), (2, 28), (3, 31)]


def test_rule_that_never_matches_hits_the_evaluation_limit():
    rule = parse_rrule("FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=30")
    with pytest.raises(RecurrenceError, match="expansion limit"):
        list(iter_starts(rule, datetime(2026, 1, 1, 8), False))


# RFC 5545 section 3.8.5.3 examples, plus the plain YEARLY and MONTHLY-interval
# forms the fixture does not cover. A missing BYMONTH default would make the plain
# YEARLY rule monthly, so the expected dates are literal.
@pytest.mark.parametrize(
    "rule, start, expected",
    [
        ("FREQ=YEARLY;COUNT=3", "1997-05-04T09:00:00",
         ["1997-05-04T09:00:00", "1998-05-04T09:00:00", "1999-05-04T09:00:00"]),
        ("FREQ=YEARLY;INTERVAL=2;COUNT=3", "1997-05-04T09:00:00",
         ["1997-05-04T09:00:00", "1999-05-04T09:00:00", "2001-05-04T09:00:00"]),
        ("FREQ=MONTHLY;INTERVAL=2;COUNT=3", "1997-01-10T09:00:00",
         ["1997-01-10T09:00:00", "1997-03-10T09:00:00", "1997-05-10T09:00:00"]),
        ("FREQ=YEARLY;BYMONTH=11;BYDAY=4TH;COUNT=3", "1997-11-27T09:00:00",
         ["1997-11-27T09:00:00", "1998-11-26T09:00:00", "1999-11-25T09:00:00"]),
        # WKST decides which days share a week, so the same rule gives different dates.
        ("FREQ=WEEKLY;INTERVAL=2;COUNT=4;WKST=MO;BYDAY=TU,SU", "1997-08-05T09:00:00",
         ["1997-08-05T09:00:00", "1997-08-10T09:00:00", "1997-08-19T09:00:00",
          "1997-08-24T09:00:00"]),
        ("FREQ=WEEKLY;INTERVAL=2;COUNT=4;WKST=SU;BYDAY=TU,SU", "1997-08-05T09:00:00",
         ["1997-08-05T09:00:00", "1997-08-17T09:00:00", "1997-08-19T09:00:00",
          "1997-08-31T09:00:00"]),
    ],
)
def test_rfc_examples_for_interval_month_year_and_wkst(rule, start, expected):
    starts = _take(rule, datetime.fromisoformat(start), len(expected))
    assert [d.isoformat() for d in starts] == expected


def test_rule_beyond_date_max_ends_the_series_instead_of_raising():
    # Each period is 1000 months, so the year passes 9999 after a few periods. The rule
    # never matches, so only DTSTART (which RFC 5545 always counts) is produced.
    start = datetime(2026, 1, 5, 9)
    rule = "FREQ=MONTHLY;INTERVAL=1000;BYMONTH=2;BYMONTHDAY=30"
    assert _take(rule, start, 5) == [start]


@pytest.mark.parametrize(
    "rule, start",
    [
        ("FREQ=DAILY;INTERVAL=3", "1990-02-01T09:00:00"),
        ("FREQ=WEEKLY;INTERVAL=2;WKST=SU;BYDAY=TU,SU", "1990-08-05T09:00:00"),
        ("FREQ=WEEKLY;INTERVAL=3;BYDAY=MO,FR", "1990-08-06T09:00:00"),
        ("FREQ=MONTHLY;BYDAY=1FR", "1990-09-05T09:00:00"),
        ("FREQ=MONTHLY;INTERVAL=2;BYMONTHDAY=-3", "1990-01-28T09:00:00"),
        ("FREQ=YEARLY;INTERVAL=2;BYMONTH=6,7", "1990-06-10T09:00:00"),
        ("FREQ=YEARLY;BYDAY=20MO", "1990-05-14T09:00:00"),
    ],
)
def test_fast_forward_matches_full_expansion_inside_the_window(rule, start):
    # The fast path skips periods that end before the bound. Inside the window, its
    # output must equal the full expansion from DTSTART.
    dtstart = datetime.fromisoformat(start)
    not_before = datetime(2026, 3, 1)
    stop = datetime(2026, 9, 1)
    parsed = parse_rrule(rule)

    def window_starts(bound):
        gen = iter_starts(parsed, dtstart, False, not_before=bound)
        return [d for d in takewhile(lambda d: d <= stop, gen) if d >= not_before]

    assert window_starts(not_before) == window_starts(None)


def test_long_ago_series_without_count_is_expanded_quickly_into_the_window():
    # Without the fast path this walks about 400k days from year 1100, far past the
    # evaluation limit, before the first in-window instance.
    dtstart = datetime(1100, 1, 1, 9)
    not_before = datetime(2026, 3, 1)
    gen = iter_starts(parse_rrule("FREQ=DAILY"), dtstart, False, not_before=not_before)
    first_in_window = next(d for d in gen if d >= not_before)
    assert first_in_window.date() == not_before.date()


def test_unfold_drops_one_leading_space_and_keeps_trailing_spaces():
    from databricks.labs.community_connector.sources.ical._parser import unfold

    assert unfold("A:x\r\n  y \r\n") == ["A:x y "]
