"""Tests for ``timeseries`` windows with an aggregated ``frequency``.

With ``frequency`` coarser than a day (``P1W``, ``P1M``, ``P3M``,
``P1Y``) the API returns one row per bucket, keyed by the bucket start.
A request that starts or ends inside a bucket returns a partial
aggregate under the same key as the full one, so every window and the
lookback start are snapped to bucket starts.  Also covers a fixed
``end_date`` in the past, whose finished entry stays the same from run
to run.  Reuses the fakes from ``test_energy_quantified_paging``.
"""

from datetime import date

import pytest

from databricks.labs.community_connector.sources.energy_quantified.energy_quantified import (
    EnergyQuantifiedLakeflowConnect,
)
from tests.unit.sources.energy_quantified.test_energy_quantified_paging import (
    CURVE,
    INIT_DATE,
    _daily_rows,
    _drain,
    _entry,
    _make_connector,
    _next_run_connector,
    _wrap,
)


def _patch_timeseries(monkeypatch, calls: list) -> None:
    def fake_fetch(_self, _options, begin, end):
        calls.append((begin, end))
        return [{**row, "datetime": row["datetime"]} for row in _daily_rows(begin, end)]

    monkeypatch.setattr(EnergyQuantifiedLakeflowConnect, "_fetch_timeseries", fake_fetch)


def _windows(options: dict) -> list[tuple[str, str]]:
    partitions = _make_connector().get_partitions("timeseries", options)
    return [(p["begin"], p["end"]) for p in partitions]


def test_monthly_lookback_starting_mid_month_is_snapped_to_the_month_start(monkeypatch):
    # Arrange: 3 lookback days before 2026-05-10 would start at 2026-05-07.
    calls: list[tuple[str, str]] = []
    _patch_timeseries(monkeypatch, calls)
    options = {"curve_name": CURVE, "frequency": "P1M", "lookback_days": "3"}

    # Act
    _make_connector().read_table("timeseries", _wrap({"cursor": "2026-05-10"}), options)

    # Assert: the May bucket is requested whole, from its first day.
    assert calls[0][0] == "2026-05-01"


def test_monthly_windows_never_split_a_month():
    # Arrange: 30-day windows from mid-March would cut March, April and May.
    options = {
        "curve_name": CURVE,
        "frequency": "P1M",
        "start_date": "2026-03-15",
        "partition_days": "30",
    }

    # Act
    windows = _windows(options)

    # Assert: every window starts on the first of a month, and no month
    # is requested by two windows.
    assert windows == [
        ("2026-03-01", "2026-04-01"),
        ("2026-04-01", "2026-05-01"),
        ("2026-05-01", INIT_DATE),
    ]


def test_monthly_forward_windows_do_not_split_the_current_month():
    # Arrange: forward_days continues past today (2026-05-20), inside May.
    options = {
        "curve_name": CURVE,
        "frequency": "P1M",
        "start_date": "2026-04-10",
        "forward_days": "30",
    }

    # Act
    windows = _windows(options)

    # Assert: no window starts at today, inside the May bucket.
    begins = [begin for begin, _ in windows]
    assert "2026-05-20" not in begins
    assert all(begin.endswith("-01") for begin in begins)
    assert windows[-1][1] == "2026-06-19"


@pytest.mark.parametrize(
    ("frequency", "expected_start"),
    [("P1W", "2026-05-04"), ("P3M", "2026-04-01"), ("P1Y", "2026-01-01")],
)
def test_other_coarse_frequencies_snap_to_their_bucket_start(frequency, expected_start):
    # Arrange: 2026-05-07 is a Thursday in the second quarter.
    options = {"curve_name": CURVE, "frequency": frequency, "start_date": "2026-05-07"}

    # Act
    windows = _windows(options)

    # Assert
    assert windows[0][0] == expected_start
    if frequency == "P1W":
        assert date.fromisoformat(windows[0][0]).weekday() == 0


@pytest.mark.parametrize("frequency", [None, "P1D", "PT1H", "PT15M"])
def test_daily_and_finer_frequencies_keep_the_plain_windows(frequency):
    # Arrange
    base = {"curve_name": CURVE, "start_date": "2026-03-15", "partition_days": "30"}
    options = {**base, "frequency": frequency} if frequency else base

    # Act / Assert: the same windows as with no frequency at all.
    assert (
        _windows(options)
        == _windows(base)
        == [
            ("2026-03-15", "2026-04-14"),
            ("2026-04-14", "2026-05-14"),
            ("2026-05-14", INIT_DATE),
        ]
    )


@pytest.mark.parametrize("frequency", ["P2W", "P2M", "P6M", "P2Y", "P7D"])
def test_a_coarse_frequency_without_known_buckets_raises(frequency):
    # Arrange
    options = {"curve_name": CURVE, "frequency": frequency, "start_date": "2026-05-01"}

    # Act / Assert
    with pytest.raises(ValueError, match="frequency"):
        _windows(options)


def test_a_finished_timeseries_with_a_past_end_date_is_not_read_again(monkeypatch):
    # Arrange: drain a fixed range that ended before today.
    calls: list[tuple[str, str]] = []
    _patch_timeseries(monkeypatch, calls)
    options = {"curve_name": CURVE, "start_date": "2026-03-01", "end_date": "2026-04-01"}
    _, offset = _drain(_make_connector(), "timeseries", options)
    calls.clear()

    # Act: the next run, with a later init time.
    records, next_offset = _next_run_connector().read_table("timeseries", offset, options)

    # Assert: the range cannot change, so nothing is requested again.
    assert _entry(offset) == {"cursor": "2026-04-01"}
    assert not list(records) and next_offset == offset and not calls


def test_a_finished_timeseries_with_a_past_end_date_plans_no_stream_batch():
    # Arrange
    options = {"curve_name": CURVE, "start_date": "2026-03-01", "end_date": "2026-04-01"}
    first = _make_connector().latest_offset("timeseries", options, {})

    # Act
    later = _next_run_connector().latest_offset("timeseries", options, first)

    # Assert: the end offset is the same, so Spark plans no batch.
    assert later == first


def test_a_timeseries_that_reaches_today_still_rereads_on_the_next_run():
    # Arrange
    options = {"curve_name": CURVE, "start_date": "2026-05-01"}
    first = _make_connector().latest_offset("timeseries", options, {})

    # Act
    later = _next_run_connector().latest_offset("timeseries", options, first)

    # Assert: a new run stamps its own run time, so the lookback is re-read.
    assert later != first and _entry(later)["cursor"] == INIT_DATE


def test_a_monthly_read_cut_by_the_batch_limit_resumes_on_a_month_start(monkeypatch):
    # Arrange: 30-day windows from mid-March snap to month starts; a batch
    # limit of 1 cuts after the first whole window.
    calls: list[tuple[str, str]] = []
    _patch_timeseries(monkeypatch, calls)
    options = {
        "curve_name": CURVE,
        "frequency": "P1M",
        "start_date": "2026-03-15",
        "partition_days": "30",
        "max_records_per_batch": "1",
    }
    connector = _make_connector()

    # Act
    _, first = connector.read_table("timeseries", {}, options)
    calls.clear()
    connector.read_table("timeseries", first, options)

    # Assert: the cut is on 2026-04-01 and the next read starts there.
    assert _entry(first)["cursor"] == "2026-04-01"
    assert calls[0][0] == "2026-04-01"
