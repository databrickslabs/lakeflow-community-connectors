"""Tests for Energy Quantified option parsing, date handling and cursors.

Covers the strict option parsers, ``start_date`` / ``end_date``
handling, the ``instances`` default cap and high-water mark, range
tables resumed from a middle cursor, and the ``periods`` read-time
column.  Reuses the fakes from ``test_energy_quantified_paging``.
"""

import pytest

from databricks.labs.community_connector.sources.energy_quantified import (
    energy_quantified as eq_module,
)
from databricks.labs.community_connector.sources.energy_quantified import (
    energy_quantified_utils as eq_utils,
)
from databricks.labs.community_connector.sources.energy_quantified.energy_quantified import (
    EnergyQuantifiedLakeflowConnect,
)

# pylint: disable-next=line-too-long
from databricks.labs.community_connector.sources.energy_quantified.energy_quantified_schemas import (
    DEFAULT_INSTANCES_MAX_RECORDS,
    RANGE_TABLE_TIME_FIELDS,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)
from tests.unit.sources.energy_quantified.test_energy_quantified_paging import (
    CURVE,
    INIT_DATE,
    FakeInstancesApi,
    _daily_rows,
    _drain,
    _entry,
    _instance,
    _make_connector,
    _next_run_connector,
    _wrap,
)

RANGE_OPTIONS = {"curve_name": CURVE, "period": "month", "front": "1"}


# --------------------------------------------------------------------------- #
# Option parsing
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    ("options", "expected"),
    [({}, 7), ({"max_records_per_batch": "10"}, 10), ({"max_records_per_batch": "0"}, None)],
)
def test_parse_max_records_default_value_and_zero(options, expected):
    # Act / Assert
    assert eq_utils.parse_max_records(options, default=7) == expected


@pytest.mark.parametrize("raw", ["50k", "-1", "1.5"])
def test_parse_max_records_rejects_invalid_value(raw):
    # Act / Assert
    with pytest.raises(ValueError, match="max_records_per_batch"):
        eq_utils.parse_max_records({"max_records_per_batch": raw})


def test_invalid_partition_days_raises_instead_of_using_default():
    # Arrange
    options = {**RANGE_OPTIONS, "start_date": "2026-05-01", "partition_days": "7d"}

    # Act / Assert
    with pytest.raises(ValueError, match="partition_days"):
        _make_connector().get_partitions("timeseries", options)


# --------------------------------------------------------------------------- #
# start_date / end_date
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("start_date", ["2026-05-01T00:00:00", "2024-01-01T00:00:00+01:00"])
def test_range_tables_reject_a_start_date_with_a_time(start_date):
    # Arrange: range windows are whole days, so a time would be dropped
    # (``+01:00`` midnight would be read from the day before).
    options = {**RANGE_OPTIONS, "start_date": start_date}

    # Act / Assert: on both paths.
    with pytest.raises(ValueError, match="start_date"):
        _make_connector().get_partitions("timeseries", options)
    with pytest.raises(ValueError, match="start_date"):
        _make_connector().read_table("ohlc", {}, options)


def test_instances_accepts_a_naive_datetime_start_date_as_utc(monkeypatch):
    # Arrange: a datetime with no offset used to raise TypeError.
    fake = FakeInstancesApi([])
    monkeypatch.setattr(eq_module, "api_get", fake)

    # Act
    _make_connector().read_table(
        "instances", {}, {"curve_name": CURVE, "start_date": "2026-05-01T06:00:00"}
    )

    # Assert
    assert fake.calls[0]["issued-at-earliest"] == "2026-05-01 06:00:00+00:00"


@pytest.mark.parametrize("end_date", ["2026-05-10T12:00:00Z", "2026-05-10 12:00"])
def test_end_date_with_time_of_day_is_rejected(end_date):
    # Arrange
    options = {**RANGE_OPTIONS, "start_date": "2026-05-01", "end_date": end_date}
    connector = _make_connector()

    # Act / Assert: every path that reads end_date rejects it.
    with pytest.raises(ValueError, match="end_date"):
        connector.read_table("timeseries", {}, options)
    with pytest.raises(ValueError, match="end_date"):
        connector.get_partitions("timeseries", options)
    with pytest.raises(ValueError, match="end_date"):
        connector.latest_offset("timeseries", options)


def test_date_only_end_date_is_accepted():
    # Arrange
    options = {**RANGE_OPTIONS, "start_date": "2026-05-01", "end_date": "2026-05-10"}

    # Act
    partitions = _make_connector().get_partitions("timeseries", options)

    # Assert
    assert partitions[-1]["end"] == "2026-05-10"


# --------------------------------------------------------------------------- #
# Range tables: middle cursor and init-time cap
# --------------------------------------------------------------------------- #


def _patch_range_fetch(monkeypatch, table_name: str, calls: list) -> None:
    time_field = RANGE_TABLE_TIME_FIELDS[table_name]

    def fake_fetch(_self, _options, begin, end):
        calls.append((begin, end))
        return [{**row, time_field: row["datetime"]} for row in _daily_rows(begin, end)]

    monkeypatch.setattr(EnergyQuantifiedLakeflowConnect, f"_fetch_{table_name}", fake_fetch)


@pytest.mark.parametrize("table_name", ["ohlc", "srmc"])
def test_range_table_resumed_from_middle_cursor_reads_only_newer_days(monkeypatch, table_name):
    # Arrange
    calls: list[tuple[str, str]] = []
    _patch_range_fetch(monkeypatch, table_name, calls)
    options = {**RANGE_OPTIONS, "start_date": "2026-04-01", "partition_days": "4"}

    # Act
    rows, offset = _drain(_make_connector(), table_name, options, _wrap({"cursor": "2026-05-10"}))

    # Assert
    days = sorted(r[RANGE_TABLE_TIME_FIELDS[table_name]] for r in rows)
    assert calls[0][0] == "2026-05-10"
    assert days[0] == "2026-05-10" and days[-1] == "2026-05-19"
    assert len(days) == len(set(days)) == 10
    assert _entry(offset) == {"cursor": INIT_DATE}


def test_capped_range_table_resumed_from_middle_cursor_reads_every_day_once(monkeypatch):
    # Arrange
    _patch_range_fetch(monkeypatch, "srmc", [])
    options = {**RANGE_OPTIONS, "partition_days": "3", "max_records_per_batch": "2"}

    # Act
    rows, offset = _drain(_make_connector(), "srmc", options, _wrap({"cursor": "2026-05-08"}))

    # Assert
    days = [r["date"] for r in rows]
    assert len(days) == len(set(days)) == 12
    assert _entry(offset) == {"cursor": INIT_DATE}


def test_capped_timeseries_with_a_lookback_never_returns_a_cursor_behind_the_saved_one(
    monkeypatch,
):
    # Arrange: the lookback starts the walk three days behind the saved
    # cursor, and every one-day window already fills the batch limit.
    _patch_range_fetch(monkeypatch, "timeseries", [])
    options = {
        **RANGE_OPTIONS,
        "partition_days": "1",
        "lookback_days": "3",
        "max_records_per_batch": "1",
    }
    saved = _wrap({"cursor": "2026-05-10"})

    # Act
    _, offset = _make_connector().read_table("timeseries", saved, options)

    # Assert: the cut is at the first window ending after the saved
    # cursor, so the cursor moves forward, not back into the lookback.
    assert _entry(offset) == {"cursor": "2026-05-11", "resume": True}


def test_timeseries_value_with_local_offset_before_cap_is_kept(monkeypatch):
    # Arrange: 00:30+01:00 on the cap date is 23:30Z the day before.
    def fake_fetch(_self, _options, _begin, _end):
        return [
            {"curve_name": CURVE, "datetime": f"{INIT_DATE}T00:30:00+01:00"},
            {"curve_name": CURVE, "datetime": f"{INIT_DATE} 00:30Z"},
        ]

    monkeypatch.setattr(EnergyQuantifiedLakeflowConnect, "_fetch_timeseries", fake_fetch)
    options = {**RANGE_OPTIONS, "start_date": "2026-05-19"}

    # Act
    rows, _ = _make_connector().read_table("timeseries", {}, options)

    # Assert: only the value that is really before the cap survives.
    assert [r["datetime"] for r in rows] == [f"{INIT_DATE}T00:30:00+01:00"]


# --------------------------------------------------------------------------- #
# periods: rows carry no read time
# --------------------------------------------------------------------------- #


def test_periods_rows_carry_no_fetched_at(monkeypatch):
    # Arrange: ``periods`` is a snapshot; a read time on every row would
    # make every stored period look changed on every run.
    body = {"curve": {"name": CURVE}, "data": [{"begin": "2026-05-01", "end": None, "v": 1.0}]}
    monkeypatch.setattr(eq_module, "api_get", lambda *a, **k: body)

    # Act
    rows = _make_connector()._fetch_periods(  # pylint: disable=protected-access
        {"curve_name": CURVE}, "2026-05-01", "2026-05-02"
    )

    # Assert
    assert TABLE_METADATA["periods"]["ingestion_type"] == "snapshot"
    assert "fetched_at" not in TABLE_SCHEMAS["periods"].fieldNames()
    assert "fetched_at" not in rows[0]


# --------------------------------------------------------------------------- #
# instances: default cap and high-water mark
# --------------------------------------------------------------------------- #


def _big_instances(count: int, rows: int) -> list[dict]:
    return [_instance(f"2026-05-1{day} 06:00:00+00:00", rows=rows) for day in range(1, count + 1)]


def test_instances_default_cap_applies_when_option_absent(monkeypatch):
    # Arrange: three instances, each half the default cap.
    rows_each = DEFAULT_INSTANCES_MAX_RECORDS // 2
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(_big_instances(3, rows_each)))
    options = {"curve_name": CURVE, "start_date": "2026-05-01"}

    # Act
    rows, offset = _make_connector().read_table("instances", {}, options)

    # Assert: cut after two whole instances, resume point recorded.
    assert len(list(rows)) == 2 * rows_each
    assert "next_upper" in _entry(offset)


def test_instances_zero_cap_reads_the_whole_window(monkeypatch):
    # Arrange
    rows_each = DEFAULT_INSTANCES_MAX_RECORDS // 2
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(_big_instances(3, rows_each)))
    options = {"curve_name": CURVE, "start_date": "2026-05-01", "max_records_per_batch": "0"}

    # Act
    rows, offset = _make_connector().read_table("instances", {}, options)

    # Assert
    assert len(list(rows)) == 3 * rows_each
    assert "next_upper" not in _entry(offset)


def test_instances_published_after_a_sync_is_read_by_the_next_sync(monkeypatch):
    # Arrange: at the first sync the 18th's instance (issued 06:00) is
    # not published yet; only the 17th's is.
    published = [_instance("2026-05-17 06:00:00+00:00")]
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(published))
    options = {"curve_name": CURVE, "start_date": "2026-05-01"}
    first_rows, offset = _drain(_make_connector(), "instances", options)

    # Act: by the next sync the 18th's instance has been published.
    published.append(_instance("2026-05-18 06:00:00+00:00"))
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(published))
    later_rows, _ = _drain(_next_run_connector(), "instances", options, start_offset=offset)

    # Assert: the mark stayed at the newest issue read (the floor one
    # publish margin below it), so the late instance is not skipped.
    assert _entry(offset) == {
        "issued": "2026-05-16 06:00:00+00:00",
        "tags": {"": "2026-05-17 06:00:00+00:00"},
        "window_top": "2026-05-20 00:00:00+00:00",
    }
    assert {r["issued"] for r in first_rows} == {"2026-05-17 06:00:00+00:00"}
    assert {r["issued"] for r in later_rows} == {"2026-05-18 06:00:00+00:00"}


def test_instances_empty_window_keeps_the_floor_as_cursor(monkeypatch):
    # Arrange
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi([]))
    options = {"curve_name": CURVE, "start_date": "2026-05-01"}

    # Act
    rows, offset = _drain(_make_connector(), "instances", options)

    # Assert
    assert not rows
    assert _entry(offset) == {
        "issued": "2026-04-30 23:59:59+00:00",
        "tags": {},
        "window_top": "2026-05-20 00:00:00+00:00",
    }


# --------------------------------------------------------------------------- #
# curves: response shape
# --------------------------------------------------------------------------- #


def test_curves_non_list_response_raises(monkeypatch):
    # Arrange
    monkeypatch.setattr(eq_module, "api_get", lambda *a, **k: ({"data": []}, {}))

    # Act / Assert
    with pytest.raises(RuntimeError, match="JSON array"):
        list(_make_connector().read_table("curves", {}, {})[0])
