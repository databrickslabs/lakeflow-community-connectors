"""Focused tests for Energy Quantified paging, capping, and key handling.

The simulator-backed suite in ``test_energy_quantified_lakeflow_connect.py``
uses a tiny corpus (two instances, one window per range table), so the
``max_records_per_batch`` cap, the ``instances`` page walk, and the
curves header pagination are never exercised there.  These tests swap
``api_get`` for a deterministic fake so each path runs end to end.
"""

from datetime import datetime, timedelta, timezone

import pytest
import requests
from requests.structures import CaseInsensitiveDict

from databricks.labs.community_connector.sources.energy_quantified import (
    energy_quantified as eq_module,
)
from databricks.labs.community_connector.sources.energy_quantified import (
    energy_quantified_utils as eq_utils,
)
from databricks.labs.community_connector.sources.energy_quantified import (
    energy_quantified_responses as eq_responses,
)
from databricks.labs.community_connector.sources.energy_quantified.energy_quantified import (
    EnergyQuantifiedLakeflowConnect,
)

# pylint: disable-next=line-too-long
from databricks.labs.community_connector.sources.energy_quantified.energy_quantified_schemas import (
    TABLE_METADATA,
)

INIT_TS = "2026-05-20 00:00:00+00:00"
INIT_DATE = "2026-05-20"
NEXT_RUN_TS = "2026-05-20 01:00:00+00:00"
CURVE = "Test Curve MWh/h H Forecast"
MAX_BATCHES = 100
# Guards against a non-terminating page walk hanging the suite.
MAX_API_CALLS = 500


def _parse_eq(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _make_connector() -> EnergyQuantifiedLakeflowConnect:
    connector = EnergyQuantifiedLakeflowConnect({"api_key": "test-key"})
    # Pin the init-time cap so tests don't depend on the wall clock.
    connector._init_ts = INIT_TS  # pylint: disable=protected-access
    connector._init_date = INIT_DATE  # pylint: disable=protected-access
    return connector


def _next_run_connector() -> EnergyQuantifiedLakeflowConnect:
    """A connector for the next run: a fresh connector with a later init time.

    A finished ``instances`` window keeps its top, and the same run does
    not walk it again, so a later sync needs a later init time.
    """
    connector = _make_connector()
    connector._init_ts = NEXT_RUN_TS  # pylint: disable=protected-access
    return connector


def _instance(issued: str, tag: str = "", rows: int = 2) -> dict:
    return {
        "curve": {"name": CURVE},
        "instance": {"issued": issued, "tag": tag},
        "resolution": {"frequency": "PT1H", "timezone": "UTC"},
        "data": [
            {"d": f"2026-06-01 {hour:02d}:00:00+00:00", "v": float(hour)} for hour in range(rows)
        ],
    }


class FakeInstancesApi:
    """Mimics ``/instances/{curve}/``: newest first, inclusive bounds, ``limit``."""

    def __init__(self, instances: list[dict]) -> None:
        self._instances = sorted(
            instances, key=lambda obj: _parse_eq(obj["instance"]["issued"]), reverse=True
        )
        self.calls: list[dict] = []

    def __call__(self, _session, _url, _label, *, rate_limiter, params=None, return_headers=False):
        del rate_limiter, return_headers
        params = dict(params or {})
        self.calls.append(params)
        if len(self.calls) > MAX_API_CALLS:
            raise AssertionError("instances page walk is not making progress")
        latest = params.get("issued-at-latest")
        earliest = params.get("issued-at-earliest")
        selected = []
        for obj in self._instances:
            issued = _parse_eq(obj["instance"]["issued"])
            if latest and issued > _parse_eq(latest):
                continue
            if earliest and issued < _parse_eq(earliest):
                continue
            selected.append(obj)
        return selected[: int(params.get("limit", 5))]


def _wrap(entry: dict, curve: str = CURVE) -> dict:
    """An offset holding ``entry`` for ``curve`` (``{"curves": {curve: entry}}``)."""
    return {"curves": {curve: entry}}


def _entry(offset: dict, curve: str = CURVE) -> dict:
    """The entry ``offset`` holds for ``curve``."""
    return offset["curves"][curve]


def _drain(connector, table_name: str, table_options: dict, start_offset: dict | None = None):
    """Call ``read_table`` until the offset stops moving; return rows + final offset."""
    rows: list[dict] = []
    offset = start_offset or {}
    for _ in range(MAX_BATCHES):
        records, next_offset = connector.read_table(table_name, offset, table_options)
        rows.extend(records)
        if next_offset == offset:
            return rows, offset
        offset = next_offset
    pytest.fail(f"read_table({table_name!r}) did not converge in {MAX_BATCHES} batches")
    return rows, offset


def _instance_keys(rows: list[dict]) -> list[tuple]:
    return [(_parse_eq(r["issued"]), r["tag"], r["datetime"]) for r in rows]


# --------------------------------------------------------------------------- #
# instances
# --------------------------------------------------------------------------- #


def _seven_hourly_instances() -> list[dict]:
    return [_instance(f"2026-05-1{day} 06:00:00+00:00") for day in range(1, 8)]


def test_instances_capped_batches_read_every_instance_exactly_once(monkeypatch):
    # Arrange
    fake = FakeInstancesApi(_seven_hourly_instances())
    monkeypatch.setattr(eq_module, "api_get", fake)
    connector = _make_connector()
    options = {
        "curve_name": CURVE,
        "start_date": "2026-05-01",
        "limit": "2",
        "max_records_per_batch": "3",
    }

    # Act
    rows, _ = _drain(connector, "instances", options)

    # Assert
    keys = _instance_keys(rows)
    assert len(keys) == len(set(keys)), "an instance was emitted more than once"
    assert len(keys) == 7 * 2, "an instance was skipped"


def test_instances_capped_batch_cuts_only_between_instances(monkeypatch):
    # Arrange
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(_seven_hourly_instances()))
    connector = _make_connector()
    options = {"curve_name": CURVE, "start_date": "2026-05-01", "max_records_per_batch": "3"}

    # Act
    records, offset = connector.read_table("instances", {}, options)
    rows = list(records)

    # Assert: 3 rows requested, instances have 2 rows each -> 2 whole instances.
    assert len(rows) == 4
    assert offset != {}


def test_instances_capped_offset_keeps_window_and_resume_point(monkeypatch):
    # Arrange
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(_seven_hourly_instances()))
    options = {"curve_name": CURVE, "start_date": "2026-05-01", "max_records_per_batch": "3"}

    # Act
    _, offset = _make_connector().read_table("instances", {}, options)

    # Assert: kept the 17th and 16th; resume strictly below the 16th,
    # keep the (empty) marks, and remember the newest read per tag.
    assert _entry(offset) == {
        "issued": "2026-04-30 23:59:59+00:00",
        "window_top": INIT_TS,
        "next_upper": "2026-05-16 05:59:59+00:00",
        "tags": {},
        "highs": {"": "2026-05-17 06:00:00+00:00"},
    }


def test_instances_capped_walk_resumed_by_new_trigger_keeps_its_window(monkeypatch):
    # Arrange: first trigger caps; a later trigger has a newer init cap
    # and a new instance appears in between.
    instances = _seven_hourly_instances()
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(instances))
    options = {"curve_name": CURVE, "start_date": "2026-05-01", "max_records_per_batch": "3"}
    first_rows, offset = _make_connector().read_table("instances", {}, options)
    instances.append(_instance("2026-05-25 06:00:00+00:00"))
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(instances))
    later = _make_connector()
    later._init_ts = "2026-05-30 00:00:00+00:00"  # pylint: disable=protected-access

    # Act
    rest, _ = _drain(later, "instances", options, start_offset=offset)

    # Assert: every instance exactly once, including the new one.
    keys = _instance_keys(list(first_rows) + rest)
    assert len(keys) == len(set(keys)) == 8 * 2


def test_instances_issued_exactly_at_floor_and_cap_are_included_once(monkeypatch):
    # Arrange
    instances = [_instance("2026-05-01 00:00:00+00:00"), _instance(INIT_TS)]
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(instances))
    connector = _make_connector()
    options = {"curve_name": CURVE, "start_date": "2026-05-01"}

    # Act
    rows, final_offset = _drain(connector, "instances", options)
    again, _ = connector.read_table("instances", final_offset, options)

    # Assert
    assert {r["issued"] for r in rows} == {"2026-05-01 00:00:00+00:00", INIT_TS}
    assert len(rows) == 2 * 2
    assert not list(again)


def test_instances_limit_one_terminates_without_duplicates(monkeypatch):
    # Arrange
    fake = FakeInstancesApi(_seven_hourly_instances())
    monkeypatch.setattr(eq_module, "api_get", fake)
    connector = _make_connector()
    options = {"curve_name": CURVE, "start_date": "2026-05-01", "limit": "1"}

    # Act
    rows, _ = _drain(connector, "instances", options)

    # Assert
    keys = _instance_keys(rows)
    assert len(keys) == len(set(keys)) == 7 * 2
    # Each issue time costs a page, a re-request and one probe at the API
    # maximum (with limit=1 every issue time fills a page); still bounded.
    assert len(fake.calls) < 30, "page walk did not make progress"


def test_instances_same_issued_different_tags_across_pages_are_all_read(monkeypatch):
    # Arrange: two tags share one issue time and the page edge (limit=2)
    # falls between them.  Stepping the bound back past that time would
    # lose tag "b"; re-requesting it without dedup would repeat tag "a".
    issued = "2026-05-15 06:00:00+00:00"
    instances = [
        _instance("2026-05-16 06:00:00+00:00"),
        _instance(issued, tag="a"),
        _instance(issued, tag="b"),
        _instance("2026-05-14 06:00:00+00:00"),
    ]
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(instances))
    connector = _make_connector()
    options = {"curve_name": CURVE, "start_date": "2026-05-01", "limit": "2"}

    # Act
    rows, _ = _drain(connector, "instances", options)

    # Assert
    keys = _instance_keys(rows)
    assert len(keys) == len(set(keys)) == 4 * 2


def test_instances_walk_stops_when_server_ignores_upper_bound(monkeypatch):
    # Arrange: a full page that ignores issued-at-latest on every call.
    page = [_instance("2026-05-12 06:00:00+00:00"), _instance("2026-05-11 06:00:00+00:00")]
    calls: list[dict] = []

    def ignoring_api_get(
        _session, _url, _label, *, rate_limiter, params=None, return_headers=False
    ):
        del rate_limiter, return_headers
        calls.append(params)
        if len(calls) > MAX_API_CALLS:
            raise AssertionError("instances page walk is not making progress")
        return page

    monkeypatch.setattr(eq_module, "api_get", ignoring_api_get)
    options = {"curve_name": CURVE, "start_date": "2026-05-01", "limit": "2"}

    # Act / Assert: the walk raises, so the offset stays where it was,
    # instead of moving the marks past instances it never read.
    with pytest.raises(RuntimeError, match="issued-at-latest"):
        _drain(_make_connector(), "instances", options)
    assert len(calls) <= 6


def test_instances_with_an_unparseable_issued_raises(monkeypatch):
    # Arrange: the instance cannot be placed, so its mark cannot move.
    bad = _instance("2026-05-12 06:00:00+00:00")
    bad["instance"]["issued"] = "not a time"
    monkeypatch.setattr(
        eq_module, "api_get", lambda *_a, **_k: [_instance("2026-05-13 06:00:00+00:00"), bad]
    )
    options = {"curve_name": CURVE, "start_date": "2026-05-01"}

    # Act / Assert
    with pytest.raises(RuntimeError, match=f"issued.*{CURVE}|{CURVE}.*issued"):
        _make_connector().read_table("instances", {}, options)


def test_instances_finished_window_is_not_walked_again_by_the_same_run(monkeypatch):
    # Arrange
    fake = FakeInstancesApi(_seven_hourly_instances())
    monkeypatch.setattr(eq_module, "api_get", fake)
    connector = _make_connector()
    options = {"curve_name": CURVE, "start_date": "2026-05-01"}

    # Act: a window that ends with rows, then the next call of the same run.
    records, offset = connector.read_table("instances", {}, options)
    rows = list(records)
    calls_after_first = len(fake.calls)
    again_rows, again_offset = connector.read_table("instances", offset, options)

    # Assert: the finished offset keeps its top, so the next call returns
    # at once with the same offset and makes no request.
    assert len(rows) == 7 * 2
    assert _entry(offset)["window_top"] == INIT_TS
    assert "next_upper" not in _entry(offset)
    assert list(again_rows) == [] and again_offset == offset
    assert len(fake.calls) == calls_after_first


def test_instances_offset_with_an_unparseable_window_top_raises(monkeypatch):
    # Arrange
    fake = FakeInstancesApi(_seven_hourly_instances())
    monkeypatch.setattr(eq_module, "api_get", fake)
    offset = _wrap({"issued": "2026-05-01 00:00:00+00:00", "tags": {}, "window_top": "not a time"})

    # Act / Assert
    with pytest.raises(ValueError, match="Invalid instances offset"):
        _make_connector().read_table(
            "instances", offset, {"curve_name": CURVE, "start_date": "2026-05-01"}
        )
    assert not fake.calls


def test_instances_finished_window_is_read_again_by_a_later_run(monkeypatch):
    # Arrange: a run finished a window; a later run starts after a new instance.
    instances = _seven_hourly_instances()
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(instances))
    options = {"curve_name": CURVE, "start_date": "2026-05-01"}
    first = _make_connector()
    first._init_ts = "2026-05-16 12:00:00+00:00"  # pylint: disable=protected-access
    rows_before, offset = _drain(first, "instances", options)

    # Act: the next run has a later init time and sees the 17th.
    later = _make_connector()
    rows_after, final = _drain(later, "instances", options, start_offset=offset)

    # Assert: each instance is read exactly once across the two runs.
    issued = sorted(r["issued"] for r in rows_before + rows_after)
    assert len(issued) == 7 * 2 and len(set(issued)) == 7
    assert sorted({r["issued"] for r in rows_after}) == ["2026-05-17 06:00:00+00:00"]
    assert _entry(final)["window_top"] == INIT_TS


def test_instances_compares_issued_as_datetimes_not_text(monkeypatch):
    # Arrange: 12:00+02:00 is 10:00Z, before the 10:30Z init cap, but
    # sorts after it as text.
    monkeypatch.setattr(
        eq_module, "api_get", FakeInstancesApi([_instance("2026-05-11 12:00:00+02:00")])
    )
    connector = _make_connector()
    connector._init_ts = "2026-05-11 10:30:00+00:00"  # pylint: disable=protected-access
    options = {"curve_name": CURVE, "start_date": "2026-05-01"}

    # Act
    rows, _ = _drain(connector, "instances", options)

    # Assert
    assert len(rows) == 2


def test_instances_incremental_sync_returns_only_newer_instances(monkeypatch):
    # Arrange
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(_seven_hourly_instances()))
    connector = _make_connector()
    options = {"curve_name": CURVE, "start_date": "2026-05-01"}
    start = _wrap({"issued": "2026-05-15 06:00:00+00:00"})

    # Act
    rows, _ = _drain(connector, "instances", options, start_offset=start)

    # Assert: 16th and 17th only.
    issued = sorted({r["issued"] for r in rows})
    assert issued == ["2026-05-16 06:00:00+00:00", "2026-05-17 06:00:00+00:00"]


def test_instances_first_sync_sends_default_lower_bound(monkeypatch):
    # Arrange
    fake = FakeInstancesApi([])
    monkeypatch.setattr(eq_module, "api_get", fake)
    # Real init-time cap: the default floor is relative to the wall clock.
    connector = EnergyQuantifiedLakeflowConnect({"api_key": "test-key"})

    # Act
    connector.read_table("instances", {}, {"curve_name": CURVE})

    # Assert
    earliest = fake.calls[0].get("issued-at-earliest")
    assert earliest, "first sync must bound the walk"
    age = datetime.now(timezone.utc) - _parse_eq(earliest)
    # The default floor is today's date minus 30 days, at midnight UTC.
    assert timedelta(days=30) <= age < timedelta(days=31)


def test_instances_first_sync_honours_start_date(monkeypatch):
    # Arrange
    fake = FakeInstancesApi([])
    monkeypatch.setattr(eq_module, "api_get", fake)
    connector = _make_connector()

    # Act
    connector.read_table("instances", {}, {"curve_name": CURVE, "start_date": "2026-05-01"})

    # Assert
    assert _parse_eq(fake.calls[0]["issued-at-earliest"]) == datetime(
        2026, 5, 1, tzinfo=timezone.utc
    )


def test_instances_excludes_instances_after_init_cap(monkeypatch):
    # Arrange
    instances = [_instance("2026-05-19 06:00:00+00:00"), _instance("2026-05-21 06:00:00+00:00")]
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(instances))
    connector = _make_connector()

    # Act
    rows, _ = _drain(connector, "instances", {"curve_name": CURVE, "start_date": "2026-05-01"})

    # Assert
    assert {r["issued"] for r in rows} == {"2026-05-19 06:00:00+00:00"}


# --------------------------------------------------------------------------- #
# Range tables (single-driver path)
# --------------------------------------------------------------------------- #


def _daily_rows(begin: str, end: str) -> list[dict]:
    day = datetime.fromisoformat(begin)
    stop = datetime.fromisoformat(end)
    rows = []
    while day < stop:
        rows.append({"curve_name": CURVE, "datetime": day.date().isoformat(), "value": 1.0})
        day += timedelta(days=1)
    return rows


@pytest.mark.parametrize("table_name", ["ohlc", "srmc"])
def test_range_table_cap_does_not_skip_rest_of_window(monkeypatch, table_name):
    # Arrange: 10-day windows, cap of 3 rows -> the cap lands mid-window.
    cursor_field = TABLE_METADATA[table_name]["cursor_field"]

    def fake_fetch(_self, _options, begin, end):
        return [{**row, cursor_field: row["datetime"]} for row in _daily_rows(begin, end)]

    monkeypatch.setattr(
        EnergyQuantifiedLakeflowConnect, f"_fetch_{table_name}", fake_fetch, raising=True
    )
    connector = _make_connector()
    options = {
        "curve_name": CURVE,
        "period": "month",
        "front": "1",
        "start_date": "2026-04-20",
        "end_date": "2026-05-20",
        "partition_days": "10",
        "max_records_per_batch": "3",
    }

    # Act
    rows, final_offset = _drain(connector, table_name, options)

    # Assert
    days = [r[cursor_field] for r in rows]
    assert len(days) == len(set(days)) == 30
    assert _entry(final_offset) == {"cursor": INIT_DATE}


# --------------------------------------------------------------------------- #
# ohlc: start_date outside subscription history
# --------------------------------------------------------------------------- #

OHLC_OPTIONS = {
    "curve_name": CURVE,
    "period": "month",
    "front": "1",
    "start_date": "2026-04-01",
    "end_date": "2026-05-20",
}


def _ohlc_fetch_with_history_from(first_day: str, calls: list[tuple[str, str]]):
    """Fake ``_fetch_ohlc``: one row per day, but only from ``first_day``."""

    def fake_fetch(_self, _options, begin, end):
        calls.append((begin, end))
        return [
            {**row, "traded_at": row["datetime"]}
            for row in _daily_rows(max(begin, first_day), end)
            if row["datetime"] < end
        ]

    return fake_fetch


def test_ohlc_first_sync_warns_and_continues_when_first_week_is_empty(monkeypatch, caplog):
    # Arrange: data only from 2026-05-01; start_date is a month earlier
    # (an illiquid curve, or a start_date before the subscription history).
    calls: list[tuple[str, str]] = []
    monkeypatch.setattr(
        EnergyQuantifiedLakeflowConnect,
        "_fetch_ohlc",
        _ohlc_fetch_with_history_from("2026-05-01", calls),
    )

    # Act
    with caplog.at_level("WARNING", logger=eq_module.__name__):
        rows, offset = _make_connector().read_table("ohlc", {}, OHLC_OPTIONS)

    # Assert: probed the first week, warned, and still read the data.
    assert calls[0] == ("2026-04-01", "2026-04-08")
    assert "start_date" in caplog.text
    assert list(rows)
    assert _entry(offset) == {"cursor": INIT_DATE}


def test_ohlc_partitioned_first_sync_warns_and_returns_partitions(monkeypatch, caplog):
    # Arrange
    monkeypatch.setattr(
        EnergyQuantifiedLakeflowConnect,
        "_fetch_ohlc",
        _ohlc_fetch_with_history_from("2026-05-01", []),
    )

    # Act: both the batch and the first streaming call probe.
    with caplog.at_level("WARNING", logger=eq_module.__name__):
        batch = _make_connector().get_partitions("ohlc", OHLC_OPTIONS)
        stream = _make_connector().get_partitions(
            "ohlc", OHLC_OPTIONS, {}, _wrap({"cursor": INIT_DATE})
        )

    # Assert
    warnings = [r for r in caplog.records if r.levelname == "WARNING" and "ohlc" in r.getMessage()]
    assert len(warnings) == 2
    assert batch and stream


def test_ohlc_first_sync_proceeds_when_history_covers_start_date(monkeypatch):
    # Arrange
    monkeypatch.setattr(
        EnergyQuantifiedLakeflowConnect,
        "_fetch_ohlc",
        _ohlc_fetch_with_history_from("2026-04-01", []),
    )
    connector = _make_connector()

    # Act
    rows, _ = connector.read_table("ohlc", {}, OHLC_OPTIONS)
    partitions = connector.get_partitions("ohlc", OHLC_OPTIONS)

    # Assert
    assert list(rows)
    assert partitions


def test_ohlc_incremental_sync_does_not_probe(monkeypatch):
    # Arrange: a resumed read over a quiet stretch must not raise.
    calls: list[tuple[str, str]] = []
    monkeypatch.setattr(
        EnergyQuantifiedLakeflowConnect,
        "_fetch_ohlc",
        _ohlc_fetch_with_history_from("2099-01-01", calls),
    )
    connector = _make_connector()

    # Act
    saved = _wrap({"cursor": "2026-05-01"})
    connector.read_table("ohlc", saved, OHLC_OPTIONS)
    connector.get_partitions("ohlc", OHLC_OPTIONS, saved, _wrap({"cursor": INIT_DATE}))

    # Assert: only the real window reads, no extra probe.
    assert ("2026-05-01", "2026-05-08") not in calls


def test_ohlc_short_first_sync_range_does_not_probe(monkeypatch):
    # Arrange: a 2-day range (e.g. a weekend) can legitimately be empty.
    calls: list[tuple[str, str]] = []
    monkeypatch.setattr(
        EnergyQuantifiedLakeflowConnect,
        "_fetch_ohlc",
        _ohlc_fetch_with_history_from("2099-01-01", calls),
    )
    options = {**OHLC_OPTIONS, "start_date": "2026-05-16", "end_date": "2026-05-18"}

    # Act
    rows, _ = _make_connector().read_table("ohlc", {}, options)

    # Assert: only the real window was fetched; no 7-day probe call.
    assert not list(rows)
    assert calls == [("2026-05-16", "2026-05-18")]


# --------------------------------------------------------------------------- #
# srmc primary key
# --------------------------------------------------------------------------- #


def test_srmc_delivery_only_rows_have_non_null_primary_key():
    # Arrange
    body = {
        "contract": {"period": "month", "front": None, "delivery": "2026-07-01"},
        "timeseries": {"curve": {"name": CURVE}, "data": [{"d": "2026-05-01", "v": 10.0}]},
    }
    options = {"period": "month", "delivery": "2026-07-01"}

    # Act
    rows = eq_responses.explode_srmc_response(
        CURVE, body, options
    )

    # Assert
    primary_keys = TABLE_METADATA["srmc"]["primary_keys"]
    assert rows and all(rows[0][key] is not None for key in primary_keys)


def test_srmc_front_and_delivery_contracts_get_distinct_keys():
    # Arrange
    front_body = {"contract": {"period": "month", "front": 1}, "data": [{"d": "2026-05-01"}]}
    delivery_body = {
        "contract": {"period": "month", "delivery": "2026-07-01"},
        "data": [{"d": "2026-05-01"}],
    }

    # Act
    front_row = eq_responses.explode_srmc_response(
        CURVE, front_body, {"period": "month", "front": "1"}
    )[0]
    delivery_row = eq_responses.explode_srmc_response(
        CURVE, delivery_body, {"period": "month", "delivery": "2026-07-01"}
    )[0]

    # Assert
    primary_keys = TABLE_METADATA["srmc"]["primary_keys"]
    assert tuple(front_row[k] for k in primary_keys) != tuple(delivery_row[k] for k in primary_keys)


# --------------------------------------------------------------------------- #
# curves pagination
# --------------------------------------------------------------------------- #


def test_curves_follows_last_page_header(monkeypatch):
    # Arrange: full pages of 2 on pages 1-2, short page 3, X-Last-Page=3.
    pages = {1: ["a", "b"], 2: ["c", "d"], 3: ["e"]}
    seen_pages: list[int] = []

    def fake_api_get(_session, _url, _label, *, rate_limiter, params=None, return_headers=False):
        del rate_limiter
        assert return_headers
        page = params["page"]
        seen_pages.append(page)
        body = [{"name": name} for name in pages.get(page, [])]
        # requests returns case-insensitive headers; the reader relies on it.
        return body, CaseInsensitiveDict({"x-last-page": "3"})

    monkeypatch.setattr(eq_module, "api_get", fake_api_get)
    connector = _make_connector()

    # Act
    records, _ = connector.read_table("curves", {}, {"page_size": "2"})

    # Assert
    assert [r["name"] for r in records] == ["a", "b", "c", "d", "e"]
    assert seen_pages == [1, 2, 3]


def test_curves_keep_description_struct():
    # Arrange: shape returned by the live catalog (2026-12-09).
    raw = {
        "name": "DE Wind Power Production MWh/h 15min Actual",
        "description": {"source": "transparency.entsoe.eu", "notes": "Published under REMIT."},
    }

    # Act
    record = eq_responses.normalise_curve(raw)

    # Assert
    assert record["description"] == {
        "source": "transparency.entsoe.eu",
        "notes": "Published under REMIT.",
    }


def test_curves_without_description_get_null():
    # Act
    record = eq_responses.normalise_curve({"name": "X"})

    # Assert
    assert record["description"] is None


def test_curves_schema_declares_description_struct():
    # Arrange
    schema = EnergyQuantifiedLakeflowConnect({"api_key": "k"}).get_table_schema("curves", {})

    # Act
    field = schema["description"]

    # Assert
    assert [f.name for f in field.dataType.fields] == ["source", "notes"]
    assert field.nullable


@pytest.mark.parametrize(
    ("page_size_option", "expected"),
    [(None, 250), ("500", 250), ("5", 10), ("100", 100)],
)
def test_curves_page_size_stays_within_api_limits(monkeypatch, page_size_option, expected):
    # Arrange: the live API rejects page-size outside [10, 250] with a 400.
    sent: list[int] = []

    def fake_api_get(_session, _url, _label, *, rate_limiter, params=None, return_headers=False):
        del rate_limiter, return_headers
        sent.append(params["page-size"])
        return [], {}

    monkeypatch.setattr(eq_module, "api_get", fake_api_get)
    options = {} if page_size_option is None else {"page_size": page_size_option}

    # Act
    list(_make_connector().read_table("curves", {}, options)[0])

    # Assert
    assert sent == [expected]


def test_curves_without_headers_stops_on_short_page(monkeypatch):
    # Arrange: a full page of 10 (the API minimum), then a short page.
    full_page = [f"curve-{i}" for i in range(10)]
    pages = {1: full_page, 2: ["last"]}
    seen_pages: list[int] = []

    def fake_api_get(_session, _url, _label, *, rate_limiter, params=None, return_headers=False):
        del rate_limiter, return_headers
        seen_pages.append(params["page"])
        return [{"name": n} for n in pages.get(params["page"], [])], {}

    monkeypatch.setattr(eq_module, "api_get", fake_api_get)

    # Act
    records, _ = _make_connector().read_table("curves", {}, {"page_size": "10"})

    # Assert
    assert [r["name"] for r in records] == full_page + ["last"]
    assert seen_pages == [1, 2]


# --------------------------------------------------------------------------- #
# Auth error hint
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("status", [401, 403])
def test_auth_error_names_api_key_option(monkeypatch, status):
    # Arrange
    response = requests.Response()
    response.status_code = status
    response._content = b'{"message": "Invalid API key"}'  # pylint: disable=protected-access
    monkeypatch.setattr(eq_utils, "request_with_retry", lambda *a, **k: response)

    # Act / Assert
    with pytest.raises(RuntimeError, match="api_key"):
        eq_utils.api_get(requests.Session(), "https://example.invalid", "curves", rate_limiter=None)
