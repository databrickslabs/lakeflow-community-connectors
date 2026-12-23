"""Tests for curve lists, ``forward_days``, the ``instances`` floor margin and option checks.

Covers ``curve_names`` (one offset entry per curve, on both read paths),
reading values dated after today with ``forward_days``, the publish
margin below the ``instances`` floor, a first sync with nothing to read,
``latest_offset`` with an ``end_date``, the ``srmc`` wire names, the
``429`` hint, and that every option the code reads is allowlisted.
Reuses the fakes from ``test_energy_quantified_paging``.
"""

import re
from pathlib import Path

import pytest
import requests
import yaml

from databricks.labs.community_connector.sources.energy_quantified import (
    energy_quantified as eq_module,
)
from databricks.labs.community_connector.sources.energy_quantified import (
    energy_quantified_utils as eq_utils,
)
from databricks.labs.community_connector.sources.energy_quantified.energy_quantified import (
    EnergyQuantifiedLakeflowConnect,
)
from databricks.labs.community_connector.sources.energy_quantified.energy_quantified_responses import (
    explode_instance_response,
    explode_ohlc_response,
    explode_periods_response,
    explode_srmc_response,
    explode_timeseries_response,
)
from databricks.labs.community_connector.sources.energy_quantified.energy_quantified_schemas import (
    MAX_INSTANCES_LIMIT,
)
from databricks.labs.community_connector.sparkpds.lakeflow_datasource import read_whole_table
from tests.unit.sources.energy_quantified.test_energy_quantified_paging import (
    CURVE,
    INIT_DATE,
    INIT_TS,
    FakeInstancesApi,
    _daily_rows,
    _drain,
    _entry,
    _instance,
    _make_connector,
    _next_run_connector,
    _wrap,
)

OTHER = "Other Curve MWh/h H Actual"
# A timeseries / periods entry once its read reaches today, in this run.
DONE = {"cursor": INIT_DATE, "as_of": INIT_TS}
TWO_CURVES = f'["{CURVE}", "{OTHER}"]'
SOURCE_DIR = Path(eq_module.__file__).parent


def _fake_timeseries(calls: list):
    """A ``_fetch_timeseries`` that returns one row per day and records each call."""

    def fetch(_self, options, begin, end):
        calls.append((options["curve_name"], begin, end))
        return [
            {**row, "curve_name": options["curve_name"], "fetched_at": "2026-05-20T00:00:00Z"}
            for row in _daily_rows(begin, end)
        ]

    return fetch


# --------------------------------------------------------------------------- #
# curve_names
# --------------------------------------------------------------------------- #


def test_curve_names_reads_every_curve_with_its_own_cursor(monkeypatch):
    # Arrange
    calls: list = []
    monkeypatch.setattr(
        EnergyQuantifiedLakeflowConnect, "_fetch_timeseries", _fake_timeseries(calls)
    )
    options = {"curve_names": TWO_CURVES, "start_date": "2026-05-10"}

    # Act
    rows, offset = _drain(_make_connector(), "timeseries", options)

    # Assert: ten days for each curve, and one cursor per curve.
    assert sorted({r["curve_name"] for r in rows}) == sorted([CURVE, OTHER])
    assert len(rows) == 2 * 10
    assert offset == {"curves": {CURVE: DONE, OTHER: DONE}}


def test_a_curve_added_later_backfills_from_start_date_alone(monkeypatch):
    # Arrange: ``CURVE`` is up to date; ``OTHER`` is new to the list.
    calls: list = []
    monkeypatch.setattr(
        EnergyQuantifiedLakeflowConnect, "_fetch_timeseries", _fake_timeseries(calls)
    )
    options = {"curve_names": TWO_CURVES, "start_date": "2026-05-10", "lookback_days": "0"}
    start = _wrap({"cursor": INIT_DATE})

    # Act
    rows, offset = _drain(_make_connector(), "timeseries", options, start)

    # Assert: only ``OTHER`` is read, from ``start_date``.
    assert {r["curve_name"] for r in rows} == {OTHER}
    assert min(begin for curve, begin, _ in calls if curve == OTHER) == "2026-05-10"
    assert _entry(offset, OTHER) == DONE


def test_partitions_carry_the_curve_and_read_it(monkeypatch):
    # Arrange
    calls: list = []
    monkeypatch.setattr(
        EnergyQuantifiedLakeflowConnect, "_fetch_timeseries", _fake_timeseries(calls)
    )
    options = {"curve_names": TWO_CURVES, "start_date": "2026-05-10", "partition_days": "5"}
    connector = _make_connector()

    # Act
    end = connector.latest_offset("timeseries", options, {})
    parts = connector.get_partitions("timeseries", options, {}, end)
    rows = [r for p in parts for r in connector.read_partition("timeseries", p, options)]

    # Assert: two windows per curve, each read for its own curve.
    assert sorted((p["curve_name"], p["begin"]) for p in parts) == sorted(
        (curve, begin) for curve in (CURVE, OTHER) for begin in ("2026-05-10", "2026-05-15")
    )
    assert {(r["curve_name"]) for r in rows} == {CURVE, OTHER}
    assert end == {"curves": {CURVE: DONE, OTHER: DONE}}


def test_the_batch_limit_leaves_later_curves_for_the_next_batch(monkeypatch):
    # Arrange: each curve has 10 rows; the limit is 10.
    calls: list = []
    monkeypatch.setattr(
        EnergyQuantifiedLakeflowConnect, "_fetch_timeseries", _fake_timeseries(calls)
    )
    options = {
        "curve_names": TWO_CURVES,
        "start_date": "2026-05-10",
        "max_records_per_batch": "10",
    }

    # Act
    records, offset = _make_connector().read_table("timeseries", {}, options)

    # Assert: the first curve fills the batch; the second has no entry yet.
    assert {r["curve_name"] for r in records} == {CURVE}
    assert offset == {"curves": {CURVE: DONE}}


def test_instances_keeps_marks_per_curve(monkeypatch):
    # Arrange: the fake serves the same instances for any curve.
    monkeypatch.setattr(
        eq_module, "api_get", FakeInstancesApi([_instance("2026-05-17 06:00:00+00:00", tag="ec")])
    )
    options = {"curve_names": TWO_CURVES, "start_date": "2026-05-01"}

    # Act
    rows, offset = _drain(_make_connector(), "instances", options)

    # Assert: the instance was read once for each curve (2 rows each).
    assert len(rows) == 2 * 2
    for curve in (CURVE, OTHER):
        assert _entry(offset, curve)["tags"] == {"ec": "2026-05-17 06:00:00+00:00"}


@pytest.mark.parametrize(
    ("options", "match"),
    [
        ({"curve_name": CURVE, "curve_names": TWO_CURVES}, "not both"),
        ({"curve_names": "not json"}, "JSON list"),
        ({"curve_names": "[]"}, "non-empty"),
        ({"curve_names": '["ok", ""]'}, "non-empty"),
        ({}, "curve_name"),
    ],
)
def test_bad_curve_options_raise(options, match):
    # Act / Assert
    with pytest.raises(ValueError, match=match):
        _make_connector().read_table("timeseries", {}, {"start_date": "2026-05-01", **options})


# --------------------------------------------------------------------------- #
# forward_days
# --------------------------------------------------------------------------- #


def test_forward_days_reads_values_after_today_without_moving_the_cursor(monkeypatch):
    # Arrange
    calls: list = []
    monkeypatch.setattr(
        EnergyQuantifiedLakeflowConnect, "_fetch_timeseries", _fake_timeseries(calls)
    )
    options = {"curve_name": CURVE, "start_date": "2026-05-18", "forward_days": "3"}

    # Act
    rows, offset = _drain(_make_connector(), "timeseries", options)

    # Assert: the 18th to the 22nd (three days after the 20th), cursor at today.
    assert sorted(r["datetime"] for r in rows) == [
        "2026-05-18",
        "2026-05-19",
        "2026-05-20",
        "2026-05-21",
        "2026-05-22",
    ]
    assert _entry(offset) == DONE


def test_forward_days_partitions_follow_the_cursor_end(monkeypatch):
    # Arrange
    monkeypatch.setattr(EnergyQuantifiedLakeflowConnect, "_fetch_timeseries", lambda *_a: [])
    options = {"curve_name": CURVE, "start_date": "2026-05-18", "forward_days": "3"}
    connector = _make_connector()

    # Act
    end = connector.latest_offset("timeseries", options, {})
    parts = connector.get_partitions("timeseries", options, {}, end)

    # Assert
    assert _entry(end) == DONE
    assert [(p["begin"], p["end"]) for p in parts] == [
        ("2026-05-18", "2026-05-20"),
        ("2026-05-20", "2026-05-23"),
    ]


def test_forward_days_does_not_go_past_end_date_or_apply_to_ohlc(monkeypatch):
    # Arrange
    connector = _make_connector()
    timeseries = {"curve_name": CURVE, "start_date": "2026-05-18", "forward_days": "10"}

    # Act
    bounded = connector.get_partitions("timeseries", {**timeseries, "end_date": "2026-05-22"})
    ohlc = connector.get_partitions("ohlc", {**timeseries, "start_date": "2026-05-18"})

    # Assert
    assert bounded[-1]["end"] == "2026-05-22"
    assert ohlc[-1]["end"] == INIT_DATE


def test_forward_days_above_its_maximum_is_reduced_with_a_warning(caplog):
    # Act
    with caplog.at_level("WARNING"):
        parts = _make_connector().get_partitions(
            "timeseries", {"curve_name": CURVE, "start_date": "2026-05-19", "forward_days": "400"}
        )

    # Assert: 366 days after 2026-05-20.
    assert parts[-1]["end"] == "2027-05-21"
    assert "forward_days" in caplog.text


def test_negative_forward_days_raises():
    # Act / Assert
    with pytest.raises(ValueError, match="forward_days"):
        _make_connector().get_partitions(
            "timeseries", {"curve_name": CURVE, "start_date": "2026-05-01", "forward_days": "-1"}
        )


# --------------------------------------------------------------------------- #
# instances: publish margin below the floor
# --------------------------------------------------------------------------- #


def test_a_tag_dropped_as_stale_and_published_at_the_floor_time_is_read(monkeypatch):
    # Arrange: ``D`` publishes daily; ``M``'s last instance is more than
    # ``tag_max_age_days`` behind, so its mark is dropped.
    published = [_instance("2026-05-01 00:00:00+00:00", tag="M")] + [
        _instance(f"2026-05-{day:02d} 00:00:00+00:00", tag="D") for day in range(10, 18)
    ]
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(published))
    options = {"curve_name": CURVE, "start_date": "2026-04-30"}
    _, offset = _drain(_make_connector(), "instances", options)

    # Act: ``M`` is then published at ``D``'s newest issue time.
    published.append(_instance("2026-05-17 00:00:00+00:00", tag="M"))
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(published))
    rows, _ = _drain(_next_run_connector(), "instances", options, offset)

    # Assert: the floor sits a day below ``D``'s mark, so ``M`` is read
    # and ``D`` is not repeated.
    assert set(_entry(offset)["tags"]) == {"D"}
    assert {(r["issued"], r["tag"]) for r in rows} == {("2026-05-17 00:00:00+00:00", "M")}


# --------------------------------------------------------------------------- #
# First sync with nothing to read; latest_offset with end_date
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("table_name", ["timeseries", "ohlc"])
def test_a_first_sync_with_start_date_at_the_end_saves_no_cursor(table_name):
    # Arrange
    options = {"curve_name": CURVE, "start_date": INIT_DATE}
    connector = _make_connector()

    # Act
    records, offset = connector.read_table(table_name, {}, options)
    end = connector.latest_offset(table_name, options, {})

    # Assert: a corrected start_date still applies on the next run.
    assert not list(records)
    assert offset == {} and end == {}


def test_latest_offset_returns_end_date_when_it_is_before_today():
    # Act
    end = _make_connector().latest_offset(
        "timeseries",
        {"curve_name": CURVE, "start_date": "2026-05-01", "end_date": "2026-05-10"},
        {},
    )

    # Assert: a fixed range in the past carries no run stamp, so it is
    # not read again on later runs.
    assert end == _wrap({"cursor": "2026-05-10"})


# --------------------------------------------------------------------------- #
# srmc wire names and the 429 hint
# --------------------------------------------------------------------------- #


def test_srmc_options_are_sent_with_hyphens(monkeypatch):
    # Arrange
    sent: list[dict] = []

    def fake_api_get(_session, _url, _label, *, rate_limiter, params=None, return_headers=False):
        del rate_limiter, return_headers
        sent.append(dict(params or {}))
        return {}

    monkeypatch.setattr(eq_module, "api_get", fake_api_get)
    monkeypatch.setattr(eq_module, "explode_srmc_response", lambda *_a: [])
    options = {
        "curve_name": CURVE,
        "period": "month",
        "front": "1",
        "carbon_emissions": "0.36",
        "api2_tonne_to_mwh": "6.978",
        "gas_therm_to_mwh": "0.029",
        "carbon_tax_area": "GB",
    }

    # Act
    _make_connector()._fetch_srmc(options, "2026-05-01", "2026-05-02")  # pylint: disable=protected-access

    # Assert: the names EQ's own Python client sends.
    assert {"carbon-emissions", "api2-tonne-to-mwh", "gas-therm-to-mwh", "carbon-tax-area"} <= set(
        sent[0]
    )
    assert not {k for k in sent[0] if "_" in k}


def test_a_429_after_the_retries_names_the_throttling(monkeypatch):
    # Arrange
    throttled = requests.Response()
    throttled.status_code = 429
    throttled._content = b'{"message": "slow down"}'  # pylint: disable=protected-access
    monkeypatch.setattr(eq_utils, "request_with_retry", lambda *_a, **_k: throttled)

    # Act / Assert
    with pytest.raises(RuntimeError, match="throttling.*partition_days"):
        eq_utils.api_get(None, "https://example.invalid/", "timeseries", rate_limiter=None)


# --------------------------------------------------------------------------- #
# Every option the code reads is allowlisted
# --------------------------------------------------------------------------- #

# The ways the connector reads a table option: ``table_options.get("x")``,
# ``"x" in table_options``, ``table_options["x"]``, a helper taking
# ``(table_options, "x", ...)``, and ``("x", "<wire name>")`` tuple maps.
_READ_PATTERNS = (
    r'table_options\.get\(\s*"([a-z_]+)"',
    r'"([a-z_]+)" in table_options',
    r'table_options\[\s*"([a-z_]+)"\s*\]',
    r'\(\s*table_options,\s*"([a-z_]+)"',
    r'\(\s*"([a-z_]+)",\s*"[a-z0-9_-]+"\s*\)',
)


def test_every_option_the_code_reads_is_in_the_allowlist():
    # Arrange
    source = "\n".join(
        path.read_text()
        for path in SOURCE_DIR.glob("energy_quantified*.py")
        if not path.name.startswith("_generated")
    )
    spec = yaml.safe_load((SOURCE_DIR / "connector_spec.yaml").read_text())
    allowlist = {key.strip() for key in spec["external_options_allowlist"].split(",")}

    # Act
    read = {key for pattern in _READ_PATTERNS for key in re.findall(pattern, source)}
    read -= set(EnergyQuantifiedLakeflowConnect({"api_key": "k"}).list_tables())  # table names
    read |= {"max_records_per_batch", "curve_names"}  # read inside helpers by name

    # Assert
    assert read, "the scan found no options; the patterns are out of date"
    assert read - allowlist == set()


# --------------------------------------------------------------------------- #
# Batch reads follow the offsets
# --------------------------------------------------------------------------- #


def test_a_batch_read_of_instances_reads_past_the_batch_limit(monkeypatch):
    # Arrange: five instances of 2 rows each; a batch limit of 2 rows.
    published = [_instance(f"2026-05-{day:02d} 06:00:00+00:00") for day in range(10, 15)]
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(published))
    options = {"curve_name": CURVE, "start_date": "2026-05-01", "max_records_per_batch": "2"}

    # Act: what a direct spark.read does.
    rows = list(read_whole_table(_make_connector(), "instances", options))

    # Assert: every instance, not just the first batch.
    assert len({r["issued"] for r in rows}) == 5
    assert len(rows) == 5 * 2


def test_batch_reads_follow_offsets_for_instances_and_range_tables():
    # Act / Assert
    connector = _make_connector()
    for table in ("instances", "timeseries", "ohlc", "srmc"):
        assert connector.batch_read_follows_offsets(table, {})
    for snapshot in ("curves", "periods"):
        assert not connector.batch_read_follows_offsets(snapshot, {})


# --------------------------------------------------------------------------- #
# Code review: stale tags at the floor, a new run re-reads, removed curves,
# Retry-After
# --------------------------------------------------------------------------- #


def test_a_stale_tag_between_the_floor_and_the_age_limit_is_not_emitted_twice(monkeypatch):
    # Arrange: ``A`` publishes daily up to the 17th; ``B``'s mark (10th
    # 12:00) sets the floor a day below it, at the 9th 12:00.  ``X`` has
    # one instance at the 9th 18:00: above the floor, but more than
    # ``tag_max_age_days`` (7) behind ``A``.
    published = [_instance(f"2026-05-{day:02d} 00:00:00+00:00", tag="A") for day in range(10, 18)]
    published += [
        _instance("2026-05-10 12:00:00+00:00", tag="B"),
        _instance("2026-05-09 18:00:00+00:00", tag="X"),
    ]
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(published))
    options = {"curve_name": CURVE, "start_date": "2026-05-09"}
    first, offset = _drain(_make_connector(), "instances", options)

    # Act: a new instance moves the offset, so the window is walked again.
    published.append(_instance("2026-05-18 00:00:00+00:00", tag="A"))
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(published))
    later, _ = _drain(_next_run_connector(), "instances", options, offset)

    # Assert: ``X`` was read once, and only the new ``A`` instance after that.
    x_rows = [r for r in first + later if r["tag"] == "X"]
    assert len({r["issued"] for r in x_rows}) == 1 and len(x_rows) == 2
    assert {(r["issued"], r["tag"]) for r in later} == {("2026-05-18 00:00:00+00:00", "A")}


@pytest.mark.parametrize("path", ["read_table", "partitions"])
def test_a_new_run_re_reads_the_lookback_and_forward_windows(monkeypatch, path):
    # Arrange: the cursor is already at today, saved by an earlier run.
    calls: list = []
    monkeypatch.setattr(EnergyQuantifiedLakeflowConnect, "_fetch_timeseries", _fake_timeseries(calls))
    options = {"curve_name": CURVE, "lookback_days": "2", "forward_days": "1"}
    earlier_run = _wrap({"cursor": INIT_DATE, "as_of": "2026-05-20 00:00:00+00:00"})
    this_run = _wrap(DONE)
    connector = _make_connector()
    connector._init_ts = "2026-05-20 09:00:00+00:00"  # pylint: disable=protected-access

    # Act
    if path == "read_table":
        rows, offset = connector.read_table("timeseries", earlier_run, options)
        again, settled = connector.read_table("timeseries", offset, options)
        days = sorted(r["datetime"] for r in rows)
        assert not list(again) and settled == offset
    else:
        end = connector.latest_offset("timeseries", options, earlier_run)
        parts = connector.get_partitions("timeseries", options, earlier_run, end)
        days = [p["begin"] for p in parts]
        assert connector.get_partitions("timeseries", options, end, end) == []
        offset = end

    # Assert: two lookback days and one forward day, then the entry settles.
    assert days[0] == "2026-05-18" and days[-1] in ("2026-05-20", "2026-05-21")
    assert _entry(offset) == {"cursor": INIT_DATE, "as_of": "2026-05-20 09:00:00+00:00"}
    assert this_run != offset


def test_a_curve_removed_from_the_list_keeps_its_entry_on_both_paths(monkeypatch):
    # Arrange
    monkeypatch.setattr(EnergyQuantifiedLakeflowConnect, "_fetch_ohlc", lambda *_a: [])
    options = {"curve_name": CURVE, "period": "month", "front": "1", "start_date": "2026-05-15"}
    saved = {"curves": {OTHER: {"cursor": "2026-05-12"}}}
    connector = _make_connector()

    # Act
    end = connector.latest_offset("ohlc", options, saved)
    _, offset = connector.read_table("ohlc", saved, options)

    # Assert
    assert _entry(end, OTHER) == _entry(offset, OTHER) == {"cursor": "2026-05-12"}


def test_a_long_retry_after_is_honoured_up_to_five_minutes(monkeypatch):
    # Arrange
    throttled = requests.Response()
    throttled.status_code = 429
    throttled.headers["Retry-After"] = "120"
    slept: list[float] = []
    monkeypatch.setattr(eq_utils.time, "sleep", slept.append)

    # Act
    eq_utils._sleep_with_retry_after(  # pylint: disable=protected-access
        throttled, 1, 1.0, "HTTP 429", "https://example.invalid/"
    )
    throttled.headers["Retry-After"] = "100000"
    eq_utils._sleep_with_retry_after(  # pylint: disable=protected-access
        throttled, 2, 1.0, "HTTP 429", "https://example.invalid/"
    )

    # Assert: 120 s (plus jitter) is waited; an absurd value is cut to 300 s.
    assert 120 <= slept[0] <= 121
    assert slept[1] == 300


# --------------------------------------------------------------------------- #
# Range responses of the wrong shape; a full issue time of instances
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("table_name", ["timeseries", "periods", "ohlc", "srmc"])
@pytest.mark.parametrize("body", [[], "oops", {"message": "x"}, {"data": None}])
def test_a_range_response_of_the_wrong_shape_raises(monkeypatch, table_name, body):
    # Arrange: never read as an empty window that moves the cursor on.
    monkeypatch.setattr(eq_module, "api_get", lambda *_a, **_k: body)
    options = {"curve_name": CURVE, "period": "month", "front": "1", "start_date": "2026-05-10"}

    # Act / Assert (``periods`` reads lazily, so drain the records too)
    with pytest.raises(RuntimeError, match=table_name):
        records, _ = _make_connector().read_table(table_name, {}, options)
        list(records)


def test_an_empty_range_window_is_still_read_as_empty(monkeypatch):
    # Arrange
    monkeypatch.setattr(eq_module, "api_get", lambda *_a, **_k: {"data": []})

    # Act
    rows, offset = _drain(_make_connector(), "ohlc", {"curve_name": CURVE, "start_date": "2026-05-15"})

    # Assert
    assert not rows and _entry(offset)["cursor"] == INIT_DATE


def test_more_tags_than_one_request_returns_at_one_issue_time_raises(monkeypatch):
    # Arrange: 25 tags (the API maximum) at one issue time.
    published = [
        _instance("2026-05-17 00:00:00+00:00", tag=f"t{i}") for i in range(MAX_INSTANCES_LIMIT)
    ]
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(published))
    options = {"curve_name": CURVE, "start_date": "2026-05-01", "limit": "2"}

    # Act / Assert: the walk stops instead of skipping tags it cannot reach.
    with pytest.raises(RuntimeError, match="share issue time"):
        _drain(_make_connector(), "instances", options)


def test_tags_past_the_page_edge_are_read_by_the_probe(monkeypatch):
    # Arrange: three tags at one issue time, two per page.
    published = [_instance("2026-05-17 00:00:00+00:00", tag=t) for t in ("a", "b", "c")]
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(published))
    options = {"curve_name": CURVE, "start_date": "2026-05-01", "limit": "2"}

    # Act
    rows, _ = _drain(_make_connector(), "instances", options)

    # Assert: every tag is read once (two rows per instance).
    assert sorted({r["tag"] for r in rows}) == ["a", "b", "c"]
    assert len(rows) == 6
    assert len({(r["issued"], r["tag"], r["datetime"]) for r in rows}) == 6


def test_one_tag_short_of_the_api_maximum_at_one_issue_time_is_read(monkeypatch):
    # Arrange: 24 tags (one below the API maximum) at one issue time.
    tags = [f"t{i:02d}" for i in range(MAX_INSTANCES_LIMIT - 1)]
    published = [_instance("2026-05-17 00:00:00+00:00", tag=t) for t in tags]
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(published))
    options = {"curve_name": CURVE, "start_date": "2026-05-01", "limit": "2"}

    # Act: no error, because every tag fits in one request at the maximum.
    rows, _ = _drain(_make_connector(), "instances", options)

    # Assert
    assert sorted({r["tag"] for r in rows}) == tags
    assert len(rows) == 2 * len(tags)


# --------------------------------------------------------------------------- #
# Redirects, Retry-After values, week dates, ohlc rows without delivery
# --------------------------------------------------------------------------- #


def test_a_redirect_is_not_followed_and_raises(monkeypatch):
    # Arrange: the key must not go to another host.
    seen: dict = {}
    moved = requests.Response()
    moved.status_code = 302
    moved.headers["Location"] = "https://elsewhere.example/"

    def fake_get(_url, **kwargs):
        seen.update(kwargs)
        return moved

    session = requests.Session()
    monkeypatch.setattr(session, "get", fake_get)

    class Limiter:
        def wait(self):
            return None

    # Act / Assert
    with pytest.raises(RuntimeError, match="302"):
        eq_utils.api_get(session, "https://app.energyquantified.com/api/x/", "curves", rate_limiter=Limiter())
    assert seen["allow_redirects"] is False


@pytest.mark.parametrize("header", ["nan", "inf", "-5"])
def test_a_bad_retry_after_falls_back_to_the_backoff(monkeypatch, header):
    # Arrange
    throttled = requests.Response()
    throttled.status_code = 429
    throttled.headers["Retry-After"] = header
    slept: list[float] = []
    monkeypatch.setattr(eq_utils.time, "sleep", slept.append)

    # Act
    eq_utils._sleep_with_retry_after(  # pylint: disable=protected-access
        throttled, 1, 2.0, "HTTP 429", "https://example.invalid/"
    )

    # Assert: the 2 s backoff plus jitter, never nan or negative.
    assert 2.0 <= slept[0] <= 3.0


@pytest.mark.parametrize(("value", "ok"), [("2026-03-02", True), ("2026-W10-1", False), ("2026-3-2", False)])
def test_only_yyyy_mm_dd_counts_as_a_date(value, ok):
    # Act / Assert
    assert eq_utils.is_date_only(value) is ok


def test_an_ohlc_product_without_delivery_raises():
    # Arrange
    body = {"data": [{"product": {"traded_at": "2026-05-01", "period": "month", "front": 1}}]}

    # Act / Assert: a null key column would make the framework drop the row.
    with pytest.raises(RuntimeError, match="delivery"):
        explode_ohlc_response(CURVE, body)


# --------------------------------------------------------------------------- #
# Code review: no backward cursor, resume without lookback, timezones,
# ohlc front, srmc key by query
# --------------------------------------------------------------------------- #


def test_a_lowered_end_date_never_moves_a_saved_cursor_backward():
    # Arrange
    options = {"curve_name": CURVE, "period": "month", "front": "1", "end_date": "2026-05-01"}
    saved = _wrap({"cursor": "2026-05-15"})

    # Act
    end = _make_connector().latest_offset("ohlc", options, saved)

    # Assert
    assert _entry(end) == {"cursor": "2026-05-15"}


def test_a_resumed_batch_does_not_re_read_the_lookback(monkeypatch):
    # Arrange: a cut entry from an earlier batch of the same read.
    calls: list = []
    monkeypatch.setattr(EnergyQuantifiedLakeflowConnect, "_fetch_timeseries", _fake_timeseries(calls))
    options = {"curve_name": CURVE, "lookback_days": "7", "partition_days": "5"}

    # Act
    _make_connector().read_table("timeseries", _wrap({"cursor": "2026-05-10", "resume": True}), options)

    # Assert: reading resumes at the cut, not seven days before it.
    assert calls[0][1] == "2026-05-10"


def test_a_non_utc_timezone_keeps_the_hours_before_local_midnight(monkeypatch):
    # Arrange: rows after UTC midnight of today, inside the local window.
    rows = [{"curve_name": CURVE, "datetime": f"{INIT_DATE}T03:00:00+00:00"}]
    monkeypatch.setattr(EnergyQuantifiedLakeflowConnect, "_fetch_timeseries", lambda *_a: rows)
    part = {"curve_name": CURVE, "begin": "2026-05-19", "end": INIT_DATE}

    # Act
    kept = list(
        _make_connector().read_partition(
            "timeseries", part, {"curve_name": CURVE, "timezone": "Europe/Gas_Day"}
        )
    )
    utc = list(_make_connector().read_partition("timeseries", part, {"curve_name": CURVE}))

    # Assert: the API's end bounds non-UTC windows; UTC still cuts at midnight.
    assert len(kept) == 1 and utc == []


def test_an_ohlc_product_without_front_raises():
    # Arrange
    body = {"data": [{"product": {"traded_at": "2026-05-01", "period": "month", "delivery": "2026-06-01"}}]}

    # Act / Assert
    with pytest.raises(RuntimeError, match="front"):
        explode_ohlc_response(CURVE, body)


def test_the_srmc_key_follows_a_delivery_query_even_when_a_front_is_returned():
    # Arrange
    body = {
        "contract": {"period": "month", "front": 3, "delivery": "2027-03-01"},
        "data": [{"date": "2026-12-01", "value": 1.0}],
    }

    # Act
    (row,) = explode_srmc_response(CURVE, body, {"period": "month", "delivery": "2027-03-01"})

    # Assert: stable as the contract rolls from front 3 to front 2.
    assert row["contract_key"] == "delivery:2027-03-01"


def test_srmc_options_at_the_top_level_of_the_body_reach_the_row():
    # Arrange: the live shape; the simulator corpus nests them instead.
    body = {
        "contract": {"period": "month", "front": 1},
        "srmc_options": {"efficiency": 0.42, "carbon_emissions": 0.36},
        "data": [{"d": "2026-12-01", "v": 61.5}],
    }

    # Act
    (row,) = explode_srmc_response(CURVE, body, {"period": "month", "front": "1"})

    # Assert
    assert row["efficiency"] == 0.42
    assert row["carbon_emissions"] == 0.36


# --------------------------------------------------------------------------- #
# Data items that are not objects; srmc contract options
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("item", [None, ["2026-05-01", 1.0], "2026-05-01"])
@pytest.mark.parametrize(
    ("label", "explode"),
    [
        ("timeseries", lambda body: explode_timeseries_response(CURVE, body)),
        ("periods", lambda body: explode_periods_response(CURVE, body)),
        ("ohlc", lambda body: explode_ohlc_response(CURVE, body)),
        ("srmc", lambda body: explode_srmc_response(CURVE, body, {"front": "1"})),
        ("instances", lambda body: explode_instance_response(CURVE, body)),
    ],
)
def test_a_data_item_that_is_not_an_object_raises(label, explode, item):
    # Arrange: one good-looking body whose data list holds a non-object.
    body = {"curve": {"name": CURVE}, "instance": {"issued": INIT_TS}, "data": [item]}

    # Act / Assert: never skipped while the cursor moves past the window.
    with pytest.raises(RuntimeError, match=label):
        explode(body)


def test_srmc_with_both_front_and_delivery_raises_before_any_request(monkeypatch):
    # Arrange
    requests_sent: list = []
    monkeypatch.setattr(eq_module, "api_get", lambda *a, **_k: requests_sent.append(a))
    options = {
        "curve_name": CURVE,
        "period": "month",
        "front": "1",
        "delivery": "2026-07-01",
        "start_date": "2026-05-10",
    }

    # Act / Assert
    with pytest.raises(ValueError, match="front.*delivery"):
        _make_connector().read_table("srmc", {}, options)
    assert not requests_sent


@pytest.mark.parametrize(
    ("contract", "expected"),
    [
        ({"front": "", "delivery": "2026-07-01"}, {"delivery": "2026-07-01"}),
        ({"front": "  ", "delivery": "2026-07-01"}, {"delivery": "2026-07-01"}),
        ({"front": "1", "delivery": " "}, {"front": "1"}),
    ],
)
def test_a_blank_srmc_contract_option_counts_as_unset(monkeypatch, contract, expected):
    # Arrange
    sent: list = []

    def fake_api_get(_session, _url, _label, *, params=None, **_kwargs):
        sent.append(dict(params or {}))
        return {"data": []}

    monkeypatch.setattr(eq_module, "api_get", fake_api_get)
    options = {"curve_name": CURVE, "period": "month", "start_date": "2026-05-10", **contract}

    # Act
    records, _ = _make_connector().read_table("srmc", {}, options)
    list(records)

    # Assert: only the set option is sent, and "not both" does not fire.
    assert sent
    for params in sent:
        assert {k: params.get(k) for k in ("front", "delivery") if k in params} == expected


def test_a_blank_srmc_front_alone_raises_the_missing_contract_error(monkeypatch):
    # Arrange
    sent: list = []
    monkeypatch.setattr(eq_module, "api_get", lambda *a, **_k: sent.append(a))
    options = {"curve_name": CURVE, "period": "month", "front": "", "start_date": "2026-05-10"}

    # Act / Assert
    with pytest.raises(ValueError, match="requires either"):
        records, _ = _make_connector().read_table("srmc", {}, options)
        list(records)
    assert not sent
