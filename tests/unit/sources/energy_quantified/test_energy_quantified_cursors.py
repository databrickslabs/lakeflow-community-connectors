"""Tests for Energy Quantified per-tag cursors, request names and option checks.

Covers the ``instances`` per-tag high-water marks (a tag published later
at an issue time already read for another tag), capped batches with
several tags at one issue time, the wire names of the ``instances``
query parameters, ``start_date`` validation, the init-time cap on the
partitioned path, and the paged ``curves`` reader.  Reuses the fakes
from ``test_energy_quantified_paging``.
"""

import pytest

from databricks.labs.community_connector.sources.energy_quantified import (
    energy_quantified as eq_module,
)
from databricks.labs.community_connector.sources.energy_quantified.energy_quantified import (
    EnergyQuantifiedLakeflowConnect,
)
from tests.unit.sources.energy_quantified.test_energy_quantified_paging import (
    CURVE,
    INIT_DATE,
    FakeInstancesApi,
    _drain,
    _entry,
    _instance,
    _instance_keys,
    _make_connector,
    _next_run_connector,
    _wrap,
)

OPTIONS = {"curve_name": CURVE, "start_date": "2026-05-01"}


# --------------------------------------------------------------------------- #
# instances: one high-water mark per tag
# --------------------------------------------------------------------------- #


def test_tag_published_later_at_an_issue_time_already_read_is_still_read(monkeypatch):
    # Arrange: both tags have earlier instances, so both have marks.  At
    # the first sync only ``gfs`` 18th 00:00 is published; ``ec`` 18th
    # 00:00 is published after it.
    published = [
        _instance("2026-05-17 00:00:00+00:00", tag="ec"),
        _instance("2026-05-17 00:00:00+00:00", tag="gfs"),
        _instance("2026-05-18 00:00:00+00:00", tag="gfs"),
    ]
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(published))
    first_rows, offset = _drain(_make_connector(), "instances", OPTIONS)

    # Act
    published.append(_instance("2026-05-18 00:00:00+00:00", tag="ec"))
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(published))
    later_rows, later_offset = _drain(_next_run_connector(), "instances", OPTIONS, offset)

    # Assert: the offset kept a mark per tag (the floor one publish margin
    # below the oldest), and the late ``ec`` was read.
    assert _entry(offset) == {
        "issued": "2026-05-16 00:00:00+00:00",
        "tags": {"ec": "2026-05-17 00:00:00+00:00", "gfs": "2026-05-18 00:00:00+00:00"},
        "window_top": "2026-05-20 00:00:00+00:00",
    }
    assert {(r["issued"], r["tag"]) for r in later_rows} == {("2026-05-18 00:00:00+00:00", "ec")}
    keys = _instance_keys(list(first_rows) + later_rows)
    assert len(keys) == len(set(keys)) == 4 * 2
    assert _entry(later_offset)["tags"] == {
        "ec": "2026-05-18 00:00:00+00:00",
        "gfs": "2026-05-18 00:00:00+00:00",
    }


def test_each_tag_is_re_read_only_from_its_own_mark(monkeypatch):
    # Arrange: ``gfs`` is ahead of ``ec``; a sync from those marks must
    # not repeat ``gfs`` 17th even though the query starts at ``ec``'s mark.
    published = [
        _instance("2026-05-16 00:00:00+00:00", tag="ec"),
        _instance("2026-05-17 00:00:00+00:00", tag="gfs"),
        _instance("2026-05-17 00:00:00+00:00", tag="ec"),
    ]
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(published))
    start = _wrap(
        {
            "issued": "2026-05-16 00:00:00+00:00",
            "tags": {"ec": "2026-05-16 00:00:00+00:00", "gfs": "2026-05-17 00:00:00+00:00"},
        }
    )

    # Act
    rows, _ = _drain(_make_connector(), "instances", OPTIONS, start)

    # Assert
    assert {(r["issued"], r["tag"]) for r in rows} == {("2026-05-17 00:00:00+00:00", "ec")}


def test_capped_batches_with_three_tags_at_one_issue_time_read_each_once(monkeypatch):
    # Arrange: three tags share one issue time; a cap of 2 rows (one
    # instance) is reached inside that issue time.
    issued = "2026-05-15 06:00:00+00:00"
    instances = [
        _instance("2026-05-16 06:00:00+00:00", tag="a", rows=1),
        _instance(issued, tag="a", rows=1),
        _instance(issued, tag="b", rows=1),
        _instance(issued, tag="c", rows=1),
        _instance("2026-05-14 06:00:00+00:00", tag="a", rows=1),
    ]
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(instances))
    options = {**OPTIONS, "max_records_per_batch": "2"}

    # Act
    rows, offset = _drain(_make_connector(), "instances", options)

    # Assert: every (issued, tag) once, and all three tags got a mark.
    pairs = [(r["issued"], r["tag"]) for r in rows]
    assert len(pairs) == len(set(pairs)) == 5
    assert set(_entry(offset)["tags"]) == {"a", "b", "c"}


def test_old_single_mark_offset_still_resumes(monkeypatch):
    # Arrange: an offset written before per-tag marks existed.
    monkeypatch.setattr(
        eq_module, "api_get", FakeInstancesApi([_instance("2026-05-17 06:00:00+00:00")])
    )

    # Act
    rows, offset = _drain(
        _make_connector(), "instances", OPTIONS, _wrap({"issued": "2026-05-16 06:00:00+00:00"})
    )

    # Assert
    assert {r["issued"] for r in rows} == {"2026-05-17 06:00:00+00:00"}
    assert _entry(offset)["tags"] == {"": "2026-05-17 06:00:00+00:00"}


def test_instances_query_uses_energy_quantified_wire_names(monkeypatch):
    # Arrange
    fake = FakeInstancesApi([])
    monkeypatch.setattr(eq_module, "api_get", fake)
    options = {
        **OPTIONS,
        "limit": "7",
        "tags": "ec",
        "exclude_tags": "gfs",
        "frequency": "PT1H",
        "timezone": "CET",
    }

    # Act
    _make_connector().read_table("instances", {}, options)

    # Assert: hyphenated names, as the REST API expects.
    assert set(fake.calls[0]) == {
        "limit",
        "issued-at-earliest",
        "issued-at-latest",
        "timezone",
        "tags",
        "exclude-tags",
        "frequency",
    }
    assert fake.calls[0]["exclude-tags"] == "gfs"
    assert fake.calls[0]["limit"] == 7


# --------------------------------------------------------------------------- #
# start_date validation
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("table_name", ["timeseries", "instances"])
@pytest.mark.parametrize("bad", ["2024/01/01", "yesterday"])
def test_unparseable_start_date_raises(table_name, bad):
    # Arrange
    options = {"curve_name": CURVE, "start_date": bad}

    # Act / Assert: no silent empty read that still moves the cursor.
    with pytest.raises(ValueError, match="start_date"):
        _make_connector().read_table(table_name, {}, options)


def test_unparseable_start_date_raises_on_the_partitioned_path():
    # Act / Assert
    with pytest.raises(ValueError, match="start_date"):
        _make_connector().get_partitions("timeseries", {"curve_name": CURVE, "start_date": "x"})


# --------------------------------------------------------------------------- #
# Partitioned path: same init-time cap as the single-driver path
# --------------------------------------------------------------------------- #


def test_read_partition_drops_rows_at_or_after_the_init_cap(monkeypatch):
    # Arrange: 00:30+01:00 on the cap date is before the cap in UTC; the
    # Z value on the cap date is not.
    rows = [
        {"curve_name": CURVE, "datetime": "2026-05-19 23:00Z"},
        {"curve_name": CURVE, "datetime": f"{INIT_DATE}T00:30:00+01:00"},
        {"curve_name": CURVE, "datetime": f"{INIT_DATE} 00:30Z"},
    ]
    monkeypatch.setattr(
        EnergyQuantifiedLakeflowConnect, "_fetch_timeseries", lambda *_a, **_k: rows
    )
    partition = {"begin": "2026-05-19", "end": INIT_DATE}

    # Act
    kept = list(_make_connector().read_partition("timeseries", partition, {"curve_name": CURVE}))

    # Assert
    assert [r["datetime"] for r in kept] == [
        "2026-05-19 23:00Z",
        f"{INIT_DATE}T00:30:00+01:00",
    ]


# --------------------------------------------------------------------------- #
# curves: one page in memory at a time
# --------------------------------------------------------------------------- #


def test_curves_fetches_the_next_page_only_when_the_first_is_consumed(monkeypatch):
    # Arrange
    pages = {1: [{"name": f"c{i}"} for i in range(10)], 2: [{"name": "last"}]}
    fetched: list[int] = []

    def fake_api_get(_session, _url, _label, *, rate_limiter, params=None, return_headers=False):
        del rate_limiter, return_headers
        fetched.append(params["page"])
        return pages.get(params["page"], []), {}

    monkeypatch.setattr(eq_module, "api_get", fake_api_get)

    # Act
    records, _ = _make_connector().read_table("curves", {}, {"page_size": "10"})
    first = [next(records) for _ in range(10)]
    fetched_after_first_page = list(fetched)
    rest = list(records)

    # Assert
    assert fetched_after_first_page == [1]
    assert [r["name"] for r in first + rest] == [f"c{i}" for i in range(10)] + ["last"]
    assert fetched == [1, 2]


# --------------------------------------------------------------------------- #
# Option bounds
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    ("table_name", "key", "value"),
    [
        ("timeseries", "partition_days", "0"),
        ("timeseries", "lookback_days", "-1"),
        ("instances", "limit", "0"),
    ],
)
def test_option_below_its_minimum_raises(monkeypatch, table_name, key, value):
    # Arrange
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi([]))
    monkeypatch.setattr(
        EnergyQuantifiedLakeflowConnect, f"_fetch_{table_name}", lambda *_a, **_k: [], raising=False
    )
    start = _wrap({"cursor": "2026-05-10"}) if key == "lookback_days" else {}

    # Act / Assert
    with pytest.raises(ValueError, match=key):
        _make_connector().read_table(table_name, start, {**OPTIONS, key: value})


def test_instances_limit_above_the_api_maximum_is_reduced_with_a_warning(monkeypatch, caplog):
    # Arrange
    fake = FakeInstancesApi([])
    monkeypatch.setattr(eq_module, "api_get", fake)

    # Act
    with caplog.at_level("WARNING"):
        _make_connector().read_table("instances", {}, {**OPTIONS, "limit": "50"})

    # Assert
    assert fake.calls[0]["limit"] == 25
    assert "limit=50" in caplog.text


def test_range_tables_have_a_finite_default_batch_cap(monkeypatch):
    # Arrange: more rows than the default cap in the first window.
    big = [{"curve_name": CURVE, "datetime": "2026-05-01"}] * 50_001
    monkeypatch.setattr(EnergyQuantifiedLakeflowConnect, "_fetch_timeseries", lambda *_a: big)
    options = {"curve_name": CURVE, "start_date": "2026-04-01", "partition_days": "10"}

    # Act
    _, offset = _make_connector().read_table("timeseries", {}, options)

    # Assert: the batch stopped after the first window instead of reading them all.
    assert _entry(offset) == {"cursor": "2026-04-11", "resume": True}


# --------------------------------------------------------------------------- #
# Round 4: stale tag marks, response shapes, timeseries cdc, periods lookback
# --------------------------------------------------------------------------- #


def test_a_stopped_tag_no_longer_holds_the_floor_back(monkeypatch):
    # Arrange: tag ``old`` stopped on 2026-04-01; ``ec`` runs to 2026-05-17.
    published = [_instance("2026-04-01 00:00:00+00:00", tag="old")] + [
        _instance(f"2026-05-{day:02d} 00:00:00+00:00", tag="ec") for day in range(1, 18)
    ]
    fake = FakeInstancesApi(published)
    monkeypatch.setattr(eq_module, "api_get", fake)
    _, offset = _drain(_make_connector(), "instances", {**OPTIONS, "start_date": "2026-03-01"})

    # Act: a second sync with no new data.
    fake.calls.clear()
    rows, again = _drain(_next_run_connector(), "instances", OPTIONS, offset)

    # Assert: the stale mark was dropped, so the floor is one publish
    # margin below the newest mark and the empty sync is one cheap request.
    assert set(_entry(offset)["tags"]) == {"ec"}
    assert _entry(offset)["issued"] == "2026-05-16 00:00:00+00:00"
    assert not rows and again == offset
    assert len(fake.calls) == 1


def test_tag_max_age_days_keeps_older_marks(monkeypatch):
    # Arrange
    published = [
        _instance("2026-05-01 00:00:00+00:00", tag="slow"),
        _instance("2026-05-17 00:00:00+00:00", tag="ec"),
    ]
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi(published))

    # Act
    _, offset = _drain(_make_connector(), "instances", {**OPTIONS, "tag_max_age_days": "30"})

    # Assert
    assert set(_entry(offset)["tags"]) == {"slow", "ec"}


def test_non_list_instances_body_raises(monkeypatch):
    # Arrange
    monkeypatch.setattr(eq_module, "api_get", lambda *a, **k: {"message": "unexpected"})

    # Act / Assert: never treated as an empty page that moves the cursor.
    with pytest.raises(RuntimeError, match="JSON array"):
        _make_connector().read_table("instances", {}, OPTIONS)


def test_timeseries_is_cdc_sequenced_by_fetched_at(monkeypatch):
    # Arrange
    body = {"curve": {"name": CURVE}, "data": [{"d": "2026-05-01 00:00Z", "v": 1.0}]}
    monkeypatch.setattr(eq_module, "api_get", lambda *a, **k: body)

    # Act
    rows = _make_connector()._fetch_timeseries(  # pylint: disable=protected-access
        {"curve_name": CURVE}, "2026-05-01", "2026-05-02"
    )

    # Assert
    meta = EnergyQuantifiedLakeflowConnect({"api_key": "k"}).read_table_metadata("timeseries", {})
    assert meta["ingestion_type"] == "cdc"
    assert meta["cursor_field"] == "fetched_at"
    assert rows[0]["fetched_at"]


def test_lookback_applies_from_a_saved_cursor_only():
    table_name = "timeseries"
    # Arrange
    options = {"curve_name": CURVE, "start_date": "2026-05-01", "lookback_days": "7"}
    connector = _make_connector()

    # Act: the first streaming batch (``initialOffset`` is ``{}``) and a resumed one.
    end = _wrap({"cursor": INIT_DATE})
    first = connector.get_partitions(table_name, options, {}, end)
    resumed = connector.get_partitions(table_name, options, _wrap({"cursor": "2026-05-15"}), end)

    # Assert
    assert first[0]["begin"] == "2026-05-01"
    assert resumed[0]["begin"] == "2026-05-08"


def test_range_fetchers_cover_exactly_the_range_tables():
    # Arrange
    from databricks.labs.community_connector.sources.energy_quantified.energy_quantified_schemas import (  # pylint: disable=import-outside-toplevel,line-too-long
        RANGE_TABLE_TIME_FIELDS,
    )

    # Act / Assert: the dispatch map and the range-table list stay in step.
    connector = _make_connector()
    for table in RANGE_TABLE_TIME_FIELDS:
        assert callable(connector._range_fetcher(table))  # pylint: disable=protected-access
    with pytest.raises(ValueError):
        connector._range_fetcher("instances")  # pylint: disable=protected-access


def test_retry_warning_names_the_url(monkeypatch, caplog):
    # Arrange
    from databricks.labs.community_connector.sources.energy_quantified import (  # pylint: disable=import-outside-toplevel
        energy_quantified_utils as eq_utils,
    )
    import requests  # pylint: disable=import-outside-toplevel

    ok = requests.Response()
    ok.status_code = 200
    ok._content = b"[]"  # pylint: disable=protected-access
    throttled = requests.Response()
    throttled.status_code = 429
    responses = [throttled, ok]

    class Session:
        def get(self, *_a, **_k):
            return responses.pop(0)

    class Limiter:
        def wait(self):
            return None

    monkeypatch.setattr(eq_utils.time, "sleep", lambda _s: None)
    url = "https://app.energyquantified.com/api/metadata/curves/"

    # Act
    with caplog.at_level("WARNING", logger=eq_utils.__name__):
        eq_utils.request_with_retry(Session(), "GET", url, rate_limiter=Limiter())

    # Assert
    assert url in caplog.text
