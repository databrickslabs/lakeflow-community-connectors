"""Tests for ``periods`` as a snapshot table, and instances without a data list.

Energy Quantified cuts each period at the request's ``begin`` / ``end``,
so a windowed read turned one period into several rows with different
``begin`` keys.  ``periods`` is therefore read as a snapshot: one request
per curve from ``start_date`` to the data end.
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
    _instance,
    _make_connector,
)

OTHER = "Other Curve MW Capacity"


class FakePeriodsApi:
    """Records each ``/periods/`` request and returns one period per call."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []

    def __call__(self, _session, url, _label, *, rate_limiter, params=None, return_headers=False):
        del rate_limiter, return_headers
        self.calls.append((url, dict(params or {})))
        return {
            "curve": {"name": CURVE},
            "resolution": {"timezone": "UTC"},
            "data": [{"begin": params["begin"], "end": None, "v": 1.0}],
        }


def test_periods_is_a_snapshot_table_with_the_same_key():
    # Act
    meta = _make_connector().read_table_metadata("periods", {})

    # Assert
    assert meta["ingestion_type"] == "snapshot"
    assert meta["primary_keys"] == ["curve_name", "begin"]
    assert "cursor_field" not in meta


def test_periods_is_not_partitioned_and_reads_once():
    # Act / Assert: the same single-driver path as ``curves``.
    connector = _make_connector()
    assert not connector.is_partitioned("periods")
    assert not connector.batch_read_follows_offsets("periods", {})
    with pytest.raises(NotImplementedError):
        connector.get_partitions("periods", {"curve_name": CURVE}, None, None)


def test_periods_reads_one_request_per_curve_from_start_date_to_today(monkeypatch):
    # Arrange
    fake = FakePeriodsApi()
    monkeypatch.setattr(eq_module, "api_get", fake)
    options = {
        "curve_names": f'["{CURVE}", "{OTHER}"]',
        "start_date": "2026-01-01",
        "partition_days": "5",
    }

    # Act
    records, offset = _make_connector().read_table("periods", {}, options)
    rows = list(records)

    # Assert: no windows (``partition_days`` does not apply) and no cursor.
    assert [(c[1]["begin"], c[1]["end"]) for c in fake.calls] == [
        ("2026-01-01", INIT_DATE),
        ("2026-01-01", INIT_DATE),
    ]
    assert len(rows) == 2
    assert offset == {}


def test_periods_ignores_a_saved_offset(monkeypatch):
    # Arrange: an offset saved by the earlier cdc version of the table.
    fake = FakePeriodsApi()
    monkeypatch.setattr(eq_module, "api_get", fake)
    saved = {"curves": {CURVE: {"cursor": "2026-05-10", "as_of": "x"}}}

    # Act
    records, offset = _make_connector().read_table(
        "periods", saved, {"curve_name": CURVE, "start_date": "2026-01-01"}
    )
    list(records)

    # Assert: the whole range is read again, from start_date.
    assert fake.calls[0][1]["begin"] == "2026-01-01"
    assert offset == {}


@pytest.mark.parametrize(
    ("extra", "expected_end"),
    [
        ({"end_date": "2026-03-01"}, "2026-03-01"),
        ({"forward_days": "3"}, "2026-05-23"),
        ({"end_date": "2026-03-01", "forward_days": "3"}, "2026-03-01"),
    ],
)
def test_periods_end_follows_end_date_and_forward_days(monkeypatch, extra, expected_end):
    # Arrange
    fake = FakePeriodsApi()
    monkeypatch.setattr(eq_module, "api_get", fake)

    # Act
    records, _ = _make_connector().read_table(
        "periods", {}, {"curve_name": CURVE, "start_date": "2026-01-01", **extra}
    )
    list(records)

    # Assert
    assert fake.calls[0][1]["end"] == expected_end


@pytest.mark.parametrize(
    "extra",
    [
        {"start_date": "2099-06-01"},
        {"start_date": INIT_DATE},
        {"start_date": "2024-01-01", "end_date": "2023-06-01"},
        {"start_date": "2024-01-01", "end_date": "2024-01-01"},
    ],
)
def test_periods_with_an_empty_range_raises_without_a_request(monkeypatch, extra):
    # Arrange: ``periods`` is a snapshot, so an empty read would empty the
    # table and delete every period it held.
    fake = FakePeriodsApi()
    monkeypatch.setattr(eq_module, "api_get", fake)

    # Act / Assert
    with pytest.raises(ValueError, match="start_date"):
        records, _ = _make_connector().read_table("periods", {}, {"curve_name": CURVE, **extra})
        list(records)
    assert not fake.calls


def test_periods_from_today_with_forward_days_reads_one_request(monkeypatch):
    # Arrange: a start of today is an empty range only without forward_days;
    # the guard compares with the end of the read, not with today.
    fake = FakePeriodsApi()
    monkeypatch.setattr(eq_module, "api_get", fake)

    # Act
    records, _ = _make_connector().read_table(
        "periods", {}, {"curve_name": CURVE, "start_date": INIT_DATE, "forward_days": "2"}
    )
    list(records)

    # Assert
    assert len(fake.calls) == 1
    assert fake.calls[0][1]["begin"] == INIT_DATE
    assert fake.calls[0][1]["end"] == "2026-05-22"


def test_periods_with_a_blank_start_date_raises(monkeypatch):
    # Arrange: a blank value would otherwise fall back to the 30-day default.
    fake = FakePeriodsApi()
    monkeypatch.setattr(eq_module, "api_get", fake)

    # Act / Assert
    with pytest.raises(ValueError, match="start_date"):
        records, _ = _make_connector().read_table(
            "periods", {}, {"curve_name": CURVE, "start_date": "  "}
        )
        list(records)
    assert not fake.calls


@pytest.mark.parametrize("body", [[], {"data": None}])
def test_a_periods_response_of_the_wrong_shape_raises(monkeypatch, body):
    # Arrange
    monkeypatch.setattr(eq_module, "api_get", lambda *_a, **_k: body)

    # Act / Assert
    records, _ = _make_connector().read_table(
        "periods", {}, {"curve_name": CURVE, "start_date": "2026-01-01"}
    )
    with pytest.raises(RuntimeError, match="periods"):
        list(records)


# --------------------------------------------------------------------------- #
# instances: an instance without a data list
# --------------------------------------------------------------------------- #


def test_an_instance_without_a_data_list_raises_naming_the_curve(monkeypatch):
    # Arrange: its tag mark would otherwise move past it with no rows.
    broken = {
        key: value for key, value in _instance("2026-05-19 06:00:00+00:00").items() if key != "data"
    }
    monkeypatch.setattr(eq_module, "api_get", FakeInstancesApi([broken]))

    # Act / Assert
    with pytest.raises(RuntimeError, match=CURVE):
        EnergyQuantifiedLakeflowConnect.read_table(
            _make_connector(), "instances", {}, {"curve_name": CURVE, "start_date": "2026-05-18"}
        )


def test_periods_without_start_date_raises(monkeypatch):
    # Arrange: a default 30-day start would make each snapshot run delete
    # every period that ended before it, so ``start_date`` is required.
    fake = FakePeriodsApi()
    monkeypatch.setattr(eq_module, "api_get", fake)

    # Act / Assert
    with pytest.raises(ValueError, match="start_date"):
        records, _ = _make_connector().read_table("periods", {}, {"curve_name": CURVE})
        list(records)
    assert not fake.calls
