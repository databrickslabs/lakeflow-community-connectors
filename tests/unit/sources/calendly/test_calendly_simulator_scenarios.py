"""Scenario tests: table options reach Calendly as query params, run against the simulator."""

from datetime import datetime, timezone
from pathlib import Path

import pytest

from databricks.labs.community_connector.source_simulator import MODE_SIMULATE, Simulator
from databricks.labs.community_connector.sources.calendly.calendly import CalendlyLakeflowConnect

_SPECS = (
    Path(__file__).resolve().parents[4]
    / "src/databricks/labs/community_connector/source_simulator/specs/calendly"
)


@pytest.fixture
def connector():
    sim = Simulator(
        mode=MODE_SIMULATE, spec_path=_SPECS / "endpoints.yaml", corpus_dir=_SPECS / "corpus"
    )
    with sim:
        conn = CalendlyLakeflowConnect({"api_key": "simulator-fake-token"})
        calls = []
        original = conn._get  # pylint: disable=protected-access

        def recording_get(path, params=None, allow_not_found=False):
            calls.append((path, dict(params or {})))
            return original(path, params, allow_not_found)

        conn._get = recording_get  # pylint: disable=protected-access
        conn.calls = calls
        yield conn


def _events_params(conn):
    return [p for path, p in conn.calls if path == "/scheduled_events"][0]


def test_default_scan_sends_org_sort_and_count(connector):
    rows, _ = connector.read_table("scheduled_events", {}, {})
    params = _events_params(connector)
    assert params["organization"].endswith("/organizations/SIMULATED")
    assert params["sort"] == "start_time:asc"
    assert "min_start_time" not in params
    assert len(list(rows)) == 5




def test_start_date_option_becomes_min_start_time(connector):
    rows = list(
        connector.read_table("scheduled_events", {}, {"start_date": "2024-02-03T00:00:00Z"})[0]
    )
    assert _events_params(connector)["min_start_time"] == "2024-02-03T00:00:00.000000Z"
    assert len(rows) == 3




def test_invitees_request_per_event(connector):
    rows = list(connector.read_table("event_invitees", {}, {})[0])
    paths = [p for p, _ in connector.calls]
    assert any(p.endswith("/invitees") for p in paths)
    assert len(rows) == 5


def test_incremental_second_read_returns_nothing(connector):
    _, offset = connector.read_table("scheduled_events", {}, {})
    rows = list(connector.read_table("scheduled_events", offset, {})[0])
    assert rows == []


@pytest.mark.parametrize("table", ["scheduled_events", "event_invitees", "event_types"])
def test_future_dated_records_are_not_returned(connector, table):
    # The simulator spec injects future-dated clones into this table's corpus.
    rows = list(connector.read_table(table, {}, {})[0])
    assert rows
    assert all(
        datetime.fromisoformat(r["updated_at"].replace("Z", "+00:00")) <= datetime.now(timezone.utc)
        for r in rows
    )
