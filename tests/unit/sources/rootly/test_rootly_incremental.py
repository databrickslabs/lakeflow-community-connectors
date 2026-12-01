"""Incident checkpoints must survive page boundaries, retries and later runs."""

import json
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from databricks.labs.community_connector.source_simulator.specs.rootly.handlers import (
    list_resources,
)
from databricks.labs.community_connector.sources.rootly.rootly import RootlyLakeflowConnect
from tests.unit.sources.rootly.test_rootly_behavior import (  # noqa: F401
    connector as connector_fixture,
)
from tests.unit.sources.rootly.test_rootly_behavior import (
    page,
    response,
)
from tests.unit.sources.rootly.test_rootly_behavior import (
    transport as transport_fixture,
)

connector = connector_fixture
transport = transport_fixture

CUTOFF = "2026-11-11T12:00:00+00:00"
EARLIER = "2026-11-11T11:00:00Z"


def incident(identifier, updated=EARLIER):
    return {"id": identifier, "type": "incidents", "attributes": {"updated_at": updated}}


def read(connector, offset=None, size="2"):
    rows, end = connector.read_table("incidents", offset, {"page_size": size})
    return list(rows), end


def pin(connector, offset=None, size="2"):
    """A new window is checkpointed in an empty batch before any page is read."""
    rows, pinned = read(connector, offset, size)
    assert rows == []
    assert pinned == {
        "updated_through": (offset or {}).get("updated_through"),
        "window_end": connector._init_time,
        "page_size": int(size),
    }
    return pinned


def simulate(monkeypatch, records):
    """Serve incidents from the Rootly simulator, recording each prepared request."""
    import requests

    from databricks.labs.community_connector.sources.rootly import rootly

    corpus = SimpleNamespace(get=lambda _: deepcopy(records))
    calls = []

    def get(url, **kwargs):
        prepared = requests.Request("GET", url, params=kwargs["params"]).prepare()
        calls.append(prepared)
        return list_resources(prepared, SimpleNamespace(corpus="incidents"), corpus)

    monkeypatch.setattr(rootly.requests, "get", get)
    return calls


def test_cursor_column_sorts_chronologically_across_utc_offsets(connector, transport):
    _, replies, _ = transport
    connector._init_time = CUTOFF
    # 08:30Z then 09:10Z: the raw strings sort in the opposite order.
    raw = ["2026-11-01T01:30:00.000-07:00", "2026-11-01T01:10:00.5-08:00"]
    replies.append(response(page([incident("a", raw[0]), incident("b", raw[1])], next_cursor=None)))
    rows, _ = read(connector, pin(connector))
    assert [row["attributes"]["updated_at"] for row in rows] == raw
    assert [row["updated_at"] for row in rows] == [
        "2026-11-01T08:30:00.000000+00:00",
        "2026-11-01T09:10:00.500000+00:00",
    ]


def test_equal_timestamps_cross_pages_and_resume_on_new_instance(connector, transport):
    calls, replies, _ = transport
    connector._init_time = CUTOFF
    replies.extend(
        [
            response(page([incident("a"), incident("b")], next_cursor="opaque+/=one")),
            response(page([incident("c"), incident("d")], next_cursor="two")),
            response(page([incident("e")], next_cursor=None)),
            response(page([], next_cursor=None)),
        ]
    )
    pinned = pin(connector)
    assert calls == []  # Pinning the window issues no request.
    first, offset = read(connector, pinned)
    assert len(calls) == 1  # One page per bounded, checkpointable batch.
    saved = json.loads(json.dumps(offset))
    resumed = RootlyLakeflowConnect({"api_token": "synthetic-secret"})
    resumed._init_time = "2026-11-11T13:00:00+00:00"
    second, offset = read(resumed, saved, "1000")
    third, offset = read(resumed, offset, "1000")
    assert [row["id"] for row in first + second + third] == list("abcde")
    assert offset == {"updated_through": CUTOFF}
    assert saved == {
        "updated_through": None,
        "window_end": CUTOFF,
        "after": "opaque+/=one",
        "page_size": 2,
    }
    for _, options in calls[:3]:
        assert options["params"]["page[size]"] == "2"
        assert options["params"]["sort"] == "updated_at"
        assert options["params"]["filter[updated_at][lt]"] == CUTOFF
        assert "page[number]" not in options["params"]
    assert calls[1][1]["params"]["page[after]"] == "opaque+/=one"
    # Finishing an interrupted old window also catches up to this run's cutoff.
    pinned = pin(resumed, offset, "1000")
    assert len(calls) == 3
    rows, end = read(resumed, pinned, "1")
    assert rows == []
    assert end == {"updated_through": "2026-11-11T13:00:00+00:00"}
    assert calls[-1][1]["params"]["filter[updated_at][gte]"] == CUTOFF
    assert calls[-1][1]["params"]["filter[updated_at][lt]"] == "2026-11-11T13:00:00+00:00"
    assert calls[-1][1]["params"]["page[size]"] == "1000"
    assert read(resumed, end) == ([], end)
    assert len(calls) == 4


def test_half_open_windows_include_exact_boundary_and_updates(connector, monkeypatch):
    """Exercise real query construction and the simulator across two runs."""
    records = [incident("old"), incident("boundary", CUTOFF)]
    # The simulator copies records per request, so later edits to this list apply.
    calls = simulate(monkeypatch, records)
    connector._init_time = CUTOFF
    rows, offset = read(connector, pin(connector, size="1"))
    assert [r["id"] for r in rows] == ["old"]
    assert read(connector, offset) == ([], offset)
    records[0]["attributes"]["updated_at"] = "2026-11-11T12:00:30Z"
    newer = RootlyLakeflowConnect({"api_token": "synthetic-secret"})
    newer._init_time = "2026-11-11T12:01:00+00:00"
    rows, offset = read(newer, pin(newer, offset, "1"), "1")
    more, offset = read(newer, offset, "1")
    assert [r["id"] for r in rows + more] == ["boundary", "old"]
    assert read(newer, offset) == ([], offset)
    assert len(calls) == 3


def test_empty_initial_run_checkpoints_and_stops(connector, transport):
    calls, replies, _ = transport
    connector._init_time = CUTOFF
    replies.append(response(page([], next_cursor=None)))
    pinned = pin(connector)
    assert calls == []
    assert read(connector, pinned) == ([], {"updated_through": CUTOFF})
    assert read(connector, {"updated_through": CUTOFF}) == ([], {"updated_through": CUTOFF})
    assert len(calls) == 1


def test_failed_page_retries_same_window_without_mutating_checkpoint(connector, transport):
    calls, replies, _ = transport
    offset = {"updated_through": EARLIER, "window_end": CUTOFF, "after": "token", "page_size": 2}
    original = deepcopy(offset)
    replies.extend([response(status=503)] * 5)
    with pytest.raises(RuntimeError, match="HTTP 503"):
        read(connector, offset)
    assert offset == original
    assert all(call[1]["params"] == calls[0][1]["params"] for call in calls)
    replies.append(response(page([incident("a")], next_cursor=None)))
    rows, end = read(connector, offset)
    assert rows[0]["id"] == "a"
    assert end == {"updated_through": CUTOFF}
    assert calls[-1][1]["params"] == calls[0][1]["params"]


@pytest.mark.parametrize(
    "body",
    [
        page([incident("a")]),  # Missing cursor metadata, never silently finish.
        page([incident("a")], next_cursor=""),
        page([incident("a")], next_cursor=2),
        page([], next_cursor="more"),
        page([incident("a")], next_page=2, next_cursor=None),
        page([incident("a", CUTOFF)], next_cursor=None),
        page([incident("a", "2026-11-11T11:30:00Z"), incident("b")], next_cursor=None),
    ],
)
def test_bad_page_never_advances_checkpoint(connector, transport, body):
    connector._init_time = CUTOFF
    transport[1].append(response(body))
    pinned = pin(connector)
    with pytest.raises(RuntimeError):
        read(connector, pinned)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("2026-11-11T10:00:00Z", "2026-11-11T10:00:00.000000+00:00"),
        ("2026-11-11T10:00:00.5Z", "2026-11-11T10:00:00.500000+00:00"),
        ("2026-11-11T06:00:00.12-05:00", "2026-11-11T11:00:00.120000+00:00"),
        ("2026-11-11T10:00:00.123+00:00", "2026-11-11T10:00:00.123000+00:00"),
        ("2026-11-11T10:00:00.1234+01:00", "2026-11-11T09:00:00.123400+00:00"),
        ("2026-11-11T10:00:00.123456Z", "2026-11-11T10:00:00.123456+00:00"),
        ("2026-11-11T10:00:00.1234567Z", "2026-11-11T10:00:00.123456+00:00"),
    ],
)
def test_any_fraction_length_parses_on_every_supported_python(connector, transport, raw, expected):
    connector._init_time = CUTOFF
    transport[1].append(response(page([incident("a", raw)], next_cursor=None)))
    rows, _ = read(connector, pin(connector))
    assert [row["updated_at"] for row in rows] == [expected]


@pytest.mark.parametrize(
    "value",
    [None, "bad", "2026-11-11T10:00:00", "2026-11-11T10:00:00.5", "2026-11-11T10:00:00.5.5Z"],
)
def test_missing_or_ambiguous_updated_at_fails(connector, transport, value):
    transport[1].append(response(page([incident("a", value)], next_cursor=None)))
    pinned = pin(connector)
    with pytest.raises(ValueError, match="timezone-aware"):
        read(connector, pinned)


def test_repeated_cursor_fails(connector, transport):
    transport[1].append(response(page([incident("a")], next_cursor="same")))
    offset = {"window_end": CUTOFF, "after": "same", "page_size": 2}
    with pytest.raises(RuntimeError, match="repeated"):
        read(connector, offset)


def test_future_records_do_not_keep_available_now_running(connector, monkeypatch):
    cutoff = datetime.now(timezone.utc).replace(microsecond=0)
    connector._init_time = cutoff.isoformat()
    records = [incident("past", (cutoff - timedelta(seconds=1)).isoformat())]
    records += [incident(str(i), (cutoff + timedelta(seconds=i)).isoformat()) for i in range(100)]
    calls = simulate(monkeypatch, records)
    rows, offset = read(connector, pin(connector, size="1"), "1")
    assert [r["id"] for r in rows] == ["past"]
    assert read(connector, offset, "1") == ([], offset)
    assert len(calls) == 1


@pytest.mark.parametrize(
    ("page_size", "max_records", "expected"), [("100", "3", "3"), ("2", "50", "2")]
)
def test_max_records_per_batch_caps_incident_page(
    connector, transport, page_size, max_records, expected
):
    calls, replies, _ = transport
    connector._init_time = CUTOFF
    replies.append(response(page([incident("a")], next_cursor="more")))
    options = {"page_size": page_size, "max_records_per_batch": max_records}
    rows, pinned = connector.read_table("incidents", None, options)
    assert list(rows) == []
    assert calls == []
    assert pinned["page_size"] == int(expected)
    # The pinned page size governs the window even if the options change later.
    _, offset = connector.read_table("incidents", pinned, {"page_size": "1000"})
    assert calls[0][1]["params"]["page[size]"] == expected
    assert offset["page_size"] == int(expected)


@pytest.mark.parametrize("value", ["0", "-1", "many"])
def test_invalid_max_records_per_batch_fails(connector, value):
    with pytest.raises(ValueError, match="max_records_per_batch"):
        connector.read_table("incidents", None, {"max_records_per_batch": value})


def test_replayed_batch_reads_planned_rows_after_page_size_change(monkeypatch):
    """Spark logs a batch's end offset before running it. On recovery it replays
    read_table(start_offset), discards the returned end offset, and resumes from
    the logged one. A page size or clock change in between must not skip rows."""
    records = [
        incident("a", "2026-11-11T09:00:00Z"),
        incident("b", "2026-11-11T09:30:00Z"),
        incident("c", "2026-11-11T10:00:00Z"),
        incident("d", "2026-11-11T12:30:00Z"),
    ]
    simulate(monkeypatch, records)
    planner = RootlyLakeflowConnect({"api_token": "synthetic-secret"})
    planner._init_time = CUTOFF
    start = None
    for _ in range(3):  # Empty batches commit normally until one plans rows.
        planned, logged_end = read(planner, start, "2")
        if planned:
            break
        start = logged_end
    assert [row["id"] for row in planned] == ["a", "b"]
    # Crash before commit; the restarted query uses page_size=1 and a later clock.
    recovered = RootlyLakeflowConnect({"api_token": "synthetic-secret"})
    recovered._init_time = "2026-11-11T13:00:00+00:00"
    replayed, _ = read(recovered, start, "1")
    assert [row["id"] for row in replayed] == ["a", "b"]
    seen = [row["id"] for row in replayed]
    offset = logged_end
    for _ in range(10):
        rows, end = read(recovered, offset, "1")
        seen += [row["id"] for row in rows]
        if end == offset:
            break
        offset = end
    else:
        pytest.fail("incident reads did not converge")
    assert seen == ["a", "b", "c", "d"]
    assert offset == {"updated_through": "2026-11-11T13:00:00+00:00"}


@pytest.mark.parametrize(
    ("offset", "message"),
    [
        ({"updated_through": EARLIER, "after": "token"}, "Incomplete"),
        ({"updated_through": EARLIER, "window_end": CUTOFF}, "Incomplete"),
        ({"window_end": CUTOFF, "after": "token"}, "Incomplete"),
        ({"window_end": CUTOFF, "after": "", "page_size": 2}, "cursor"),
        ({"window_end": CUTOFF, "page_size": 0}, "page size"),
        ({"window_end": CUTOFF, "page_size": True}, "page size"),
        ({"window_end": "2026-11-11T12:00:00", "page_size": 2}, "timezone-aware"),
    ],
)
def test_invalid_incident_checkpoint_fails_without_requests(connector, transport, offset, message):
    with pytest.raises(ValueError, match=message):
        read(connector, offset)
    assert transport[0] == []
