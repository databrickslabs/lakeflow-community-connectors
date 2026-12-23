"""Focused tests for Klaviyo cursor reads, caps, lookback, and retries.

The simulator suite serves every endpoint as one page and ignores
filters, so ties at the batch limit, back-dated rows, the lookback, events
windowing, and transient-failure retries are exercised here with a
stubbed ``paginate_get`` (or HTTP session).
"""

import re
from datetime import datetime, timedelta, timezone

import pytest
import requests

from databricks.labs.community_connector.sources.klaviyo import klaviyo as kmod
from databricks.labs.community_connector.sources.klaviyo import klaviyo_utils as kutils
from databricks.labs.community_connector.sources.klaviyo.klaviyo import KlaviyoLakeflowConnect

INIT_TS = "2026-05-20T00:00:00Z"
MAX_BATCHES = 100


def _connector() -> KlaviyoLakeflowConnect:
    connector = KlaviyoLakeflowConnect({"api_key": "pk_test"})
    connector._init_ts = INIT_TS  # pylint: disable=protected-access
    return connector


def _stamp(minute: int, micro: int = 0) -> str:
    base = datetime(2026, 5, 1, tzinfo=timezone.utc) + timedelta(minutes=minute, microseconds=micro)
    return base.isoformat()


def _record(rid: str, field: str, value: str, **attrs) -> dict:
    return {"type": "x", "id": rid, "attributes": {field: value, **attrs}}


_FILTER = re.compile(r"(greater-or-equal|greater-than|less-than)\((\w+),([^)]+)\)")
_CHANNEL = re.compile(r"equals\(messages\.channel,'(\w+)'\)")


def _parse(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


class FakePages:
    """Stand-in for ``paginate_get``: serves ``records`` sorted, records params.

    Applies the time filters on ``field`` (``greater-or-equal``,
    ``greater-than``, ``less-than``) like the API, so windowed reads
    only see their own window.  A record with a ``_channel`` attribute is
    served only to requests whose ``equals(messages.channel,...)`` filter
    names that channel; a record without one is served to every channel.
    """

    def __init__(self, records: list[dict], field: str) -> None:
        self.field = field
        self.records = sorted(records, key=lambda r: _parse(r["attributes"][field]))
        self.calls: list[dict] = []

    def __call__(self, _session, _url, params, _label, pacer=None):
        del pacer
        self.calls.append(dict(params))
        bounds = [
            (op, _parse(value))
            for op, field, value in _FILTER.findall(params.get("filter", ""))
            if field == self.field
        ]
        channel = _CHANNEL.search(params.get("filter", ""))
        for rec in self.records:
            rec_channel = rec["attributes"].get("_channel")
            if channel and rec_channel and rec_channel != channel.group(1):
                continue
            stamp = _parse(rec["attributes"][self.field])
            if all(_FILTER_OPS[op](stamp, bound) for op, bound in bounds):
                yield rec


_FILTER_OPS = {
    "greater-or-equal": lambda stamp, bound: stamp >= bound,
    "greater-than": lambda stamp, bound: stamp > bound,
    "less-than": lambda stamp, bound: stamp < bound,
}


def _drain(connector, table, options, offset=None):
    rows, offset = [], offset or {}
    for _ in range(MAX_BATCHES):
        records, nxt = connector.read_table(table, offset, options)
        rows.extend(records)
        if nxt == offset:
            return rows, offset
        offset = nxt
    pytest.fail("read_table did not converge")
    return rows, offset


@pytest.mark.parametrize("table", ["profiles", "lists", "segments", "flows", "templates"])
def test_tied_rows_at_the_cap_are_all_emitted_once(monkeypatch, table):
    # Arrange: three rows share one timestamp; the batch limit (2) splits them.
    recs = [_record(r, "updated", _stamp(5)) for r in ("a", "b", "c")] + [
        _record("d", "updated", _stamp(9))
    ]
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, "updated"))

    # Act
    rows, _ = _drain(_connector(), table, {"max_records_per_batch": "2"})

    # Assert
    assert sorted(r["id"] for r in rows) == ["a", "b", "c", "d"]


def test_fractional_and_offset_timestamps_compare_as_datetimes(monkeypatch):
    # Arrange: '10:00:00.5+00:00' is after a '10:00:00Z' cursor even
    # though it sorts before it as text.
    recs = [_record("late", "updated", "2026-05-01T10:00:00.500000+00:00")]
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, "updated"))
    offset = {"cursor": "2026-05-01T10:00:00Z", "seen_ids": [], "drained": True}

    # Act
    rows, _ = _drain(_connector(), "flows", {}, offset)

    # Assert
    assert [r["id"] for r in rows] == ["late"]


@pytest.mark.parametrize(
    ("table", "expected"),
    [
        ("profiles", "greater-than(updated,2026-05-01T09:59:59Z)"),
        ("lists", "greater-than(updated,2026-05-01T09:59:59Z)"),
        ("segments", "greater-than(updated,2026-05-01T09:59:59Z)"),
        ("flows", "greater-or-equal(updated,2026-05-01T10:00:00Z)"),
    ],
)
def test_cursor_filter_uses_each_tables_allowed_operator(monkeypatch, table, expected):
    # Arrange: profiles / lists / segments reject greater-or-equal live.
    fake = FakePages([], "updated")
    monkeypatch.setattr(kmod, "paginate_get", fake)

    # Act
    _connector().read_table(table, {"cursor": "2026-05-01T10:00:00.250000+00:00"}, {})

    # Assert
    assert fake.calls[0]["filter"] == expected


def test_events_lookback_reemits_back_dated_events_after_a_drained_read(monkeypatch):
    # Arrange: the previous read drained at 10:00; an event back-dated to
    # 09:30 arrived late.
    recs = [
        _record("backdated", "datetime", "2026-05-01T09:30:00+00:00"),
        _record("new", "datetime", "2026-05-01T10:30:00+00:00"),
    ]
    fake = FakePages(recs, "datetime")
    monkeypatch.setattr(kmod, "paginate_get", fake)
    offset = {"cursor": "2026-05-01T10:00:00Z", "seen_ids": [], "drained": True}

    # Act
    records, _ = _connector().read_table("events", offset, {})

    # Assert: windows start one lookback before the cursor and end at the init time.
    assert sorted(r["id"] for r in records) == ["backdated", "new"]
    assert fake.calls[0]["filter"].startswith("greater-or-equal(datetime,2026-05-01T09:00:00Z)")
    assert f"less-than(datetime,{INIT_TS})" in fake.calls[-1]["filter"]


def test_events_lookback_is_skipped_mid_backfill_and_when_zero(monkeypatch):
    # Arrange
    recs = [_record("old", "datetime", "2026-05-01T09:30:00+00:00")]
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, "datetime"))
    capped = {"cursor": "2026-05-01T10:00:00Z", "seen_ids": [], "drained": False}
    drained = {**capped, "drained": True}

    # Act
    mid_backfill, _ = _connector().read_table("events", capped, {})
    off, _ = _connector().read_table("events", drained, {"lookback_seconds": "0"})

    # Assert
    assert not list(mid_backfill)
    assert not list(off)


def test_events_partitions_cap_windows_per_microbatch_and_continue(monkeypatch):
    # Arrange: a 2-year backfill with 1-day windows exceeds 500 windows.
    monkeypatch.setattr(kmod, "paginate_get", FakePages([], "datetime"))
    connector = _connector()
    options = {"start_timestamp": "2024-01-01T00:00:00Z"}

    # Act
    first_end = connector.latest_offset("events", options, None)
    parts_1 = connector.get_partitions("events", options, None, first_end)
    second_end = connector.latest_offset("events", options, first_end)
    parts_2 = connector.get_partitions("events", options, first_end, second_end)

    # Assert: the second microbatch starts exactly where the first ended.
    assert len(parts_1) == 500 and first_end["drained"] is False
    assert parts_2[0]["start"] == parts_1[-1]["end"] == first_end["cursor"]
    assert second_end == {"cursor": INIT_TS, "drained": True}


def test_events_partition_streams_pages_and_encodes_properties(monkeypatch):
    # Arrange
    recs = [_record("e1", "datetime", _stamp(1), event_properties={"a": {"b": 1}})]
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, "datetime"))

    # Act
    rows = _connector().read_partition("events", {"start": _stamp(0), "end": _stamp(60)}, {})

    # Assert: a generator, with nested properties kept as JSON.
    assert not isinstance(rows, list)
    (row,) = list(rows)
    assert row["event_properties"] == '{"a": {"b": 1}}'


def test_events_default_start_is_the_oldest_event(monkeypatch):
    # Arrange
    oldest = _record("first", "datetime", "2026-01-08T14:36:10+00:00")
    monkeypatch.setattr(kmod, "paginate_get", FakePages([oldest], "datetime"))

    # Act
    parts = _connector().get_partitions("events", {})

    # Assert
    assert parts[0]["start"] == "2026-01-08T14:36:10Z"


def test_campaigns_read_table_uses_the_streaming_offset_and_partitions(monkeypatch):
    # Arrange: records without ``_channel`` are served to every channel;
    # each channel's read must cover all of them.
    recs = [_record(f"c{i}", "updated_at", _stamp(i)) for i in range(3)]
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, "updated_at"))
    connector = _connector()

    # Act
    rows, offset = _drain(connector, "campaigns", {})
    stream_end = connector.latest_offset("campaigns", {}, None)

    # Assert: one offset shape for both paths, every (channel, id) once.
    assert sorted((r["channel"], r["id"]) for r in rows) == sorted(
        (ch, f"c{i}") for ch in ("email", "sms", "mobile_push") for i in range(3)
    )
    assert offset == stream_end == {"cursor": INIT_TS, "drained": True}


# --------------------------------------------------------------------------- #
# HTTP layer
# --------------------------------------------------------------------------- #


def _response(status: int, headers: dict | None = None) -> requests.Response:
    resp = requests.Response()
    resp.status_code = status
    resp._content = b'{"data": []}'  # pylint: disable=protected-access
    resp.headers.update(headers or {})
    return resp


@pytest.mark.parametrize("error", [requests.Timeout, requests.ConnectionError])
def test_transient_network_errors_are_retried(monkeypatch, error):
    # Arrange
    outcomes = [error("boom"), _response(200)]

    def flaky_get(*_a, **_k):
        item = outcomes.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    session = requests.Session()
    monkeypatch.setattr(session, "get", flaky_get)
    monkeypatch.setattr(kutils.time, "sleep", lambda _s: None)

    # Act
    response = kutils.request_with_retry(session, "https://a.klaviyo.com/api/x/")

    # Assert
    assert response.status_code == 200


def test_retry_after_wait_never_shortens_the_servers_window():
    # Act
    waits = [kutils._retry_wait(_response(429, {"Retry-After": "10"}), 1.0) for _ in range(200)]  # pylint: disable=protected-access

    # Assert
    assert min(waits) >= 10.0


@pytest.mark.parametrize("status", [401, 403])
def test_auth_errors_name_the_api_key_and_scopes(monkeypatch, status):
    # Arrange
    monkeypatch.setattr(kutils, "request_with_retry", lambda *a, **k: _response(status))

    # Act / Assert
    with pytest.raises(RuntimeError, match="api_key.*read access"):
        kutils.api_get(requests.Session(), "https://a.klaviyo.com/api/x/", None, "profiles")


def test_lookback_seconds_zero_is_accepted():
    # Act / Assert
    assert (
        kutils.parse_int_option(
            {"lookback_seconds": "0"}, "lookback_seconds", 3600, allow_zero=True
        )
        == 0
    )
    with pytest.raises(ValueError, match="page_size"):
        kutils.parse_int_option({"page_size": "0"}, "page_size", 10)
