"""Connector-specific tests for the Infobip log paths the simulator does not reach.

``requests.get`` is replaced with a fake because the simulator serves each
endpoint as one page with no cursor, so cursor paging, the window split and
the retry loop never run under the simulator.
"""

import logging
from datetime import timedelta

import pytest
import requests

from databricks.labs.community_connector.sources.infobip import infobip as infobip_module
from databricks.labs.community_connector.sources.infobip.infobip import (
    InfobipLakeflowConnect,
    _parse_ts,
)
from databricks.labs.community_connector.sources.infobip.infobip_schemas import (
    MAX_RETRIES,
    MAX_RETRY_DELAY,
)

BASE_OPTIONS = {"api_key": "test-api-key", "base_url": "https://api.test.infobip.com"}
INIT_TIME = _parse_ts("2026-01-02T00:00:00Z")
RUN = "2026-01-02T00:00:00.000000Z"
WINDOW_OPTIONS = {
    "start_timestamp": "2026-01-01T00:00:00Z",
    "window_seconds": "3600",
    "windows_per_batch": "3",
    "lookback_seconds": "3600",
}


def _connector(init_time=INIT_TIME, fake=None, monkeypatch=None):
    conn = InfobipLakeflowConnect(BASE_OPTIONS)
    if fake is not None:
        monkeypatch.setattr(conn._session, "get", fake)  # pylint: disable=protected-access
    # The real init time is "now"; tests pin it so the windows are predictable.
    conn._init_time = init_time  # pylint: disable=protected-access
    return conn


def _record(message_id, sent_at):
    return {"messageId": message_id, "sentAt": sent_at, "to": "41793026727", "text": "hi"}


class FakeResponse:
    def __init__(self, status_code=200, body=None, headers=None, text=""):
        self.status_code = status_code
        self._body = body if body is not None else {}
        self.headers = headers or {}
        self.text = text

    def json(self):
        return self._body


class FakeInfobip:
    """Stands in for ``requests.get``: filters by sentSince/sentUntil (inclusive)
    and pages by ``limit``, optionally returning a ``nextCursor``."""

    def __init__(self, records, cursor_pages=True):
        self.records = records
        self.cursor_pages = cursor_pages
        self.calls = []

    def __call__(self, url, params=None, timeout=None):
        self.calls.append(dict(params))
        since = _parse_ts(params["sentSince"])
        until = _parse_ts(params["sentUntil"])
        matched = sorted(
            (r for r in self.records if since <= _parse_ts(r["sentAt"]) <= until),
            key=lambda r: r["sentAt"],
        )
        limit = int(params["limit"])
        offset = int(params.get("cursor", "0"))
        page = matched[offset : offset + limit]
        if not self.cursor_pages:
            return FakeResponse(200, {"results": page})
        next_cursor = str(offset + limit) if offset + limit < len(matched) else None
        return FakeResponse(200, {"results": page, "cursor": {"nextCursor": next_cursor}})


def test_second_read_resumes_from_saved_offset(monkeypatch):
    records = [
        _record("m-0030", "2026-01-01T00:30:00.000+0000"),
        _record("m-0130", "2026-01-01T01:30:00.000+0000"),
        _record("m-0530", "2026-01-01T05:30:00.000+0000"),
    ]
    fake = FakeInfobip(records)
    conn = _connector(fake=fake, monkeypatch=monkeypatch)

    first_rows, first_offset = conn.read_table("sms_logs", {}, WINDOW_OPTIONS)
    first_ids = [r["messageId"] for r in first_rows]
    assert first_offset == {"cursor": "2026-01-01T03:00:00.000+00:00", "run": RUN}
    assert first_ids == ["m-0030", "m-0130"]
    assert fake.calls[0]["limit"] == "1000"

    # The second trigger starts at the saved cursor, re-reads one hour of lookback,
    # and must not return anything older than that.
    second_rows, second_offset = conn.read_table("sms_logs", first_offset, WINDOW_OPTIONS)
    second_ids = [r["messageId"] for r in second_rows]
    assert second_offset == {"cursor": "2026-01-01T06:00:00.000+00:00", "run": RUN}
    assert second_ids == ["m-0530"]


def test_full_page_without_cursor_splits_window_without_loss(monkeypatch):
    records = [
        _record("m-1", "2026-01-01T00:10:00.000+0000"),
        _record("m-2", "2026-01-01T00:20:00.000+0000"),
        _record("m-3", "2026-01-01T00:30:00.000+0000"),
    ]
    fake = FakeInfobip(records, cursor_pages=False)
    conn = _connector(fake=fake, monkeypatch=monkeypatch)

    rows = list(
        conn._read_window(  # pylint: disable=protected-access
            "sms_logs",
            _parse_ts("2026-01-01T00:00:00Z"),
            _parse_ts("2026-01-01T00:59:59.999Z"),
            2,
        )
    )

    assert len(fake.calls) > 1, "a full page without a cursor must trigger the split"
    assert sorted(r["messageId"] for r in rows) == ["m-1", "m-2", "m-3"]


def test_one_millisecond_window_without_cursor_raises_with_context(monkeypatch):
    fake = FakeInfobip([_record("m-1", "2026-01-01T00:00:00.000+0000")], cursor_pages=False)
    conn = _connector(fake=fake, monkeypatch=monkeypatch)
    since = _parse_ts("2026-01-01T00:00:00Z")

    with pytest.raises(RuntimeError) as excinfo:
        list(
            conn._read_window(  # pylint: disable=protected-access
                "sms_logs", since, since, 1
            )
        )

    message = str(excinfo.value)
    assert "'sms_logs'" in message
    assert "sentSince=2026-01-01T00:00:00.000+0000" in message
    assert "sentUntil=2026-01-01T00:00:00.000+0000" in message
    assert "'limit' (up to 1000)" in message


def test_message_on_window_boundary_is_read_once(monkeypatch):
    records = [
        _record("m-early", "2026-01-01T00:30:00.000+0000"),
        # Exactly on the boundary between the first and second window.
        _record("m-boundary", "2026-01-01T01:00:00.000+0000"),
    ]
    conn = _connector(init_time=_parse_ts("2026-01-01T02:00:00Z"), fake=FakeInfobip(records), monkeypatch=monkeypatch)
    options = {**WINDOW_OPTIONS, "windows_per_batch": "2"}

    rows, _ = conn.read_table("sms_logs", {}, options)
    ids = sorted(r["messageId"] for r in rows)

    assert ids == ["m-boundary", "m-early"]


def test_lookback_depends_only_on_the_offsets():
    conn = _connector()
    end = {"cursor": "2026-01-01T05:00:00.000+00:00"}
    old_trigger = {"cursor": "2026-01-01T03:00:00.000+00:00", "run": "2025-12-31T00:00:00.000000Z"}
    same_trigger = {"cursor": "2026-01-01T03:00:00.000+00:00", "run": RUN}

    first = conn.get_partitions("sms_logs", WINDOW_OPTIONS, old_trigger, end)
    again = conn.get_partitions("sms_logs", WINDOW_OPTIONS, old_trigger, end)
    later = conn.get_partitions("sms_logs", WINDOW_OPTIONS, same_trigger, end)

    assert first == again, "equal offsets must give equal partitions"
    assert first[0]["since"] == "2026-01-01T02:00:00.000+00:00"
    assert later[0]["since"] == "2026-01-01T03:00:00.000+00:00"


def test_first_trigger_has_no_lookback_between_micro_batches():
    conn = _connector()
    options = {**WINDOW_OPTIONS, "windows_per_batch": "24"}

    first_end = conn.latest_offset("sms_logs", options, {})
    assert first_end["run"] == RUN
    second_start = conn.get_partitions("sms_logs", options, first_end, conn.latest_offset("sms_logs", options, first_end))

    # The first trigger started at start_timestamp + 24 h; no hour is read twice.
    assert first_end["cursor"] == "2026-01-02T00:00:00.000+00:00"
    assert second_start == []


def test_ingested_at_is_one_value_per_run_and_reaches_every_row(monkeypatch):
    records = [
        _record("m-1", "2026-01-01T00:10:00.000+0000"),
        _record("m-2", "2026-01-01T05:10:00.000+0000"),
    ]
    conn = _connector(fake=FakeInfobip(records), monkeypatch=monkeypatch)
    partitions = conn.get_partitions("sms_logs", WINDOW_OPTIONS)

    assert len(partitions) == 24
    assert {p["ingested_at"] for p in partitions} == {RUN}

    rows = [r for part in partitions for r in conn.read_partition("sms_logs", part, WINDOW_OPTIONS)]
    assert len(rows) == 2
    assert {r["_ingested_at"] for r in rows} == {RUN}


def test_stale_cursor_logs_the_lost_range(caplog):
    conn = _connector()
    stale = {"cursor": "2025-12-25T00:00:00.000+00:00", "run": "old"}

    with caplog.at_level(logging.WARNING, logger=infobip_module.__name__):
        conn.latest_offset("sms_logs", WINDOW_OPTIONS, stale)

    messages = [r.getMessage() for r in caplog.records]
    assert any("sms_logs" in m and "2025-12-25T00:00:00.000+00:00" in m
               and "2025-12-31T00:00:00.000+00:00" in m for m in messages)


def test_bad_integer_option_names_the_option():
    conn = _connector()
    with pytest.raises(ValueError, match="windows_per_batch"):
        conn.latest_offset("sms_logs", {"windows_per_batch": "many"}, {})


def test_cursor_loop_follows_next_cursor_and_returns_every_record(monkeypatch):
    records = [_record(f"m-{i}", f"2026-01-01T00:0{i}:00.000+0000") for i in range(5)]
    fake = FakeInfobip(records)
    conn = _connector(fake=fake, monkeypatch=monkeypatch)

    rows = list(
        conn._read_window(  # pylint: disable=protected-access
            "sms_logs", _parse_ts("2026-01-01T00:00:00Z"), _parse_ts("2026-01-01T00:59:59.999Z"), 2
        )
    )

    assert len(fake.calls) == 3
    assert [c.get("cursor") for c in fake.calls] == [None, "2", "4"]
    assert len({r["messageId"] for r in rows}) == 5


def test_cursor_loop_stops_when_the_cursor_repeats(monkeypatch):
    calls = []

    def stuck(url, params=None, timeout=None):
        calls.append(dict(params))
        return FakeResponse(200, {"results": [_record("m-1", "2026-01-01T00:00:00.000+0000")],
                                  "cursor": {"nextCursor": "same"}})

    conn = _connector(fake=stuck, monkeypatch=monkeypatch)
    list(
        conn._read_window(  # pylint: disable=protected-access
            "sms_logs", _parse_ts("2026-01-01T00:00:00Z"), _parse_ts("2026-01-01T00:59:59.999Z"), 10
        )
    )

    assert len(calls) == 2  # the first page, then one page that repeats the cursor


def test_retries_on_429_and_5xx_then_succeeds(monkeypatch):
    responses = [FakeResponse(429), FakeResponse(503), FakeResponse(200, {"results": []})]
    calls = []
    sleeps = []

    def fake_get(url, params=None, timeout=None):
        calls.append(url)
        return responses.pop(0)

    monkeypatch.setattr(infobip_module.time, "sleep", sleeps.append)
    conn = _connector(fake=fake_get, monkeypatch=monkeypatch)

    assert conn._get("/sms/3/logs", {}) == {"results": []}  # pylint: disable=protected-access
    assert len(calls) == 3
    assert len(sleeps) == 2
    # Jittered exponential backoff: 1 s and 2 s, each +/- 50 %.
    assert 0.5 <= sleeps[0] <= 1.5
    assert 1.0 <= sleeps[1] <= 3.0


def test_retry_after_is_capped_and_each_retry_is_logged(monkeypatch, caplog):
    responses = [
        FakeResponse(429, headers={"Retry-After": "3600"}),
        FakeResponse(200, {"results": []}),
    ]
    sleeps = []
    monkeypatch.setattr(infobip_module.time, "sleep", sleeps.append)
    conn = _connector(fake=lambda *a, **k: responses.pop(0), monkeypatch=monkeypatch)

    with caplog.at_level(logging.WARNING, logger=infobip_module.__name__):
        conn._get("/sms/3/logs", {})  # pylint: disable=protected-access

    assert sleeps == [MAX_RETRY_DELAY]
    messages = [r.getMessage() for r in caplog.records]
    assert any(f"retry 1 of {MAX_RETRIES - 1}" in m and "429" in m for m in messages)


def test_get_gives_up_after_max_retries(monkeypatch):
    calls = []

    def always_500(url, params=None, timeout=None):
        calls.append(url)
        return FakeResponse(500, text="upstream down")

    monkeypatch.setattr(infobip_module.time, "sleep", lambda _: None)
    conn = _connector(fake=always_500, monkeypatch=monkeypatch)

    with pytest.raises(RuntimeError, match="500"):
        conn._get("/sms/3/logs", {})  # pylint: disable=protected-access
    assert len(calls) == MAX_RETRIES


def test_connection_error_and_timeout_are_retried_then_named(monkeypatch, caplog):
    outcomes = [requests.exceptions.ConnectionError("reset"), requests.exceptions.Timeout("slow"),
                FakeResponse(200, {"results": []})]

    def flaky(url, params=None, timeout=None):
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(infobip_module.time, "sleep", lambda _: None)
    conn = _connector(fake=flaky, monkeypatch=monkeypatch)
    with caplog.at_level(logging.WARNING, logger=infobip_module.__name__):
        assert conn._get("/sms/3/logs", {}) == {"results": []}  # pylint: disable=protected-access
    assert sum("retry" in r.getMessage() for r in caplog.records) == 2

    def dead(url, params=None, timeout=None):
        raise requests.exceptions.Timeout("slow")

    conn = _connector(fake=dead, monkeypatch=monkeypatch)
    params = {"sentSince": "2026-01-01T00:00:00.000+0000", "sentUntil": "2026-01-01T00:59:59.999+0000"}
    with pytest.raises(RuntimeError) as excinfo:
        conn._get("/sms/3/logs", params)  # pylint: disable=protected-access
    assert "/sms/3/logs" in str(excinfo.value)
    assert "sentSince=2026-01-01T00:00:00.000+0000" in str(excinfo.value)


def test_auth_failure_gets_a_hint(monkeypatch):
    conn = _connector(fake=lambda *a, **k: FakeResponse(401, text="no"), monkeypatch=monkeypatch)
    with pytest.raises(RuntimeError, match="base_url"):
        conn._get("/sms/3/logs", {})  # pylint: disable=protected-access


def test_session_carries_the_auth_header_once():
    conn = _connector()
    assert conn._session.headers["Authorization"] == "App test-api-key"  # pylint: disable=protected-access


def test_base_url_must_be_https():
    with pytest.raises(ValueError, match="https://"):
        InfobipLakeflowConnect({"api_key": "k", "base_url": "http://api.example.com"})
    with pytest.raises(ValueError, match="https://"):
        InfobipLakeflowConnect({"api_key": "k", "base_url": "HTTP://api.example.com"})

    conn = InfobipLakeflowConnect({"api_key": "k", "base_url": "api.example.com/"})
    assert conn._base_url == "https://api.example.com"  # pylint: disable=protected-access


def test_limit_defaults_to_1000_and_is_clamped():
    assert InfobipLakeflowConnect._limit({}) == 1000  # pylint: disable=protected-access
    assert InfobipLakeflowConnect._limit({"limit": "5000"}) == 1000  # pylint: disable=protected-access
    assert InfobipLakeflowConnect._limit({"limit": "0"}) == 1  # pylint: disable=protected-access
