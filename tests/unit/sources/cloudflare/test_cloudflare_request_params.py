"""Focused tests of the Cloudflare connector's request params and guard branches.

A recording fake session captures every (url, params) the connector sends.
"""

from datetime import datetime, timedelta, timezone

import pytest

from databricks.labs.community_connector.sources.cloudflare import cloudflare as cf
from databricks.labs.community_connector.sources.cloudflare.cloudflare import (
    CloudflareLakeflowConnect,
)


class _Resp:
    def __init__(self, status=200, body=None, headers=None):
        self.status_code = status
        self._body = body if body is not None else {"success": True, "result": []}
        self.headers = headers or {}
        self.text = str(self._body)

    def json(self):
        return self._body


class _FakeSession:
    """Serves queued responses per path suffix; records all calls."""

    def __init__(self, routes):
        self.routes = routes  # path -> list of _Resp (last one repeats)
        self.calls = []
        self.headers = {}

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, dict(params or {}), timeout))
        for path, queue in self.routes.items():
            if url.endswith(path):
                item = queue.pop(0) if len(queue) > 1 else queue[0]
                if isinstance(item, Exception):
                    raise item
                if callable(item):
                    return item(params or {})
                return item
        return _Resp()


def _ok(records):
    return _Resp(body={"success": True, "result": records})


def _one_account(params):
    return _ok([{"id": "acc"}]) if params["page"] == 1 else _ok([])


def _make(routes):
    c = CloudflareLakeflowConnect({"api_token": "t"})
    c._session = _FakeSession(routes)
    return c


def test_missing_token_rejected():
    with pytest.raises(ValueError):
        CloudflareLakeflowConnect({})


def test_accounts_pagination_params():
    c = _make({"/accounts": [_ok([{"id": "a1"}]), _ok([])]})
    rows = list(c.read_table("accounts", {}, {})[0])
    assert [r["id"] for r in rows] == ["a1"]
    pages = [p["page"] for _, p, _ in c._session.calls]
    assert pages == [1, 2]
    assert all("per_page" in p for _, p, _ in c._session.calls)
    assert all(t for _, _, t in c._session.calls)  # timeout always set


def test_audit_logs_window_params_and_cap():
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    c = _make(
        {
            "/accounts": [_ok([{"id": "acc"}]), _ok([])],
            "/accounts/acc/audit_logs": [
                _ok([{"id": "e1", "when": "2024-01-01T00:30:00Z"}]),
                _ok([]),
            ],
        }
    )
    c._init_ts = start + timedelta(hours=2)
    opts = {"start_date": "2024-01-01T00:00:00Z", "window_seconds": "3600"}
    rows, offset = c.read_table("audit_logs", {}, opts)
    rows = list(rows)
    assert [r["id"] for r in rows] == ["e1"]
    assert rows[0]["account_id"] == "acc"
    audit = [p for u, p, _ in c._session.calls if u.endswith("/audit_logs")]
    assert audit[0]["direction"] == "asc"
    assert "since" in audit[0] and "before" in audit[0]
    # never queries beyond the init-time snapshot
    assert offset["cursor"].startswith("2024-01-01T02:00:00")
    assert all(p["before"] <= "2024-01-01T02:00:00Z" for p in audit)


def test_audit_logs_max_records_stops_on_window_boundary():
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    ev = {"id": "e", "when": "2024-01-01T00:10:00Z"}
    c = _make(
        {
            "/accounts": [_ok([{"id": "acc"}]), _ok([])],
            "/accounts/acc/audit_logs": [_ok([ev]), _ok([])],
        }
    )
    c._init_ts = start + timedelta(days=10)
    opts = {
        "start_date": "2024-01-01T00:00:00Z",
        "window_seconds": "3600",
        "max_records_per_batch": "1",
    }
    rows, offset = c.read_table("audit_logs", {}, opts)
    assert len(list(rows)) == 1
    assert offset["cursor"].startswith("2024-01-01T01:00:00")


def test_audit_logs_offset_cursor_overrides_start_date():
    c = _make({"/accounts": [_ok([])]})
    start = c._audit_start_cursor({"cursor": "2024-03-01T00:00:00Z"}, {"start_date": "2020-01-01"})
    assert start.year == 2024 and start.month == 3


def test_retry_on_429_then_success(monkeypatch):
    monkeypatch.setattr(cf.time, "sleep", lambda s: None)
    c = _make({"/zones": [_Resp(429, headers={"Retry-After": "1"}), _ok([{"id": "z"}]), _ok([])]})
    rows = list(c.read_table("zones", {}, {})[0])
    assert [r["id"] for r in rows] == ["z"]
    assert len(c._session.calls) >= 3


def test_persistent_5xx_raises(monkeypatch):
    monkeypatch.setattr(cf.time, "sleep", lambda s: None)
    c = _make({"/zones": [_Resp(503)]})
    with pytest.raises(RuntimeError):
        list(c.read_table("zones", {}, {})[0])
    assert len(c._session.calls) == cf.MAX_ATTEMPTS


def test_non_200_and_success_false_raise():
    c = _make({"/zones": [_Resp(403)]})
    with pytest.raises(RuntimeError, match="403"):
        list(c.read_table("zones", {}, {})[0])
    c = _make({"/zones": [_Resp(200, body={"success": False, "errors": [{"code": 1}]})]})
    with pytest.raises(RuntimeError, match="failure"):
        list(c.read_table("zones", {}, {})[0])


def test_unknown_table_rejected():
    c = _make({})
    with pytest.raises(ValueError):
        c.read_table("nope", {}, {})


def _audit_calls(c):
    return [p for u, p, _ in c._session.calls if u.endswith("/audit_logs")]


def test_audit_logs_cursor_at_or_past_init_returns_start_offset():
    c = _make({})
    c._init_ts = datetime(2024, 1, 1, tzinfo=timezone.utc)
    offset = {"cursor": "2024-01-01T01:00:00+01:00"}  # == init_ts, other offset format
    rows, end = c.read_table("audit_logs", offset, {})
    assert list(rows) == []
    assert end is offset
    assert c._session.calls == []


def test_audit_logs_trims_rows_outside_window_and_widens_since():
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    c = _make(
        {
            "/accounts": [_one_account],
            "/accounts/acc/audit_logs": [
                _ok(
                    [
                        {"id": "early", "when": "2023-12-31T23:59:59.500Z"},
                        {"id": "in", "when": "2024-01-01T01:00:00+01:00"},
                        {"id": "late", "when": "2024-01-01T01:00:00Z"},
                    ]
                ),
                _ok([]),
            ],
        }
    )
    c._init_ts = start + timedelta(hours=1)
    opts = {"start_date": "2024-01-01T00:00:00Z", "window_seconds": "3600"}
    rows, _ = c.read_table("audit_logs", {}, opts)
    assert [r["id"] for r in rows] == ["in"]
    first = _audit_calls(c)[0]
    assert first["since"] == "2023-12-31T23:59:59.000000Z"
    assert first["before"] == "2024-01-01T01:00:00.000000Z"


def test_audit_logs_auto_discovers_oldest_event():
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    c = _make(
        {
            "/accounts": [_one_account],
            "/accounts/acc/audit_logs": [
                _ok([{"id": "old", "when": "2024-01-01T00:10:00Z"}]),
                _ok([{"id": "old", "when": "2024-01-01T00:10:00Z"}]),
                _ok([]),
            ],
        }
    )
    c._init_ts = start + timedelta(hours=1)
    rows, offset = c.read_table("audit_logs", {}, {"window_seconds": "3600"})
    probe = _audit_calls(c)[0]
    assert (probe["page"], probe["per_page"], probe["direction"]) == (1, 1, "asc")
    assert "since" not in probe
    assert _audit_calls(c)[1]["since"] == "2024-01-01T00:09:59.000000Z"
    assert [r["id"] for r in rows] == ["old"]
    assert offset["cursor"].startswith("2024-01-01T01:00:00")


def test_audit_logs_no_events_returns_start_offset():
    c = _make({"/accounts": [_one_account], "/accounts/acc/audit_logs": [_ok([])]})
    rows, offset = c.read_table("audit_logs", {}, {})
    assert list(rows) == []
    assert offset == {}


def test_audit_logs_lookback_applies_once_per_call():
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    c = _make({"/accounts": [_one_account], "/accounts/acc/audit_logs": [_ok([])]})
    c._init_ts = start + timedelta(hours=3)
    opts = {"window_seconds": "3600", "lookback_seconds": "600"}
    _, offset = c.read_table("audit_logs", {"cursor": "2024-01-01T00:00:00Z"}, opts)
    sinces = [p["since"] for p in _audit_calls(c)]
    assert sinces[0] == "2023-12-31T23:49:59.000000Z"  # cursor - 600s - 1s margin
    assert sinces[1] == "2024-01-01T00:59:59.000000Z"  # later windows: no lookback
    assert offset["cursor"].startswith("2024-01-01T03:00:00")


def test_audit_logs_reads_bounded_windows_per_call(monkeypatch):
    monkeypatch.setattr(cf, "MAX_WINDOWS_PER_BATCH", 2)
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    c = _make({"/accounts": [_one_account], "/accounts/acc/audit_logs": [_ok([])]})
    c._init_ts = start + timedelta(days=10)
    _, offset = c.read_table(
        "audit_logs", {"cursor": "2024-01-01T00:00:00Z"}, {"window_seconds": "86400"}
    )
    assert len(_audit_calls(c)) == 2
    assert offset["cursor"].startswith("2024-01-03T00:00:00")


@pytest.mark.parametrize(
    "option,value",
    [
        ("window_seconds", "0"),
        ("window_seconds", "abc"),
        ("max_records_per_batch", "-1"),
        ("lookback_seconds", "-5"),
        ("lookback_seconds", "x"),
        ("start_date", "not-a-date"),
    ],
)
def test_audit_logs_invalid_options_rejected(option, value):
    c = _make({"/accounts": [_one_account]})
    with pytest.raises(ValueError, match=option):
        c.read_table("audit_logs", {}, {option: value})


def test_invalid_timestamp_message():
    with pytest.raises(ValueError, match="Invalid timestamp"):
        cf._parse_ts("nope")


def test_connection_error_and_timeout_are_retried(monkeypatch):
    sleeps = []
    monkeypatch.setattr(cf.time, "sleep", sleeps.append)
    c = _make(
        {
            "/zones": [
                cf.requests.exceptions.ConnectionError("boom"),
                cf.requests.exceptions.Timeout("slow"),
                _ok([{"id": "z"}]),
                _ok([]),
            ]
        }
    )
    rows = list(c.read_table("zones", {}, {})[0])
    assert [r["id"] for r in rows] == ["z"]
    assert len(sleeps) == 2


def test_persistent_connection_error_raises_chained(monkeypatch):
    monkeypatch.setattr(cf.time, "sleep", lambda s: None)
    err = cf.requests.exceptions.ConnectionError("boom")
    c = _make({"/zones": [err]})
    with pytest.raises(RuntimeError) as exc:
        list(c.read_table("zones", {}, {})[0])
    assert exc.value.__cause__ is err
    assert len(c._session.calls) == cf.MAX_ATTEMPTS


def test_retry_after_numeric_is_honored_and_non_numeric_falls_back(monkeypatch):
    sleeps = []
    monkeypatch.setattr(cf.time, "sleep", sleeps.append)
    c = _make(
        {
            "/zones": [
                _Resp(429, headers={"Retry-After": "7"}),
                _Resp(503, headers={"Retry-After": "soon"}),
                _ok([]),
            ]
        }
    )
    list(c.read_table("zones", {}, {})[0])
    assert sleeps[0] == 7.0
    assert 0.5 * 2 <= sleeps[1] <= 2.0  # attempt 2 backoff with jitter


def test_429_exhaustion_raises(monkeypatch):
    monkeypatch.setattr(cf.time, "sleep", lambda s: None)
    c = _make({"/zones": [_Resp(429)]})
    with pytest.raises(RuntimeError, match="429"):
        list(c.read_table("zones", {}, {})[0])
    assert len(c._session.calls) == cf.MAX_ATTEMPTS
