"""Focused tests for request params, pagination and retry branches."""

import pytest
import requests

from databricks.labs.community_connector.sources.digitalocean import digitalocean as mod
from databricks.labs.community_connector.sources.digitalocean.digitalocean import (
    DigitaloceanLakeflowConnect,
)


class FakeResp:
    def __init__(self, status=200, body=None, headers=None):
        self.status_code = status
        self._body = body or {}
        self.headers = headers or {}
        self.text = str(self._body)

    def json(self):
        return self._body


@pytest.fixture
def conn(monkeypatch):
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    return DigitaloceanLakeflowConnect({"api_token": "fake"})


def _install(monkeypatch, responses):
    calls = []

    def fake_get(url, headers=None, params=None, timeout=None):
        calls.append({"url": url, "params": dict(params), "headers": headers, "timeout": timeout})
        r = responses.pop(0)
        if isinstance(r, Exception):
            raise r
        return r

    monkeypatch.setattr(mod.requests, "get", fake_get)
    return calls


def test_requires_token():
    with pytest.raises(ValueError):
        DigitaloceanLakeflowConnect({})


def test_pagination_sends_page_and_per_page(conn, monkeypatch):
    nxt = {"links": {"pages": {"next": "https://x?page=2"}}}
    calls = _install(monkeypatch, [
        FakeResp(200, {"droplets": [{"id": 1}], **nxt}),
        FakeResp(200, {"droplets": [{"id": 2}], "links": {}}),
    ])
    rows, offset = conn.read_table("droplets", {}, {})
    assert list(rows) == [{"id": 1}, {"id": 2}]
    assert offset == {}
    assert [c["params"] for c in calls] == [
        {"page": 1, "per_page": mod.PER_PAGE},
        {"page": 2, "per_page": mod.PER_PAGE},
    ]
    assert calls[0]["url"].endswith("/v2/droplets")
    assert calls[0]["headers"]["Authorization"] == "Bearer fake"


def test_retry_on_429_then_success(conn, monkeypatch):
    calls = _install(monkeypatch, [
        FakeResp(429, headers={"Retry-After": "1"}),
        FakeResp(503),
        FakeResp(200, {"volumes": [{"id": "a"}]}),
    ])
    rows, _ = conn.read_table("volumes", {}, {})
    assert list(rows) == [{"id": "a"}]
    assert len(calls) == 3


def test_retry_on_connection_error_then_success(conn, monkeypatch):
    calls = _install(monkeypatch, [
        requests.ConnectionError("boom"),
        FakeResp(200, {"domains": [{"name": "a.com"}]}),
    ])
    rows, _ = conn.read_table("domains", {}, {})
    assert list(rows) == [{"name": "a.com"}]
    assert len(calls) == 2


def test_connection_error_exhausts_retries(conn, monkeypatch):
    calls = _install(monkeypatch, [requests.Timeout("t")] * (mod.MAX_RETRIES + 1))
    with pytest.raises(RuntimeError):
        conn.read_table("domains", {}, {})
    assert len(calls) == mod.MAX_RETRIES + 1


def test_non_transient_error_not_retried(conn, monkeypatch):
    calls = _install(monkeypatch, [FakeResp(401, {"message": "no"})])
    with pytest.raises(RuntimeError, match="401"):
        conn.read_table("projects", {}, {})
    assert len(calls) == 1


def test_transient_error_exhausts_retries(conn, monkeypatch):
    calls = _install(monkeypatch, [FakeResp(500)] * (mod.MAX_RETRIES + 1))
    with pytest.raises(RuntimeError, match="500"):
        conn.read_table("projects", {}, {})
    assert len(calls) == mod.MAX_RETRIES + 1


def test_backoff_branches(monkeypatch):
    backoff = mod.DigitaloceanLakeflowConnect._backoff
    assert backoff(0, {"Retry-After": "5"}) == 5.0
    assert backoff(0, {"Retry-After": "999"}) == mod.MAX_BACKOFF
    assert 0 < backoff(2, {"Retry-After": "bad"}) <= 4.0
    assert 0 < backoff(2, {}) <= 4.0
    monkeypatch.setattr(mod.time, "time", lambda: 1000.0)
    assert backoff(0, {"ratelimit-reset": "1030"}) == 30.0
    assert backoff(0, {"ratelimit-reset": "900"}) == 0.0
    assert backoff(0, {"ratelimit-reset": "9999"}) == mod.MAX_BACKOFF
    assert backoff(0, {"Retry-After": "2", "ratelimit-reset": "1030"}) == 2.0
    assert 0 < backoff(2, {"ratelimit-reset": "bad"}) <= 4.0


def test_429_sleeps_until_ratelimit_reset(monkeypatch):
    sleeps = []
    monkeypatch.setattr(mod.time, "sleep", sleeps.append)
    monkeypatch.setattr(mod.time, "time", lambda: 1000.0)
    conn = DigitaloceanLakeflowConnect({"api_token": "fake"})
    _install(monkeypatch, [
        FakeResp(429, headers={"ratelimit-reset": "1040"}),
        FakeResp(200, {"volumes": []}),
    ])
    list(conn.read_table("volumes", {}, {})[0])
    assert sleeps == [40.0]


def test_unsupported_table(conn):
    with pytest.raises(ValueError):
        conn.read_table("nope", {}, {})
