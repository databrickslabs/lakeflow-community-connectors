"""HTTP-layer behaviour (retry, token refresh, duplicate reports, pagination) with stubs."""

import gzip
import json
from datetime import date
from types import SimpleNamespace

import pytest
import requests

from databricks.labs.community_connector.sources.amazon_ads import amazon_ads
from databricks.labs.community_connector.sources.amazon_ads.amazon_ads import (
    AmazonAdsLakeflowConnect,
)

UUID = "123e4567-e89b-12d3-a456-426614174000"


def response(status=200, payload=None, text="", headers=None, content=b""):
    return SimpleNamespace(
        status_code=status,
        json=lambda: payload,
        text=text,
        headers=headers or {},
        content=content,
    )


@pytest.fixture
def connector(monkeypatch):
    conn = AmazonAdsLakeflowConnect({"client_id": "id"})
    conn._access_token = "token"
    conn._token_expiry = float("inf")
    sleeps = []
    monkeypatch.setattr(amazon_ads.time, "sleep", sleeps.append)
    conn.sleeps = sleeps
    return conn


def stub_requests(monkeypatch, responses):
    calls = []

    def send(method, url, **kwargs):
        calls.append((method, url, kwargs))
        item = responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    monkeypatch.setattr(amazon_ads.requests, "request", send)
    return calls


def test_401_refreshes_token_once_and_retries(connector, monkeypatch):
    calls = stub_requests(monkeypatch, [response(401), response(200, {"ok": 1})])
    monkeypatch.setattr(
        amazon_ads.requests,
        "post",
        lambda *a, **k: response(200, {"access_token": "new", "expires_in": 3600}),
    )
    assert connector._request("GET", "/v2/profiles").json() == {"ok": 1}
    assert [c[2]["headers"]["Authorization"] for c in calls] == ["Bearer token", "Bearer new"]


def test_429_honours_retry_after_then_succeeds(connector, monkeypatch):
    stub_requests(
        monkeypatch, [response(429, headers={"Retry-After": "7"}), response(200, {"ok": 1})]
    )
    assert connector._request("GET", "/v2/profiles").status_code == 200
    assert connector.sleeps == [7.0]


def test_retry_after_is_capped(connector, monkeypatch):
    stub_requests(
        monkeypatch, [response(429, headers={"Retry-After": "99999"}), response(200, {})]
    )
    connector._request("GET", "/v2/profiles")
    assert connector.sleeps == [900]


def test_persistent_5xx_raises_after_max_retries(connector, monkeypatch):
    calls = stub_requests(monkeypatch, [response(503, text="down") for _ in range(5)])
    with pytest.raises(RuntimeError, match="503"):
        connector._request("GET", "/v2/profiles")
    assert len(calls) == amazon_ads.MAX_RETRIES


def test_connection_error_is_retried(connector, monkeypatch):
    stub_requests(monkeypatch, [requests.ConnectionError("reset"), response(200, {})])
    assert connector._request("GET", "/v2/profiles").status_code == 200
    assert connector.sleeps == [1]


def test_download_retries_on_5xx_and_connection_error(connector, monkeypatch):
    rows = [{"a": 1}]
    results = [
        requests.ConnectionError("reset"),
        response(502),
        response(200, content=gzip.compress(json.dumps(rows).encode())),
    ]

    def get(url, **kwargs):
        item = results.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    monkeypatch.setattr(amazon_ads.requests, "get", get)
    assert connector._download_report("https://example.invalid/r") == rows


def test_token_refresh_retries_on_5xx(monkeypatch):
    conn = AmazonAdsLakeflowConnect({})
    monkeypatch.setattr(amazon_ads.time, "sleep", lambda _s: None)
    results = [response(500), response(200, {"access_token": "t", "expires_in": 3600})]
    monkeypatch.setattr(amazon_ads.requests, "post", lambda *a, **k: results.pop(0))
    assert conn._refresh_access_token() == "t"


def test_duplicate_report_425_uses_existing_report_id(connector, monkeypatch):
    stub_requests(
        monkeypatch,
        [response(425, text=f"The Request is a duplicate of : {UUID}")],
    )
    assert connector._create_report(1, date(2026, 12, 1), date(2026, 12, 2)) == UUID


def test_duplicate_report_425_without_id_raises(connector, monkeypatch):
    stub_requests(monkeypatch, [response(425, text="The Request is a duplicate")])
    with pytest.raises(RuntimeError, match="without report id"):
        connector._create_report(1, date(2026, 12, 1), date(2026, 12, 2))


def test_list_table_follows_next_token(connector, monkeypatch):
    monkeypatch.setattr(connector, "_fetch_profiles", lambda _o: [{"profileId": 7}])
    calls = stub_requests(
        monkeypatch,
        [
            response(200, {"campaigns": [{"campaignId": "a"}], "nextToken": "page2"}),
            response(200, {"campaigns": [{"campaignId": "b"}], "nextToken": None}),
        ],
    )
    rows, _ = connector.read_table("sp_campaigns", {}, {})
    assert list(rows) == [
        {"campaignId": "a", "profileId": 7},
        {"campaignId": "b", "profileId": 7},
    ]
    bodies = [json.loads(call[2]["data"]) for call in calls]
    assert "nextToken" not in bodies[0]
    assert bodies[1]["nextToken"] == "page2"
