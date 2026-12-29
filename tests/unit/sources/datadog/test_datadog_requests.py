"""Focused tests: params sent per table option, pagination, and retry branches."""

import pytest
import requests

from databricks.labs.community_connector.sources.datadog import datadog as mod
from databricks.labs.community_connector.sources.datadog.datadog import DatadogLakeflowConnect
from databricks.labs.community_connector.sources.datadog.datadog_schemas import TABLE_REQUESTS

OPTS = {"api_key": "k", "app_key": "a"}


class FakeResponse:
    def __init__(self, status=200, body=None, headers=None):
        self.status_code = status
        self._body = body
        self.headers = headers or {}
        self.text = "err"

    def json(self):
        return self._body


@pytest.fixture
def calls(monkeypatch):
    log = []
    queue = []

    def fake_get(url, headers=None, params=None, timeout=None):
        log.append({"url": url, "params": dict(params), "headers": headers})
        item = queue.pop(0) if queue else FakeResponse(body=[])
        if isinstance(item, Exception):
            raise item
        return item

    monkeypatch.setattr(mod.requests, "get", fake_get)
    monkeypatch.setattr(mod.time, "sleep", lambda s: log.append({"sleep": s}))
    log_obj = type("C", (), {"log": log, "queue": queue})
    return log_obj


def _body(table, records):
    key = TABLE_REQUESTS[table]["records_key"]
    return records if key is None else {key: records}


@pytest.mark.parametrize(
    "table,opt,api_name",
    [
        (t, o, a)
        for t, cfg in TABLE_REQUESTS.items()
        for o, a in cfg["options"].items()
    ],
)
def test_option_forwarded_as_query_param(calls, table, opt, api_name):
    conn = DatadogLakeflowConnect(OPTS)
    calls.queue.append(FakeResponse(body=_body(table, [])))
    list(conn.read_table(table, {}, {opt: "v"})[0])
    req = calls.log[0]
    assert req["params"][api_name] == "v"
    assert req["headers"]["DD-API-KEY"] == "k"
    assert req["headers"]["DD-APPLICATION-KEY"] == "a"
    assert req["url"].endswith(TABLE_REQUESTS[table]["path"])


def test_unset_option_not_sent(calls):
    conn = DatadogLakeflowConnect(OPTS)
    list(conn.read_table("monitors", {}, {"name": ""})[0])
    assert "name" not in calls.log[0]["params"]


def test_pagination_page_mode(calls, monkeypatch):
    monkeypatch.setitem(TABLE_REQUESTS["monitors"], "page_size", 2)
    calls.queue += [
        FakeResponse(body=[{"id": 1}, {"id": 2}]),
        FakeResponse(body=[{"id": 3}]),
    ]
    rows, _ = DatadogLakeflowConnect(OPTS).read_table("monitors", {}, {})
    assert [r["id"] for r in rows] == [1, 2, 3]
    assert [c["params"]["page"] for c in calls.log] == [0, 1]
    assert all(c["params"]["page_size"] == 2 for c in calls.log)


def test_pagination_offset_mode(calls, monkeypatch):
    monkeypatch.setitem(TABLE_REQUESTS["dashboards"], "page_size", 2)
    calls.queue += [
        FakeResponse(body={"dashboards": [{"id": "a"}, {"id": "b"}]}),
        FakeResponse(body={"dashboards": [{"id": "c"}]}),
    ]
    rows, _ = DatadogLakeflowConnect(OPTS).read_table("dashboards", {}, {})
    assert [r["id"] for r in rows] == ["a", "b", "c"]
    assert [c["params"]["start"] for c in calls.log] == [0, 2]


def test_retry_on_429_then_success(calls):
    calls.queue += [
        FakeResponse(429, headers={"Retry-After": "3"}),
        FakeResponse(body=[{"id": 1}]),
    ]
    rows, _ = DatadogLakeflowConnect(OPTS).read_table("monitors", {}, {})
    assert [r["id"] for r in rows] == [1]
    assert {"sleep": 3.0} in calls.log
    assert len([c for c in calls.log if "url" in c]) == 2


def test_retry_on_connection_error_then_success(calls):
    calls.queue += [requests.ConnectionError("boom"), FakeResponse(body=[{"id": 1}])]
    rows, _ = DatadogLakeflowConnect(OPTS).read_table("monitors", {}, {})
    assert len(list(rows)) == 1
    assert any("sleep" in c for c in calls.log)


def test_retries_exhausted_raises(calls):
    calls.queue += [FakeResponse(503) for _ in range(mod.MAX_RETRIES)]
    with pytest.raises(RuntimeError, match="after 5 attempts"):
        DatadogLakeflowConnect(OPTS).read_table("monitors", {}, {})
    assert len([c for c in calls.log if "url" in c]) == mod.MAX_RETRIES


def test_connection_error_exhausted_raises(calls):
    calls.queue += [requests.Timeout("t") for _ in range(mod.MAX_RETRIES)]
    with pytest.raises(RuntimeError, match="failed after"):
        DatadogLakeflowConnect(OPTS).read_table("monitors", {}, {})


def test_client_error_not_retried(calls):
    calls.queue += [FakeResponse(403), FakeResponse(body=[])]
    with pytest.raises(RuntimeError, match="HTTP 403"):
        DatadogLakeflowConnect(OPTS).read_table("monitors", {}, {})
    assert len(calls.log) == 1


def test_json_fields_serialised(calls):
    calls.queue.append(FakeResponse(body=[{"id": 1, "options": {"a": 1}, "state": None}]))
    rows, _ = DatadogLakeflowConnect(OPTS).read_table("monitors", {}, {})
    row = list(rows)[0]
    assert row["options"] == '{"a": 1}'
    assert row["state"] is None


def test_missing_keys_and_bad_site_and_table():
    with pytest.raises(ValueError):
        DatadogLakeflowConnect({"api_key": "k"})
    with pytest.raises(ValueError):
        DatadogLakeflowConnect({**OPTS, "site": "evil.com/x"})
    with pytest.raises(ValueError):
        DatadogLakeflowConnect(OPTS).get_table_schema("nope", {})
