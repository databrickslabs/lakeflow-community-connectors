"""Focused tests of request params, retries, skips and audit-log windows."""

import pytest
import requests

from databricks.labs.community_connector.sources.launchdarkly import launchdarkly as ld
from databricks.labs.community_connector.sources.launchdarkly.launchdarkly import (
    LaunchdarklyLakeflowConnect,
)


class FakeResponse:
    def __init__(self, body=None, status=200, headers=None):
        self._body = body if body is not None else {}
        self.status_code = status
        self.headers = headers or {}
        self.text = str(self._body)

    def json(self):
        return self._body


class FakeSession:
    """Records (url, params) and replays queued responses, or routes by function."""

    def __init__(self, responder):
        self.responder = responder
        self.calls = []
        self.headers = {}

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, dict(params) if params else None))
        result = self.responder(url, params, len(self.calls) - 1)
        if isinstance(result, Exception):
            raise result
        return result


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    sleeps = []
    monkeypatch.setattr(ld.time, "sleep", sleeps.append)
    return sleeps


def make(responder):
    c = LaunchdarklyLakeflowConnect({"access_token": "synthetic"})
    c._session = FakeSession(responder)  # pylint: disable=protected-access
    return c


def test_missing_token():
    with pytest.raises(ValueError):
        LaunchdarklyLakeflowConnect({})


def test_token_sent_raw_and_base_url_override():
    c = LaunchdarklyLakeflowConnect({"access_token": "tok", "base_url": "https://x.example/"})
    assert c._session.headers["Authorization"] == "tok"  # pylint: disable=protected-access
    assert c._base_url == "https://x.example"  # pylint: disable=protected-access


def test_unsupported_table():
    c = make(lambda *a: FakeResponse())
    with pytest.raises(ValueError):
        c.read_table("nope", {}, {})


def test_list_params_and_paging():
    pages = [{"items": [{"key": "a"}, {"key": "b"}]}, {"items": []}]
    c = make(lambda u, p, i: FakeResponse(pages[i]))
    rows, off = c.read_table("projects", {}, {})
    assert [r["key"] for r in rows] == ["a", "b"]
    assert off == {}
    calls = c._session.calls  # pylint: disable=protected-access
    assert calls[0][1] == {"limit": ld.PAGE_SIZE, "offset": 0, "sort": "name"}
    assert calls[1][1]["offset"] == 2


def test_flags_two_passes_dedupe_and_filter():
    def responder(url, params, _i):
        if url.endswith("/projects"):
            return FakeResponse({"items": [{"key": "p"}] if params["offset"] == 0 else []})
        if params.get("filter") == "state:archived":
            items = [{"key": "f1"}, {"key": "f2"}] if params["offset"] == 0 else []
        else:
            items = [{"key": "f1", "variations": [{"value": True}]}] if params["offset"] == 0 else []
        return FakeResponse({"items": items})

    c = make(responder)
    rows, _ = c.read_table("flags", {}, {})
    rows = list(rows)
    assert [r["key"] for r in rows] == ["f1", "f2"]
    assert all(r["project_key"] == "p" for r in rows)
    assert rows[0]["variations"][0]["value"] == "true"
    filters = [p.get("filter") for u, p in c._session.calls if "/flags/p" in u]  # pylint: disable=protected-access
    assert "state:archived" in filters and None in filters
    sorts = {p["sort"] for u, p in c._session.calls if "/flags/p" in u}  # pylint: disable=protected-access
    assert sorts == {"creationDate"}


@pytest.mark.parametrize("status", [403, 404])
def test_environments_skip_inaccessible_project(status):
    def responder(url, params, _i):
        if url.endswith("/projects"):
            items = [{"key": "bad"}, {"key": "ok"}] if params["offset"] == 0 else []
            return FakeResponse({"items": items})
        if "/projects/bad/" in url:
            return FakeResponse({}, status=status)
        items = [{"key": "prod", "apiKey": "secret", "approvalSettings": {"a": 1}}]
        return FakeResponse({"items": items if params["offset"] == 0 else []})

    c = make(responder)
    rows, _ = c.read_table("environments", {}, {})
    rows = list(rows)
    assert len(rows) == 1
    assert rows[0]["project_key"] == "ok"
    assert "apiKey" not in rows[0]
    assert rows[0]["approvalSettings"] == '{"a": 1}'


def test_flags_skip_inaccessible_project():
    def responder(url, params, _i):
        if url.endswith("/projects"):
            return FakeResponse({"items": [{"key": "bad"}] if params["offset"] == 0 else []})
        return FakeResponse({}, status=403)

    c = make(responder)
    rows, _ = c.read_table("flags", {}, {})
    assert not list(rows)


def test_non_skippable_error_raises():
    c = make(lambda *a: FakeResponse({}, status=401))
    rows, _ = c.read_table("members", {}, {})
    with pytest.raises(ld.LaunchDarklyAPIError) as e:
        list(rows)
    assert e.value.status_code == 401


def test_retry_on_429_uses_retry_after(no_sleep):
    seq = [FakeResponse({}, 429, {"Retry-After": "7"}), FakeResponse({"items": []})]
    c = make(lambda u, p, i: seq[i])
    assert not list(c.read_table("members", {}, {})[0])
    assert no_sleep == [7.0]


def test_retry_on_5xx_and_connection_error(no_sleep):
    seq = [requests.ConnectionError("boom"), FakeResponse({}, 503), FakeResponse({"items": []})]
    c = make(lambda u, p, i: seq[i])
    assert not list(c.read_table("members", {}, {})[0])
    assert len(no_sleep) == 2


def test_retries_exhausted():
    c = make(lambda *a: FakeResponse({}, 500))
    with pytest.raises(ld.LaunchDarklyAPIError):
        list(c.read_table("members", {}, {})[0])
    assert len(c._session.calls) == ld.MAX_RETRIES + 1  # pylint: disable=protected-access


def test_connection_error_exhausted():
    c = make(lambda *a: requests.Timeout("t"))
    with pytest.raises(RuntimeError):
        list(c.read_table("members", {}, {})[0])


def item(i, date):
    return {"_id": str(i), "date": date}


def audit_connector(items, init=10**13):
    c = make(lambda *a: FakeResponse({"items": items}))
    c._init_ts = init  # pylint: disable=protected-access
    return c


def test_audit_first_read_params_and_cap():
    c = make(lambda *a: None)
    init = c._init_ts  # pylint: disable=protected-access
    c._session.responder = lambda *a: FakeResponse(  # pylint: disable=protected-access
        {"items": [item(1, init - 5), item(2, init + 10)]}
    )
    rows, off = c.read_table("audit_log", {}, {})
    rows = list(rows)
    assert [r["_id"] for r in rows] == ["1"]  # record past the init cap is dropped
    assert off == {"cursor": init, "tail_ids": ["1"]}
    tail_params, window_params = (call[1] for call in c._session.calls)  # pylint: disable=protected-access
    assert window_params == {"limit": ld.AUDIT_PAGE_SIZE, "before": init + 1}
    assert tail_params == {**window_params, "after": init - ld.AUDIT_LOOKBACK_MS}


def test_audit_window_seconds_lookback_and_bounds():
    cursor = 100_000
    c = audit_connector([item(1, cursor - 30_000), item(2, cursor + 2000), item(3, cursor + 60_000)])
    rows, off = c.read_table("audit_log", {"cursor": cursor}, {"window_seconds": "60"})
    rows = list(rows)
    assert off["cursor"] == cursor + 60_000
    params = c._session.calls[1][1]  # pylint: disable=protected-access
    assert params["after"] == cursor - ld.AUDIT_LOOKBACK_MS
    assert params["before"] == cursor + 60_001
    # the entry inside the lookback is not seen before, so it is emitted as late-committed
    assert [r["_id"] for r in rows] == ["1", "2", "3"]


def test_audit_lookback_skips_already_emitted_ids_and_carries_tail():
    cursor = 100_000
    c = audit_connector([item("seen", cursor - 10), item("late", cursor - 5), item("new", cursor + 5)])
    start = {"cursor": cursor, "tail_ids": ["seen"]}
    rows, off = c.read_table("audit_log", start, {"window_seconds": "60"})
    assert [r["_id"] for r in rows] == ["late", "new"]
    # tail of the new offset = every fetched id in the last lookback span before window_end
    assert off == {"cursor": cursor + 60_000, "tail_ids": ["new"]}
    c2 = audit_connector([item("seen", cursor - 10), item("new", cursor + 5)])
    _, off2 = c2.read_table("audit_log", start, {"window_seconds": "1"})
    assert off2["tail_ids"] == ["seen", "new"]


def test_audit_start_timestamp_has_no_lookback_below_start():
    c = audit_connector([])
    list(c.read_table("audit_log", {}, {"start_timestamp": "1970-01-01T00:00:10Z"})[0])
    assert c._session.calls[1][1]["after"] == 9999  # pylint: disable=protected-access
    c2 = audit_connector([])
    list(c2.read_table("audit_log", {}, {"start_timestamp": "5000"})[0])
    assert c2._session.calls[1][1]["after"] == 4999  # pylint: disable=protected-access


def test_audit_bad_options():
    c = audit_connector([])
    for bad in ({"window_seconds": "0"}, {"start_timestamp": "garbage"}, {"max_records_per_batch": "0"}):
        with pytest.raises(ValueError):
            c.read_table("audit_log", {}, bad)


def test_audit_caught_up_returns_same_offset():
    c = audit_connector([], init=1000)
    start = {"cursor": 1005, "tail_ids": ["x"]}
    rows, off = c.read_table("audit_log", start, {})
    assert not list(rows) and off == start
    assert not c._session.calls  # pylint: disable=protected-access


def test_audit_follows_next_link():
    page1 = {"items": [item(1, 1)], "_links": {"next": {"href": "/api/v2/auditlog?after=1&offset=1"}}}
    page2 = {"items": [item(2, 2)]}
    c = make(lambda u, p, i: FakeResponse(page2 if u.endswith("offset=1") else page1))
    c._init_ts = 10**13  # pylint: disable=protected-access
    rows = list(c.read_table("audit_log", {"cursor": 0}, {})[0])
    assert [r["date"] for r in rows] == [1, 2]
    next_calls = [call for call in c._session.calls if call[0].endswith("offset=1")]  # pylint: disable=protected-access
    assert next_calls and all(params is None for _, params in next_calls)


def test_audit_max_records_shrinks_then_grows_window_without_dropping_rows():
    cursor = 1_000_000
    opts = {"window_seconds": "100", "max_records_per_batch": "2"}
    items = [item(i, cursor + 1000 * (i + 1)) for i in range(6)]
    c = audit_connector(items)
    # six rows over the cap of 2: all are returned, and the next window is halved
    rows, off = c.read_table("audit_log", {"cursor": cursor}, opts)
    assert len(list(rows)) == 6 and off["cursor"] == cursor + 100_000
    c._session.calls.clear()  # pylint: disable=protected-access
    c._session.responder = lambda *a: FakeResponse({"items": []})  # pylint: disable=protected-access
    rows, off2 = c.read_table("audit_log", {"cursor": cursor}, opts)
    assert not list(rows) and off2["cursor"] == cursor + 50_000
    assert c._session.calls[1][1]["before"] == cursor + 50_001  # pylint: disable=protected-access
    # an empty batch is under half the cap, so the window doubles again
    rows, off3 = c.read_table("audit_log", {"cursor": cursor}, opts)
    assert not list(rows) and off3["cursor"] == cursor + 100_000


def test_audit_window_is_streamed_not_buffered():
    pages = [
        {"items": [item(1, 5)], "_links": {"next": {"href": "/api/v2/auditlog?offset=1"}}},
        {"items": [item(2, 6)]},
    ]
    c = make(lambda u, p, i: FakeResponse(pages[1] if u.endswith("offset=1") else pages[0]))
    c._init_ts = 10**13  # pylint: disable=protected-access
    rows, _ = c.read_table("audit_log", {"cursor": 0}, {})
    calls_before = len(c._session.calls)  # pylint: disable=protected-access
    assert next(rows)["_id"] == "1"
    # only the first page of the window was fetched when the first row is yielded
    assert len(c._session.calls) == calls_before + 1  # pylint: disable=protected-access
