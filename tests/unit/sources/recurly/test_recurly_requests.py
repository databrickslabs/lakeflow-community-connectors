"""Focused tests of the Recurly connector's request params, paging, retries and guards.

The fake ``requests.get`` records every call's url and params so the tests can
assert what actually reaches the wire.
"""

import pytest

from databricks.labs.community_connector.sources.recurly import recurly as mod
from databricks.labs.community_connector.sources.recurly.recurly import RecurlyLakeflowConnect


class _Resp:
    def __init__(self, status=200, body=None, headers=None):
        self.status_code = status
        self._body = body
        self.headers = headers or {}
        self.text = str(body)

    def json(self):
        if self._body is None:
            raise ValueError("bad json")
        return self._body


def _rec(i, ts):
    return {"id": f"a{i}", "object": "account", "updated_at": ts, "created_at": ts}


class _Log(list):
    queue: list


@pytest.fixture
def calls(monkeypatch):
    log = _Log()
    queue = []

    def fake_get(url, params=None, **kwargs):
        log.append({"url": url, "params": params, "kwargs": kwargs})
        return queue.pop(0)

    monkeypatch.setattr(mod.requests, "get", fake_get)
    monkeypatch.setattr(mod.time, "sleep", lambda *_: None)
    log.queue = queue
    return log


@pytest.fixture
def conn():
    return RecurlyLakeflowConnect({"api_key": "k", "region": "us"})


def _page(records, has_more=False, nxt=None):
    return _Resp(body={"object": "list", "has_more": has_more, "next": nxt, "data": records})


def _probe(ts):
    return _page([_rec(0, ts)])


def test_first_read_sends_expected_params(calls, conn):
    calls.queue.append(_probe("2024-01-01T00:00:00Z"))
    calls.queue.append(_page([_rec(1, "2024-01-01T00:00:00Z")]))
    rows, offset = conn.read_table("accounts", {}, {})
    assert len(calls) == 1  # only the probe; rows are fetched lazily
    probe = calls[0]["params"]
    assert probe["limit"] == "1" and probe["order"] == "desc" and probe["sort"] == "updated_at"
    assert len(list(rows)) == 1
    p = calls[1]["params"]
    assert p["sort"] == "updated_at" and p["order"] == "asc" and "end_time" in p
    assert p["limit"] == str(mod.PAGE_SIZE)
    assert "begin_time" not in p
    assert calls[1]["url"].endswith("/accounts")
    assert offset == {"cursor": "2024-01-01T00:00:00Z"}


def test_start_date_option_sets_begin_time(calls, conn):
    calls.queue.append(_page([_rec(1, "2024-01-01T00:00:00Z")]))
    conn.read_table("accounts", {}, {"start_date": "2023-05-06T07:08:09Z"})
    assert calls[0]["params"]["begin_time"] == "2023-05-06T07:08:09Z"


def test_offset_cursor_overrides_start_date(calls, conn):
    calls.queue.append(_probe("2024-02-01T00:00:00Z"))
    calls.queue.append(_page([_rec(1, "2024-01-01T00:00:00Z"), _rec(2, "2024-02-01T00:00:00Z")]))
    rows, offset = conn.read_table(
        "accounts", {"cursor": "2024-01-01T00:00:00Z"}, {"start_date": "2020-01-01T00:00:00Z"}
    )
    assert len(list(rows)) == 2
    assert [c["params"]["begin_time"] for c in calls] == ["2024-01-01T00:00:00Z"] * 2
    assert offset == {"cursor": "2024-02-01T00:00:00Z"}


def test_caught_up_when_only_boundary_rows_return(calls, conn):
    calls.queue.append(_page([_rec(1, "2024-01-01T00:00:00Z")]))
    start = {"cursor": "2024-01-01T00:00:00Z"}
    rows, offset = conn.read_table("accounts", start, {})
    assert list(rows) == [] and offset == start


def test_empty_response_returns_start_offset(calls, conn):
    calls.queue.append(_page([]))
    rows, offset = conn.read_table("accounts", {}, {})
    assert list(rows) == [] and offset == {}


def test_offset_past_init_ts_makes_no_request(calls, conn):
    start = {"cursor": "2999-01-01T00:00:00Z"}
    rows, offset = conn.read_table("accounts", start, {})
    assert list(rows) == [] and offset == start and calls == []


def test_pagination_follows_next_link_without_params(calls, conn):
    calls.queue.append(_probe("2024-01-02T00:00:00Z"))
    calls.queue.append(_page([_rec(1, "2024-01-01T00:00:00Z")], True, "/accounts?cursor=abc"))
    calls.queue.append(_page([_rec(2, "2024-01-02T00:00:00Z")]))
    rows, offset = conn.read_table("accounts", {}, {})
    assert [r["id"] for r in rows] == ["a1", "a2"]
    assert calls[2]["url"] == f"{conn._base_url}/accounts?cursor=abc"
    assert calls[2]["params"] is None
    assert offset == {"cursor": "2024-01-02T00:00:00Z"}


def test_has_more_without_next_raises(calls, conn):
    calls.queue.append(_probe("2024-01-01T00:00:00Z"))
    calls.queue.append(_page([_rec(1, "2024-01-01T00:00:00Z")], True, None))
    rows, _ = conn.read_table("accounts", {}, {})
    with pytest.raises(RuntimeError, match="next"):
        list(rows)


def test_next_link_on_other_host_rejected(calls, conn):
    calls.queue.append(_probe("2024-01-01T00:00:00Z"))
    calls.queue.append(_page([_rec(1, "2024-01-01T00:00:00Z")], True, "https://evil.example/x"))
    rows, _ = conn.read_table("accounts", {}, {})
    with pytest.raises(RuntimeError, match="another host"):
        list(rows)


def test_missing_data_list_raises(calls, conn):
    calls.queue.append(_Resp(body={"object": "list"}))
    with pytest.raises(RuntimeError, match="data"):
        conn.read_table("accounts", {}, {})


def test_max_records_per_batch_defers_later_cursor_values(calls, conn):
    recs = [
        _rec(1, "2024-01-01T00:00:00Z"),
        _rec(2, "2024-01-01T00:00:00Z"),
        _rec(3, "2024-01-02T00:00:00Z"),
    ]
    calls.queue.append(_page(recs))
    rows, offset = conn.read_table("accounts", {}, {"max_records_per_batch": "1"})
    # Rows sharing a cursor value are kept together; the later value is deferred.
    assert [r["id"] for r in rows] == ["a1", "a2"]
    assert offset == {"cursor": "2024-01-01T00:00:00Z"}


@pytest.mark.parametrize("bad", ["0", "-1", "abc"])
def test_invalid_max_records_rejected(calls, conn, bad):
    with pytest.raises(ValueError, match="max_records_per_batch"):
        conn.read_table("accounts", {}, {"max_records_per_batch": bad})


def test_retries_on_429_then_succeeds(calls, conn):
    calls.queue.append(_Resp(429, {}, {"Retry-After": "1"}))
    calls.queue.append(_Resp(503, {}))
    calls.queue.append(_probe("2024-01-01T00:00:00Z"))
    calls.queue.append(_page([_rec(1, "2024-01-01T00:00:00Z")]))
    rows, _ = conn.read_table("accounts", {}, {})
    assert len(list(rows)) == 1 and len(calls) == 4


def test_connection_error_retries_then_fails(calls, conn, monkeypatch):
    def boom(*a, **k):
        calls.append(1)
        raise mod.requests.ConnectionError("x")

    monkeypatch.setattr(mod.requests, "get", boom)
    with pytest.raises(RuntimeError, match="after retries"):
        conn.read_table("accounts", {}, {})
    assert len(calls) == mod.MAX_ATTEMPTS


def test_non_200_raises(calls, conn):
    calls.queue.append(_Resp(401, {"error": "no"}))
    with pytest.raises(RuntimeError, match="HTTP 401"):
        conn.read_table("accounts", {}, {})


def test_invalid_json_and_envelope(calls, conn):
    calls.queue.append(_Resp(200, None))
    with pytest.raises(RuntimeError, match="invalid JSON"):
        conn.read_table("accounts", {}, {})
    calls.queue.append(_Resp(200, [1]))
    with pytest.raises(RuntimeError, match="envelope"):
        conn.read_table("accounts", {}, {})


def test_constructor_and_table_guards():
    with pytest.raises(ValueError, match="api_key"):
        RecurlyLakeflowConnect({})
    with pytest.raises(ValueError, match="region"):
        RecurlyLakeflowConnect({"api_key": "k", "region": "mars"})
    c = RecurlyLakeflowConnect({"api_key": "k", "region": "eu"})
    assert c._base_url == "https://v3.eu.recurly.com"
    with pytest.raises(ValueError, match="not supported"):
        c.get_table_schema("nope", {})


def test_cap_smaller_than_boundary_rows_still_advances(calls, conn):
    calls.queue.append(
        _page([_rec(1, "2024-01-01T00:00:00Z"), _rec(2, "2024-01-02T00:00:00Z")])
    )
    rows, offset = conn.read_table(
        "accounts", {"cursor": "2024-01-01T00:00:00Z"}, {"max_records_per_batch": "1"}
    )
    assert [r["id"] for r in rows] == ["a1", "a2"]
    assert offset == {"cursor": "2024-01-02T00:00:00Z"}
    assert calls[0]["params"]["begin_time"] == "2024-01-01T00:00:00Z"


def test_numeric_retry_after_is_slept(calls, conn, monkeypatch):
    sleeps = []
    monkeypatch.setattr(mod.time, "sleep", sleeps.append)
    calls.queue.append(_Resp(429, {"error": "slow"}, {"Retry-After": "7"}))
    calls.queue.append(_probe("2024-01-01T00:00:00Z"))
    calls.queue.append(_page([_rec(1, "2024-01-01T00:00:00Z")]))
    rows, _ = conn.read_table("accounts", {}, {})
    assert len(list(rows)) == 1
    assert sleeps == [7.0]
    assert len(calls) == 3


def test_non_numeric_retry_after_falls_back_to_backoff(calls, conn, monkeypatch):
    sleeps = []
    monkeypatch.setattr(mod.time, "sleep", sleeps.append)
    calls.queue.append(_Resp(503, {"error": "x"}, {"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}))
    calls.queue.append(_page([_rec(1, "2024-01-01T00:00:00Z")]))
    conn.read_table("accounts", {}, {})
    assert len(sleeps) == 1 and 1 <= sleeps[0] < 2


def test_parse_timestamp_variants():
    utc = mod._parse_timestamp
    assert utc("2024-01-01T02:00:00+02:00") == utc("2024-01-01T00:00:00Z")
    assert utc("2024-01-01T00:00:00.1234567Z") == utc("2024-01-01T00:00:00.123456Z")
    naive = utc("2024-01-01T00:00:00")
    assert naive.utcoffset().total_seconds() == 0
    assert naive == utc("2024-01-01T00:00:00Z")
    with pytest.raises(ValueError):
        utc("not a date")


def test_capped_read_skips_probe_and_defers_rows_after_init_ts(calls, conn):
    future = "2999-01-01T00:00:00Z"
    calls.queue.append(_page([_rec(1, "2024-01-01T00:00:00Z"), _rec(2, future)]))
    rows, offset = conn.read_table("accounts", {}, {"max_records_per_batch": "5"})
    assert [r["id"] for r in rows] == ["a1"]
    assert offset == {"cursor": "2024-01-01T00:00:00Z"}
    assert len(calls) == 1 and calls[0]["params"]["order"] == "asc"


def test_uncapped_read_ignores_rows_after_probe_cursor(calls, conn):
    calls.queue.append(_probe("2024-01-01T00:00:00Z"))
    calls.queue.append(_page([_rec(1, "2024-01-01T00:00:00Z"), _rec(2, "2024-03-01T00:00:00Z")]))
    rows, offset = conn.read_table("accounts", {}, {})
    assert [r["id"] for r in rows] == ["a1"]
    assert offset == {"cursor": "2024-01-01T00:00:00Z"}


def test_probe_beyond_init_ts_is_clamped(calls, conn):
    calls.queue.append(_probe("2999-01-01T00:00:00Z"))
    calls.queue.append(_page([_rec(1, "2024-01-01T00:00:00Z")]))
    rows, offset = conn.read_table("accounts", {}, {})
    assert len(list(rows)) == 1
    assert offset == {"cursor": mod._format_time(conn._init_ts)}


def test_probe_not_newer_than_offset_reads_no_rows(calls, conn):
    calls.queue.append(_probe("2024-01-01T00:00:00Z"))
    start = {"cursor": "2024-01-01T00:00:00Z"}
    rows, offset = conn.read_table("accounts", start, {})
    assert list(rows) == [] and offset == start and len(calls) == 1


@pytest.mark.parametrize("options", [{}, {"max_records_per_batch": "10"}])
def test_out_of_order_rows_fail_the_read(calls, conn, options):
    if not options:
        calls.queue.append(_probe("2024-01-02T00:00:00Z"))
    calls.queue.append(_page([_rec(1, "2024-01-02T00:00:00Z"), _rec(2, "2024-01-01T00:00:00Z")]))
    with pytest.raises(RuntimeError, match="out of updated_at order"):
        rows, _ = conn.read_table("accounts", {}, options)
        list(rows)


def test_probe_missing_data_list_raises(calls, conn):
    calls.queue.append(_Resp(body={"object": "list"}))
    with pytest.raises(RuntimeError, match="data"):
        conn.read_table("accounts", {}, {})
