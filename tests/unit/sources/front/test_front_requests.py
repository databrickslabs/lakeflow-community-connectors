"""Focused tests: params sent per table option, and the incremental / retry branches."""

import pytest

from databricks.labs.community_connector.sources.front import front as front_mod
from databricks.labs.community_connector.sources.front.front import FrontLakeflowConnect


class FakeGet:
    """Records (url, params) of every request and replays queued bodies/statuses."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def __call__(self, url, headers=None, params=None, timeout=None):
        self.calls.append((url, None if params is None else dict(params)))
        item = self.responses.pop(0)
        status, body, hdrs = item if isinstance(item, tuple) else (200, item, {})
        return type("R", (), {
            "status_code": status, "text": str(body), "headers": hdrs,
            "json": lambda self_: body,
        })()


def _page(rows, nxt=None):
    return {"_results": rows, "_pagination": {"next": nxt}}


@pytest.fixture
def conn():
    return FrontLakeflowConnect({"api_token": "t"})


def _patch(monkeypatch, responses):
    fake = FakeGet(responses)
    monkeypatch.setattr(front_mod.requests, "get", fake)
    monkeypatch.setattr(front_mod.time, "sleep", lambda s: None)
    return fake


def test_page_limit_and_status_params_sent(monkeypatch, conn):
    fake = _patch(monkeypatch, [_page([])])
    conn.read_table("conversations", {}, {"page_limit": "25"})
    url, params = fake.calls[0]
    assert url.endswith("/conversations")
    assert params["limit"] == 25
    assert "q[statuses][]" in params


def test_accounts_sort_params(monkeypatch, conn):
    fake = _patch(monkeypatch, [_page([])])
    conn.read_table("accounts", {}, {})
    assert fake.calls[0][1]["sort_by"] == "updated_at"
    assert fake.calls[0][1]["sort_order"] == "desc"


def test_unpaginated_tables_send_no_limit(monkeypatch, conn):
    fake = _patch(monkeypatch, [_page([])])
    list(conn.read_table("teammates", {}, {"page_limit": "10"})[0])
    assert "limit" not in fake.calls[0][1]


def test_invalid_page_limit(conn):
    with pytest.raises(ValueError):
        conn.read_table("tags", {}, {"page_limit": "500"})


def test_pagination_follows_next_without_params(monkeypatch, conn):
    nxt = "https://api2.frontapp.com/tags?page_token=abc"
    fake = _patch(monkeypatch, [_page([{"id": "a"}], nxt), _page([{"id": "b"}])])
    rows, off = conn.read_table("tags", {}, {})
    assert [r["id"] for r in rows] == ["a", "b"]
    assert fake.calls[1] == (nxt, None)
    assert off == {}


def test_start_date_filters_and_cursor_advances(monkeypatch, conn):
    rows = [{"id": "n", "updated_at": 1704160000.0}, {"id": "o", "updated_at": 1600000000.0}]
    _patch(monkeypatch, [_page(rows)])
    out, off = conn.read_table("accounts", {}, {"start_date": "2024-01-01T00:00:00Z"})
    assert [r["id"] for r in out] == ["n"]
    assert off["cursor"] == 1704160000.0


def test_lookback_stops_scan_after_stale_page(monkeypatch, conn):
    cur = 1704160000.0
    fake = _patch(monkeypatch, [
        _page([{"id": "x", "updated_at": cur + 10}], "https://api2.frontapp.com/accounts?p=2"),
        _page([{"id": "old", "updated_at": cur - 99999}], "https://api2.frontapp.com/accounts?p=3"),
    ])
    out, off = conn.read_table("accounts", {"cursor": cur}, {})
    assert [r["id"] for r in out] == ["x"]
    assert len(fake.calls) == 2  # third page never requested
    assert off["cursor"] == cur + 10


def test_cursor_beyond_init_returns_same_offset(monkeypatch, conn):
    fake = _patch(monkeypatch, [])
    off = {"cursor": conn._init_ts + 100}
    out, new = conn.read_table("conversations", off, {})
    assert list(out) == [] and new == off and fake.calls == []


def test_retry_on_429_then_success(monkeypatch, conn):
    fake = _patch(monkeypatch, [(429, "slow", {"Retry-After": "1"}), _page([{"id": "a"}])])
    rows, _ = conn.read_table("tags", {}, {})
    assert [r["id"] for r in rows] == ["a"] and len(fake.calls) == 2


def test_non_retryable_error_raises(monkeypatch, conn):
    _patch(monkeypatch, [(401, "nope", {})])
    with pytest.raises(RuntimeError, match="401"):
        list(conn.read_table("tags", {}, {})[0])


def test_refuses_foreign_host(conn):
    with pytest.raises(ValueError):
        conn._get("https://evil.example.com/x", None)


def test_custom_fields_stringified(monkeypatch, conn):
    _patch(monkeypatch, [_page([{"id": "a", "custom_fields": {"k": 1}}])])
    rows, _ = conn.read_table("tags", {}, {})
    assert list(rows)[0]["custom_fields"] == '{"k": 1}'


def test_connection_error_retried_then_succeeds(monkeypatch, conn):
    calls = []

    def flaky(url, headers=None, params=None, timeout=None):
        calls.append(url)
        if len(calls) == 1:
            raise front_mod.requests.ConnectionError("reset")
        return type("R", (), {"status_code": 200, "json": lambda self_: _page([{"id": "a"}])})()

    monkeypatch.setattr(front_mod.requests, "get", flaky)
    monkeypatch.setattr(front_mod.time, "sleep", lambda s: None)
    rows, _ = FrontLakeflowConnect({"api_token": "t"}).read_table("tags", {}, {})
    assert [r["id"] for r in rows] == ["a"] and len(calls) == 2


def test_connection_error_exhausts_retries(monkeypatch, conn):
    calls = []

    def always_fail(url, headers=None, params=None, timeout=None):
        calls.append(url)
        raise front_mod.requests.Timeout("slow")

    monkeypatch.setattr(front_mod.requests, "get", always_fail)
    monkeypatch.setattr(front_mod.time, "sleep", lambda s: None)
    with pytest.raises(RuntimeError, match="failed"):
        list(conn.read_table("tags", {}, {})[0])
    assert len(calls) == front_mod.MAX_RETRIES


def test_5xx_exhausts_retries_with_non_numeric_retry_after(monkeypatch, conn):
    fake = _patch(
        monkeypatch,
        [(503, "down", {"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"})] * front_mod.MAX_RETRIES,
    )
    with pytest.raises(RuntimeError, match="503"):
        list(conn.read_table("tags", {}, {})[0])
    assert len(fake.calls) == front_mod.MAX_RETRIES


def test_numeric_retry_after_is_slept(monkeypatch, conn):
    sleeps = []
    _patch(monkeypatch, [(429, "slow", {"Retry-After": "7"}), _page([])])
    monkeypatch.setattr(front_mod.time, "sleep", sleeps.append)
    list(conn.read_table("tags", {}, {})[0])
    assert sleeps == [7.0]


def test_late_row_below_cursor_is_emitted_once_then_read_ends(monkeypatch, conn):
    cur = 1704160000.0
    late = [{"id": "a", "updated_at": cur - 5}]
    _patch(monkeypatch, [_page(late), _page(late)])
    out, off = conn.read_table("accounts", {"cursor": cur}, {})
    assert [r["id"] for r in out] == ["a"]
    assert off["cursor"] == cur and "sig" in off
    out2, off2 = conn.read_table("accounts", off, {})
    assert list(out2) == [] and off2 == off


def test_new_late_row_changes_signature_and_is_emitted(monkeypatch, conn):
    cur = 1704160000.0
    first = [{"id": "a", "updated_at": cur}]
    both = [{"id": "b", "updated_at": cur}, {"id": "a", "updated_at": cur}]
    _patch(monkeypatch, [_page(first), _page(both)])
    _, off = conn.read_table("accounts", {}, {})
    out, off2 = conn.read_table("accounts", off, {})
    assert sorted(r["id"] for r in out) == ["a", "b"]
    assert off2["cursor"] == cur and off2["sig"] != off["sig"]


def test_snapshot_is_streamed_lazily(monkeypatch, conn):
    nxt = "https://api2.frontapp.com/tags?page_token=2"
    fake = _patch(monkeypatch, [_page([{"id": "a"}], nxt), _page([{"id": "b"}])])
    rows, off = conn.read_table("tags", {"stale": 1}, {})
    assert fake.calls == [] and off == {}
    assert [r["id"] for r in rows] == ["a", "b"] and len(fake.calls) == 2


def test_cap_prunes_buffer_while_scanning(monkeypatch, conn):
    stamps = [float(t) for t in range(100, 0, -1)]
    pages = [_page(_rows(*stamps[i:i + 10]), f"https://api2.frontapp.com/accounts?p={i}")
             for i in range(0, 100, 10)]
    pages[-1]["_pagination"]["next"] = None
    _patch(monkeypatch, pages)
    out, off = conn.read_table("accounts", {}, {"max_records_per_batch": "3", "page_limit": "10"})
    assert sorted(r["updated_at"] for r in out) == [1.0, 2.0, 3.0]
    assert off["cursor"] == 3.0


def test_empty_first_read_returns_empty_offset(monkeypatch, conn):
    _patch(monkeypatch, [_page([])])
    out, off = conn.read_table("conversations", {}, {})
    assert list(out) == [] and off == {}


def _rows(*stamps):
    return [{"id": f"r{i}", "updated_at": t} for i, t in enumerate(stamps)]


def test_cap_cuts_only_where_cursor_changes(monkeypatch, conn):
    # Newest-first listing; cap 2 would split the two rows sharing 30.0.
    fake = _patch(monkeypatch, [_page(_rows(50.0, 40.0, 30.0, 30.0, 10.0))])
    out, off = conn.read_table("accounts", {}, {"max_records_per_batch": "2"})
    got = list(out)
    assert sorted(r["updated_at"] for r in got) == [10.0, 30.0, 30.0]
    assert off["cursor"] == 30.0
    assert fake.calls[0][1]["limit"] == 100


def test_capped_rows_are_delivered_by_next_call(monkeypatch, conn):
    listing = _rows(50.0, 40.0, 30.0, 10.0)
    _patch(monkeypatch, [_page(listing), _page(listing)])
    first, off = conn.read_table("accounts", {}, {"max_records_per_batch": "2"})
    assert off["cursor"] == 30.0
    assert sorted(r["updated_at"] for r in first) == [10.0, 30.0]
    second, off2 = conn.read_table("accounts", off, {"max_records_per_batch": "2"})
    assert sorted(r["updated_at"] for r in second if r["updated_at"] > 30.0) == [40.0, 50.0]
    assert off2["cursor"] == 50.0


def test_cap_does_not_stall_on_lookback_rows(monkeypatch, conn):
    cur = 1704160000.0
    listing = _rows(cur + 20, cur + 10, cur - 1, cur - 2, cur - 3)
    _patch(monkeypatch, [_page(listing)])
    out, off = conn.read_table("accounts", {"cursor": cur}, {"max_records_per_batch": "1"})
    assert len(list(out)) == 4  # lookback rows pass through, one new row counted
    assert off["cursor"] == cur + 10


def test_cap_larger_than_window_keeps_everything(monkeypatch, conn):
    _patch(monkeypatch, [_page(_rows(3.0, 2.0, 1.0))])
    out, off = conn.read_table("conversations", {}, {"max_records_per_batch": "10"})
    assert len(list(out)) == 3 and off["cursor"] == 3.0


@pytest.mark.parametrize("bad", ["0", "-1", "abc"])
def test_invalid_max_records_per_batch(conn, bad):
    with pytest.raises(ValueError):
        conn.read_table("accounts", {}, {"max_records_per_batch": bad})
