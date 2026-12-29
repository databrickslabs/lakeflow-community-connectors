"""Focused tests for Chargebee request params and guard/retry branches."""

import pytest

from databricks.labs.community_connector.sources.chargebee import chargebee as cb
from databricks.labs.community_connector.sources.chargebee.chargebee import (
    ChargebeeAPIError,
    ChargebeeLakeflowConnect,
)


def _connector(**extra):
    opts = {"site": "s", "site_api_key": "k", **extra}
    c = ChargebeeLakeflowConnect(opts)
    c._init_ts = 1000
    return c


def _record_pages(c, pages):
    """Replace _get with a fake that records params and serves queued pages."""
    calls = []

    def fake(url, params):
        calls.append((url, list(params)))
        return pages.pop(0) if pages else {"list": []}

    c._get = fake
    return calls


def test_window_params_sent_and_offset_advances():
    c = _connector()
    calls = _record_pages(
        c,
        [{"list": [{"customer": {"id": "a", "updated_at": 150}}]}, {"list": []}],
    )
    rows, off = c.read_table(
        "customers", {"cursor": 100}, {"window_seconds": "400", "lookback_seconds": "10"}
    )
    rows = list(rows)
    assert [r["id"] for r in rows] == ["a"]
    url, params = calls[0]
    assert url.endswith("/customers")
    p = dict(params)
    assert (p["updated_at[after]"], p["updated_at[before]"]) == (89, 501)  # lookback applied once
    assert p["include_deleted"] == "false"
    assert p["sort_by[asc]"]
    assert p["limit"] == cb.PAGE_LIMIT
    # next window starts exactly at the previous end (no lookback again)
    assert (dict(calls[1][1])["updated_at[after]"], dict(calls[1][1])["updated_at[before]"]) == (499, 901)
    assert off == {"cursor": 1000}


def test_pagination_sends_offset():
    c = _connector()
    calls = _record_pages(
        c,
        [
            {"list": [{"customer": {"id": "a"}}], "next_offset": "tok"},
            {"list": [{"customer": {"id": "b"}}]},
        ],
    )
    rows, _ = c.read_table("customers", {"cursor": 0}, {"window_seconds": "5000"})
    assert [r["id"] for r in rows] == ["a", "b"]
    assert "offset" not in dict(calls[0][1])
    assert dict(calls[1][1])["offset"] == "tok"


def test_deletes_use_include_deleted_and_filter():
    c = _connector()
    calls = _record_pages(
        c,
        [{"list": [{"customer": {"id": "a", "deleted": True}},
                   {"customer": {"id": "b", "deleted": False}}]}],
    )
    rows, _ = c.read_table_deletes("customers", {"cursor": 0}, {"window_seconds": "5000"})
    assert [r["id"] for r in rows] == ["a"]
    assert dict(calls[0][1])["include_deleted"] == "true"


def test_deletes_unsupported_table_raises():
    c = _connector()
    unsupported = [t for t, cfg in cb.TABLES.items() if not cfg["supports_deleted"]]
    if not unsupported:
        pytest.skip("all tables support deletes")
    with pytest.raises(ValueError):
        c.read_table_deletes(unsupported[0], {}, {})


def test_max_records_stops_further_windows():
    c = _connector()
    calls = _record_pages(
        c, [{"list": [{"customer": {"id": "a"}}]}, {"list": [{"customer": {"id": "b"}}]}]
    )
    rows, off = c.read_table(
        "customers", {"cursor": 0}, {"window_seconds": "100", "max_records_per_batch": "1"}
    )
    assert len(list(rows)) == 1
    assert len(calls) == 1
    assert off == {"cursor": 100}


def test_cursor_at_init_returns_empty():
    c = _connector()
    calls = _record_pages(c, [])
    rows, off = c.read_table("customers", {"cursor": 1000}, {})
    assert list(rows) == []
    assert off == {"cursor": 1000}
    assert calls == []


def test_initial_cursor_uses_start_date_and_oldest_record():
    c = _connector(start_date="1970-01-01T00:01:00Z")
    calls = _record_pages(c, [{"list": []}])
    c.read_table("customers", {}, {"window_seconds": "5000"})
    assert dict(calls[0][1])["updated_at[after]"] == 54  # 60 - 5 lookback, minus 1 (exclusive)

    c2 = _connector()
    calls2 = _record_pages(c2, [{"list": [{"customer": {"id": "a", "updated_at": 40}}]}])
    assert c2._initial_cursor("customers") == 40
    p = dict(calls2[0][1])
    assert p["limit"] == 1 and p["include_deleted"] == "true"


def test_empty_table_returns_init_cursor():
    c = _connector()
    _record_pages(c, [{"list": []}])
    rows, off = c.read_table("customers", {}, {})
    assert list(rows) == [] and off == {"cursor": 1000}


@pytest.mark.parametrize(
    "opts", [{"window_seconds": "0"}, {"max_records_per_batch": "x"}, {"lookback_seconds": "-1"}]
)
def test_invalid_options_raise(opts):
    c = _connector()
    _record_pages(c, [])
    with pytest.raises(ValueError):
        c.read_table("customers", {"cursor": 0}, opts)


def test_item_prices_incompatible_catalog_is_skipped():
    c = _connector()

    def boom(url, params):
        raise ChargebeeAPIError("x", cb.INCOMPATIBLE_CATALOG_CODE)

    c._get = boom
    assert c._list_page("item_prices", []) == {"list": []}
    with pytest.raises(ChargebeeAPIError):
        c._list_page("customers", [])


class _Resp:
    def __init__(self, status, body=None, headers=None):
        self.status_code, self._b, self.headers, self.text = status, body or {}, headers or {}, "t"

    def json(self):
        return self._b


def test_retry_on_429_then_success(monkeypatch):
    c = _connector()
    seq = [_Resp(429, headers={"Retry-After": "0"}), _Resp(500), _Resp(200, {"list": []})]
    seen = []

    def fake_get(url, params, auth, timeout):
        seen.append(params)
        return seq.pop(0)

    monkeypatch.setattr(cb.requests, "get", fake_get)
    sleeps = []
    monkeypatch.setattr(cb.time, "sleep", sleeps.append)
    assert c._get("u", [("a", 1)]) == {"list": []}
    assert len(seen) == 3 and seen[0] == [("a", 1)]
    assert sleeps[0] == 0.0  # numeric Retry-After honoured
    assert 1.0 <= sleeps[1] <= 2.0  # 500 without Retry-After: jittered backoff for attempt 1


def test_numeric_retry_after_is_slept(monkeypatch):
    c = _connector()
    seq = [_Resp(429, headers={"Retry-After": "7"}), _Resp(200, {"list": []})]
    sleeps = []
    monkeypatch.setattr(cb.requests, "get", lambda *a, **k: seq.pop(0))
    monkeypatch.setattr(cb.time, "sleep", sleeps.append)
    c._get("u", [])
    assert sleeps == [7.0]


def test_credit_notes_sorted_by_date_and_options_validated():
    c = _connector()
    calls = _record_pages(c, [{"list": []}])
    c.read_table("credit_notes", {"cursor": 100}, {"window_seconds": "50"})
    assert dict(calls[0][1])["sort_by[asc]"] == "date"
    with pytest.raises(ValueError, match="lookback_seconds"):
        c.read_table("customers", {"cursor": 100}, {"lookback_seconds": "abc"})


def test_retry_exhausted_and_client_error(monkeypatch):
    c = _connector()
    monkeypatch.setattr(cb.time, "sleep", lambda s: None)
    monkeypatch.setattr(cb.requests, "get", lambda *a, **k: _Resp(503))
    with pytest.raises(RuntimeError):
        c._get("u", [])
    monkeypatch.setattr(
        cb.requests, "get", lambda *a, **k: _Resp(404, {"api_error_code": "resource_not_found"})
    )
    with pytest.raises(ChargebeeAPIError) as e:
        c._get("u", [])
    assert e.value.api_error_code == "resource_not_found"


def test_connection_error_retries_then_raises(monkeypatch):
    c = _connector()
    monkeypatch.setattr(cb.time, "sleep", lambda s: None)

    def fail(*a, **k):
        raise cb.requests.ConnectionError("down")

    monkeypatch.setattr(cb.requests, "get", fail)
    with pytest.raises(RuntimeError):
        c._get("u", [])


def test_missing_credentials_raise():
    with pytest.raises(ValueError):
        ChargebeeLakeflowConnect({"site": "s"})


@pytest.mark.parametrize("site", ["evil.com/x", "a.b", "a@b", "a/b", "-a", "a b", "x:80"])
def test_site_must_be_a_plain_subdomain(site):
    with pytest.raises(ValueError, match="site"):
        _connector(site=site)


def test_site_builds_chargebee_base_url():
    assert _connector(site="acme-test")._base_url == "https://acme-test.chargebee.com/api/v2"
