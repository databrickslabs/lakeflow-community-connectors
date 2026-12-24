"""Focused tests: table options reach the request params, and guard branches are driven."""

from datetime import datetime, timedelta, timezone
from unittest import mock

import pytest

from databricks.labs.community_connector.sources.snapchat_ads import snapchat_ads as mod
from databricks.labs.community_connector.sources.snapchat_ads.snapchat_ads import (
    SnapchatAdsLakeflowConnect,
)

OPTIONS = {"client_id": "id", "client_secret": "secret", "refresh_token": "rt"}


class FakeResponse:
    def __init__(self, status=200, body=None, headers=None):
        self.status_code = status
        self._body = body if body is not None else {}
        self.headers = headers or {}
        self.text = str(self._body)

    @property
    def ok(self):
        return self.status_code < 400

    def json(self):
        return self._body


def _connector(handler):
    """Connector whose ``_send`` records (url, params) and answers via ``handler``."""
    conn = SnapchatAdsLakeflowConnect(OPTIONS)
    calls = []

    def fake_send(method, url, auth=True, **kwargs):
        calls.append((url, kwargs.get("params")))
        return FakeResponse(body=handler(url))

    conn._send = fake_send  # pylint: disable=protected-access
    return conn, calls


def _stats_handler(url):
    if url.endswith("/me/organizations"):
        return {"organizations": [{"sub_request_status": "SUCCESS", "organization": {"id": "o1"}}]}
    if url.endswith("/adaccounts") and "/organizations/" in url:
        return {"adaccounts": [{"sub_request_status": "SUCCESS",
                                "adaccount": {"id": "a1", "timezone": "UTC"}}]}
    if url.endswith("/campaigns"):
        return {"campaigns": [{"sub_request_status": "SUCCESS", "campaign": {"id": "c1"}}]}
    return {"timeseries_stats": []}


def _stats_calls(calls):
    return [p for url, p in calls if url.endswith("/c1/stats")]


def test_stats_options_reach_request_params():
    conn, calls = _connector(_stats_handler)
    rows, offset = conn.read_table("campaign_stats_daily", {}, {
        "start_date": "2024-03-01",
        "swipe_up_attribution_window": "7_DAY",
        "view_attribution_window": "1_DAY",
        "action_report_time": "conversion",
    })
    list(rows)
    params = _stats_calls(calls)
    assert params, "no stats request issued"
    first = params[0]
    assert first["granularity"] == "DAY"
    assert first["start_time"].startswith("2024-03-01T00:00:00")
    assert first["swipe_up_attribution_window"] == "7_DAY"
    assert first["view_attribution_window"] == "1_DAY"
    assert first["action_report_time"] == "conversion"
    # the range is split into several windows
    assert len(params) > 1
    assert offset == {"cursor": conn._init_ts.date().isoformat()}  # pylint: disable=protected-access


def test_stats_lookback_days_applied_to_cursor():
    conn, calls = _connector(_stats_handler)
    cursor_day = conn._init_ts.date() - timedelta(days=10)  # pylint: disable=protected-access
    list(conn.read_table("campaign_stats_daily", {"cursor": cursor_day.isoformat()},
                         {"lookback_days": "3"})[0])
    first = _stats_calls(calls)[0]
    assert first["start_time"].startswith((cursor_day - timedelta(days=3)).isoformat())


def test_stats_caught_up_cursor_makes_no_requests():
    conn, calls = _connector(_stats_handler)
    offset = {"cursor": conn._init_ts.date().isoformat()}  # pylint: disable=protected-access
    rows, new_offset = conn.read_table("campaign_stats_daily", offset, {})
    assert list(rows) == []
    assert new_offset == offset
    assert not calls


def test_stats_invalid_start_date_rejected():
    conn, _ = _connector(_stats_handler)
    with pytest.raises(ValueError, match="start_date"):
        conn.read_table("campaign_stats_daily", {}, {"start_date": "not-a-date"})


def test_limit_option_sent_as_page_size():
    conn, calls = _connector(_stats_handler)
    list(conn.read_table("organizations", {}, {"limit": "25"})[0])
    assert calls[0][1] == {"limit": 25}


def test_non_positive_limit_rejected():
    conn, _ = _connector(_stats_handler)
    with pytest.raises(ValueError, match="positive"):
        conn.read_table("organizations", {}, {"limit": "0"})


def _entity_handler(updated_values):
    def handler(url):
        if url.endswith("/me/organizations"):
            return {"organizations": [
                {"sub_request_status": "SUCCESS", "organization": {"id": "o1"}}]}
        if "/organizations/" in url:
            return {"adaccounts": [
                {"sub_request_status": "SUCCESS", "adaccount": {"id": "a1", "timezone": "UTC"}}]}
        return {"campaigns": [
            {"sub_request_status": "SUCCESS",
             "campaign": {"id": f"c{i}", "updated_at": ts}}
            for i, ts in enumerate(updated_values)]}
    return handler


def test_max_records_per_batch_cuts_only_where_updated_at_changes():
    stamps = ["2024-01-01T00:00:00Z", "2024-01-02T00:00:00Z", "2024-01-02T00:00:00Z",
              "2024-01-03T00:00:00Z"]
    conn, _ = _connector(_entity_handler(stamps))
    rows, offset = conn.read_table("campaigns", {}, {"max_records_per_batch": "2"})
    rows = list(rows)
    # cap 2 would split the two rows sharing 2024-01-02, so both stay in the batch
    assert [r["id"] for r in rows] == ["c0", "c1", "c2"]
    assert offset == {"cursor": "2024-01-02T00:00:00Z"}


def test_entities_filtered_by_cursor_and_empty_returns_same_offset():
    stamps = ["2024-01-01T00:00:00Z", "2024-01-02T00:00:00Z"]
    conn, _ = _connector(_entity_handler(stamps))
    start = {"cursor": "2024-01-02T00:00:00Z"}
    rows, offset = conn.read_table("campaigns", start, {})
    assert list(rows) == []
    assert offset == start


def test_cursor_at_or_after_init_returns_immediately():
    conn, calls = _connector(_entity_handler([]))
    future = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
    rows, offset = conn.read_table("campaigns", {"cursor": future}, {})
    assert list(rows) == []
    assert offset == {"cursor": future}
    assert not calls


def test_unsuccessful_sub_request_raises():
    body = {"organizations": [
        {"sub_request_status": "ERROR", "organization": {"id": "bad"}},
        {"sub_request_status": "SUCCESS", "organization": {"id": "good"}},
    ]}
    conn, _ = _connector(lambda url: body)
    with pytest.raises(RuntimeError, match="sub_request_status=ERROR"):
        list(conn.read_table("organizations", {}, {})[0])


def test_unsuccessful_stats_sub_request_raises():
    def handler(url):
        if url.endswith("/c1/stats"):
            return {"timeseries_stats": [{"sub_request_status": "ERROR"}]}
        return _stats_handler(url)
    conn, _ = _connector(handler)
    with pytest.raises(RuntimeError, match="sub_request_status=ERROR"):
        list(conn.read_table("campaign_stats_daily", {}, {})[0])


def test_limit_sent_on_entity_and_stats_list_requests():
    conn, calls = _connector(_entity_handler(["2024-01-01T00:00:00Z"]))
    list(conn.read_table("campaigns", {}, {"limit": "7"})[0])
    assert len(calls) == 3
    assert all(params == {"limit": 7} for _, params in calls)

    conn, calls = _connector(_stats_handler)
    list(conn.read_table("campaign_stats_daily", {}, {"limit": "9"})[0])
    listing = [p for url, p in calls if not url.endswith("/stats")]
    assert len(listing) == 3
    assert all(p == {"limit": 9} for p in listing)


def test_paging_next_link_is_followed_without_params():
    def handler(url):
        if url.endswith("/me/organizations"):
            return {"organizations": [{"sub_request_status": "SUCCESS",
                                       "organization": {"id": "o1"}}],
                    "paging": {"next_link": "https://next/page2"}}
        return {"organizations": [{"sub_request_status": "SUCCESS",
                                   "organization": {"id": "o2"}}]}
    conn, calls = _connector(handler)
    rows = list(conn.read_table("organizations", {}, {"limit": "1"})[0])
    assert [r["id"] for r in rows] == ["o1", "o2"]
    assert calls[1] == ("https://next/page2", None)


def test_ad_account_without_timezone_raises():
    def handler(url):
        if url.endswith("/me/organizations"):
            return {"organizations": [{"sub_request_status": "SUCCESS",
                                       "organization": {"id": "o1"}}]}
        return {"adaccounts": [{"sub_request_status": "SUCCESS", "adaccount": {"id": "a1"}}]}
    conn, _ = _connector(handler)
    with pytest.raises(RuntimeError, match="timezone"):
        list(conn.read_table("campaign_stats_daily", {}, {})[0])


def test_missing_access_token_in_token_response_raises():
    conn = SnapchatAdsLakeflowConnect(OPTIONS)
    with mock.patch.object(mod.requests, "request", return_value=FakeResponse(200, {})):
        with pytest.raises(RuntimeError, match="access_token"):
            conn._refresh_access_token()  # pylint: disable=protected-access


# --------------------------------------------------------------- _send branches


def _real_send_connector():
    conn = SnapchatAdsLakeflowConnect(OPTIONS)
    conn._access_token = "tok"  # pylint: disable=protected-access
    return conn


def test_send_refreshes_token_once_on_401():
    conn = _real_send_connector()
    responses = [FakeResponse(401), FakeResponse(200, {"ok": 1})]
    with mock.patch.object(mod.requests, "request", side_effect=responses) as req, \
            mock.patch.object(conn, "_refresh_access_token") as refresh:
        resp = conn._send("GET", "https://x/y")  # pylint: disable=protected-access
    assert resp.json() == {"ok": 1}
    assert req.call_count == 2
    refresh.assert_called_once()


def test_send_retries_429_then_succeeds_honouring_retry_after():
    conn = _real_send_connector()
    responses = [FakeResponse(429, headers={"Retry-After": "2"}), FakeResponse(200, {"ok": 1})]
    with mock.patch.object(mod.requests, "request", side_effect=responses), \
            mock.patch.object(mod.time, "sleep") as sleep:
        resp = conn._send("GET", "https://x/y")  # pylint: disable=protected-access
    assert resp.ok
    sleep.assert_called_once_with(2.0)


def test_send_gives_up_after_max_retries():
    conn = _real_send_connector()
    with mock.patch.object(mod.requests, "request", return_value=FakeResponse(503)) as req, \
            mock.patch.object(mod.time, "sleep"):
        with pytest.raises(RuntimeError, match="retries"):
            conn._send("GET", "https://x/y")  # pylint: disable=protected-access
    assert req.call_count == mod.MAX_RETRIES + 1


def test_send_does_not_retry_client_errors():
    conn = _real_send_connector()
    with mock.patch.object(mod.requests, "request", return_value=FakeResponse(400)) as req:
        with pytest.raises(RuntimeError, match="HTTP 400"):
            conn._send("GET", "https://x/y")  # pylint: disable=protected-access
    assert req.call_count == 1


def test_missing_credentials_rejected():
    with pytest.raises(ValueError, match="refresh_token"):
        SnapchatAdsLakeflowConnect({"client_id": "a", "client_secret": "b"})


def _day_points(days):
    return [{"start_time": f"{d}T00:00:00.000+00:00", "end_time": f"{d}T23:59:59.000+00:00",
             "stats": {"impressions": 1}} for d in days]


def _capped_stats_handler(days):
    def handler(url):
        if url.endswith("/c1/stats"):
            return {"timeseries_stats": [{"sub_request_status": "SUCCESS", "timeseries_stat": {
                "id": "c1", "type": "CAMPAIGN", "granularity": "DAY",
                "timeseries": _day_points(days)}}]}
        return _stats_handler(url)
    return handler


def test_stats_max_records_per_batch_cuts_at_day_change_and_resumes():
    """The stats cap defers whole days and the next call resumes after the cursor day."""
    today = datetime.now(timezone.utc).date()
    d1, d2, d3 = (today - timedelta(days=n) for n in (3, 2, 1))
    days = [d1, d2, d2, d3]
    conn, calls = _connector(_capped_stats_handler(days))
    options = {"start_date": d1.isoformat(), "max_records_per_batch": "2"}
    rows, offset = conn.read_table("campaign_stats_daily", {}, options)
    rows = list(rows)
    # cap 2 would split the two rows of d2, so both stay in the batch
    assert [r["start_time"][:10] for r in rows] == [d1.isoformat(), d2.isoformat(), d2.isoformat()]
    assert offset == {"cursor": d2.isoformat(), "resume": True}
    assert _stats_calls(calls)[0]["start_time"].startswith(d1.isoformat())

    calls.clear()
    days[:] = [d3]  # the API now only has the day after the cursor in range
    rows, offset = conn.read_table("campaign_stats_daily", offset, options)
    list(rows)
    # resuming starts the day after the cursor, with no lookback
    assert _stats_calls(calls)[0]["start_time"].startswith(d3.isoformat())
    assert offset == {"cursor": conn._init_ts.date().isoformat()}  # pylint: disable=protected-access


def test_stats_cap_not_reached_returns_completed_offset():
    """A cap larger than the row count returns the completed-run offset."""
    today = datetime.now(timezone.utc).date()
    conn, _ = _connector(_capped_stats_handler([today - timedelta(days=1)]))
    rows, offset = conn.read_table(
        "campaign_stats_daily", {},
        {"start_date": (today - timedelta(days=2)).isoformat(), "max_records_per_batch": "5"})
    assert len(list(rows)) == 1
    assert offset == {"cursor": today.isoformat()}


def test_send_retries_connection_error_then_succeeds():
    conn = _real_send_connector()
    responses = [mod.requests.ConnectionError("boom"), mod.requests.Timeout("slow"),
                 FakeResponse(200, {"ok": 1})]
    with mock.patch.object(mod.requests, "request", side_effect=responses) as req, \
            mock.patch.object(mod.time, "sleep") as sleep:
        resp = conn._send("GET", "https://x/y")  # pylint: disable=protected-access
    assert resp.ok
    assert req.call_count == 3
    assert sleep.call_count == 2


def test_send_connection_error_gives_up_after_max_retries():
    conn = _real_send_connector()
    with mock.patch.object(mod.requests, "request",
                           side_effect=mod.requests.ConnectionError("boom")) as req, \
            mock.patch.object(mod.time, "sleep"):
        with pytest.raises(RuntimeError, match="retries"):
            conn._send("GET", "https://x/y")  # pylint: disable=protected-access
    assert req.call_count == mod.MAX_RETRIES + 1


def test_send_non_numeric_retry_after_falls_back_to_backoff():
    conn = _real_send_connector()
    responses = [FakeResponse(429, headers={"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}),
                 FakeResponse(200, {"ok": 1})]
    with mock.patch.object(mod.requests, "request", side_effect=responses), \
            mock.patch.object(mod.time, "sleep") as sleep:
        conn._send("GET", "https://x/y")  # pylint: disable=protected-access
    delay = sleep.call_args[0][0]
    assert mod.INITIAL_BACKOFF / 2 <= delay <= mod.INITIAL_BACKOFF
