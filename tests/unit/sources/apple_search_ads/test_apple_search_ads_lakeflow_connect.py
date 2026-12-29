import contextlib
from datetime import date
from unittest import mock

import pytest
import requests

from databricks.labs.community_connector.sources.apple_search_ads import apple_search_ads as connector_module
from databricks.labs.community_connector.sources.apple_search_ads.apple_search_ads import (
    API_BASE,
    AppleSearchAdsLakeflowConnect,
    _dedupe,
    _elements_for_day,
)
from tests.unit.sources.test_suite import LakeflowConnectTests

REPLAY = {
    "org_id": "1234567",
    "client_id": "SEARCHADS.00000000-0000-0000-0000-000000000000",
    "client_secret": "simulator-fake-secret",
}
TODAY = date(2026, 12, 9)


class TestAppleSearchAdsConnector(LakeflowConnectTests):
    connector_class = AppleSearchAdsLakeflowConnect
    simulator_source = "apple_search_ads"
    sample_records = 5
    # Stand-in credentials: the simulator never validates them.
    replay_config = REPLAY
    # The first report read covers the 90 days before the wall-clock date, but the
    # corpus dates are fixed. The corpus only lines up with that window for a while, so
    # an empty first read is a fixture limit here. Date filtering and the window logic
    # are covered by TestAppleSearchAdsReportsAndErrors, which uses a fixed init date.
    allow_empty_first_read = frozenset({"campaign_report_daily", "keyword_report_daily"})


class _Response:
    def __init__(self, status_code=200, payload=None, text=None, headers=None):
        self.status_code = status_code
        self._payload = payload if payload is not None else {}
        self.text = text if text is not None else str(self._payload)
        self.headers = headers or {}

    def json(self):
        return self._payload


class _FakeApple:
    """Stands in for ``requests.request`` (API) and ``requests.post`` (token).

    ``route(method, path, body, headers)`` returns a ``_Response`` or raises. The token
    endpoint hands out ``token-1``, ``token-2``, ... in order.
    """

    def __init__(self, route):
        self._route = route
        self.calls = []
        self.token_calls = 0

    def post(self, url, **kwargs):
        self.token_calls += 1
        return _Response(200, {"access_token": f"token-{self.token_calls}"})

    def request(self, method, url, **kwargs):
        path = url[len(API_BASE):]
        self.calls.append((method, path, kwargs.get("json"), kwargs.get("headers")))
        return self._route(method, path, kwargs.get("json"), kwargs.get("headers"))


@contextlib.contextmanager
def _http(fake):
    """Routes HTTP through ``fake`` and replaces sleep, so retry tests stay fast."""
    with mock.patch.object(connector_module.requests, "request", side_effect=fake.request), \
            mock.patch.object(connector_module.requests, "post", side_effect=fake.post), \
            mock.patch.object(connector_module.time, "sleep") as sleep:
        yield sleep


def _campaign_rows(campaign_ids, day):
    return [
        {
            "metadata": {"campaignId": cid, "countryOrRegion": "US"},
            "granularity": [{"date": day, "impressions": 10, "taps": 1}],
            "other": False,
        }
        for cid in campaign_ids
    ]


def _keyword_rows(campaign_id, day, count):
    return [
        {
            "metadata": {
                "keywordId": campaign_id * 100 + i,
                "campaignId": campaign_id,
                "countryOrRegion": "US",
            },
            "granularity": [{"date": day, "impressions": 5, "taps": 1}],
            "insights": {"bidRecommendation": {}},
            "other": False,
        }
        for i in range(count)
    ]


def _report_route(campaign_ids, deleted_ids=(), keywords_per_campaign=2):
    """A healthy account: GET lists are small, both report paths return rows."""

    def route(method, path, body, _headers):
        if method == "GET" and path == "/campaigns":
            data = [{"id": c, "deleted": c in deleted_ids} for c in campaign_ids]
            return _Response(200, {"data": data})
        if method == "GET" and path.endswith("/adgroups"):
            return _Response(200, {"data": []})
        if method == "POST" and path == "/reports/campaigns":
            rows = _campaign_rows(campaign_ids, body["startTime"])
            return _Response(200, {"data": {"reportingDataResponse": {"row": rows}}})
        if method == "POST" and path.endswith("/keywords"):
            cid = int(path.split("/")[3])
            rows = _keyword_rows(cid, body["startTime"], keywords_per_campaign)
            return _Response(200, {"data": {"reportingDataResponse": {"row": rows}}})
        raise AssertionError(f"unexpected request {method} {path}")

    return route


def _connector():
    conn = AppleSearchAdsLakeflowConnect(REPLAY)
    conn._init_date = TODAY
    return conn


def _report_requests(fake, table_path_suffix):
    return [
        body["startTime"]
        for method, path, body, _ in fake.calls
        if method == "POST" and path.endswith(table_path_suffix)
    ]


def _drain(conn, table, opts, offset=None, max_reads=50):
    """Reads until the offset stops moving, the way the framework does."""
    offset = offset or {}
    for _ in range(max_reads):
        iterator, new_offset = conn.read_table(table, offset, opts)
        list(iterator)
        if new_offset == offset:
            return offset
        offset = new_offset
    raise AssertionError(f"{table} did not converge within {max_reads} reads")


class TestAppleSearchAdsReportsAndErrors:
    # --- report cursor, lookback, resume and start_date floor -------------------

    def test_done_offset_rereads_lookback_then_reads_one_window(self):
        fake = _FakeApple(_report_route([1001]))
        conn = _connector()
        with _http(fake):
            iterator, offset = conn.read_table(
                "campaign_report_daily", {"cursor": "2026-12-01", "mode": "done"}, {}
            )
            records = list(iterator)
        # lookback_window defaults to 30 days, so the window starts 2026-11-01.
        assert _report_requests(fake, "/reports/campaigns") == [
            "2026-11-01", "2026-11-02", "2026-11-03", "2026-11-04",
            "2026-11-05", "2026-11-06", "2026-11-07",
        ]
        assert offset == {"cursor": "2026-11-07", "mode": "resume"}
        assert sorted({r["date"] for r in records}) == [
            "2026-11-01", "2026-11-02", "2026-11-03", "2026-11-04",
            "2026-11-05", "2026-11-06", "2026-11-07",
        ]

    def test_resume_offset_starts_the_day_after_the_cursor(self):
        fake = _FakeApple(_report_route([1001]))
        conn = _connector()
        with _http(fake):
            _, offset = conn.read_table(
                "campaign_report_daily", {"cursor": "2026-11-07", "mode": "resume"}, {}
            )
        assert _report_requests(fake, "/reports/campaigns")[0] == "2026-11-08"
        assert offset == {"cursor": "2026-11-14", "mode": "resume"}

    def test_window_reaching_today_marks_the_pass_done(self):
        fake = _FakeApple(_report_route([1001]))
        conn = _connector()
        with _http(fake):
            _, offset = conn.read_table(
                "campaign_report_daily", {"cursor": "2026-12-05", "mode": "resume"}, {}
            )
        assert _report_requests(fake, "/reports/campaigns") == [
            "2026-12-06", "2026-12-07", "2026-12-08", "2026-12-09",
        ]
        assert offset == {"cursor": "2026-12-09", "mode": "done"}

    def test_done_offset_at_today_makes_no_requests(self):
        fake = _FakeApple(_report_route([1001]))
        conn = _connector()
        start = {"cursor": "2026-12-09", "mode": "done"}
        with _http(fake):
            iterator, offset = conn.read_table("campaign_report_daily", start, {})
            assert list(iterator) == []
        assert offset == start
        assert fake.calls == []

    def test_first_read_starts_90_days_back(self):
        fake = _FakeApple(_report_route([1001]))
        conn = _connector()
        with _http(fake):
            conn.read_table("campaign_report_daily", {}, {})
        assert _report_requests(fake, "/reports/campaigns")[0] == "2026-09-10"

    def test_start_date_later_than_the_floor_is_honored(self):
        fake = _FakeApple(_report_route([1001]))
        conn = _connector()
        with _http(fake):
            conn.read_table("campaign_report_daily", {}, {"start_date": "2026-11-20"})
        assert _report_requests(fake, "/reports/campaigns")[0] == "2026-11-20"

    def test_start_date_earlier_than_90_days_is_floored(self):
        fake = _FakeApple(_report_route([1001]))
        conn = _connector()
        with _http(fake):
            conn.read_table("campaign_report_daily", {}, {"start_date": "2000-01-01"})
        assert _report_requests(fake, "/reports/campaigns")[0] == "2026-09-10"

    def test_reads_never_request_days_after_the_init_date(self):
        fake = _FakeApple(_report_route([1001]))
        conn = _connector()
        with _http(fake):
            offset = _drain(conn, "campaign_report_daily", {})
        requested = _report_requests(fake, "/reports/campaigns")
        assert max(requested) == "2026-12-09"
        assert offset == {"cursor": "2026-12-09", "mode": "done"}

    # --- option validation ------------------------------------------------------

    @pytest.mark.parametrize(
        "options, option_name",
        [
            ({"window_days": "0"}, "window_days"),
            ({"window_days": "three"}, "window_days"),
            ({"lookback_window": "31"}, "lookback_window"),
            ({"lookback_window": "0"}, "lookback_window"),
            ({"max_records_per_batch": "abc"}, "max_records_per_batch"),
            ({"timezone": "PST"}, "timezone"),
            ({"start_date": "01/02/2026"}, "start_date"),
            ({"start_date": "2026-12-10"}, "start_date"),
        ],
    )
    def test_invalid_option_error_names_the_option(self, options, option_name):
        conn = _connector()
        with pytest.raises(ValueError, match=f"'{option_name}'"):
            conn.read_table("campaign_report_daily", {}, options)

    # --- max_records_per_batch and keyword reports -----------------------------

    def test_keyword_batch_stops_after_a_campaign_and_resumes_after_it(self):
        fake = _FakeApple(_report_route([1, 2, 3], deleted_ids=(4,), keywords_per_campaign=2))
        conn = _connector()
        options = {"max_records_per_batch": "2"}
        with _http(fake):
            first_iter, first = conn.read_table("keyword_report_daily", {}, options)
            first_rows = list(first_iter)
            second_iter, second = conn.read_table("keyword_report_daily", first, options)
            list(second_iter)
            third_iter, third = conn.read_table("keyword_report_daily", second, options)
            list(third_iter)

        assert {r["campaignId"] for r in first_rows} == {1}
        assert first == {"cursor": "2026-09-09", "mode": "resume", "campaign_id": 1}
        assert second == {"cursor": "2026-09-09", "mode": "resume", "campaign_id": 2}
        assert third == {"cursor": "2026-09-10", "mode": "resume"}
        queried = {int(path.split("/")[3]) for _, path, _, _ in fake.calls if "/keywords" in path}
        assert 4 not in queried, "deleted campaigns must not be queried for keywords"

    def test_keyword_campaign_without_keywords_is_skipped(self):
        def route(method, path, body, headers):
            if path.endswith("/keywords") and path.split("/")[3] == "2":
                return _Response(400, text="CAMPAIGN DOES NOT CONTAIN KEYWORD")
            return _report_route([1, 2])(method, path, body, headers)

        fake = _FakeApple(route)
        conn = _connector()
        with _http(fake):
            iterator, offset = conn.read_table(
                "keyword_report_daily", {"cursor": "2026-12-08", "mode": "resume"}, {}
            )
            records = list(iterator)
        assert {r["campaignId"] for r in records} == {1}
        assert offset == {"cursor": "2026-12-09", "mode": "done"}

    # --- error handling ---------------------------------------------------------

    def test_campaign_report_404_raises(self):
        def route(method, path, body, headers):
            if path == "/reports/campaigns":
                return _Response(404, text="not found")
            return _report_route([1001])(method, path, body, headers)

        conn = _connector()
        with _http(_FakeApple(route)):
            with pytest.raises(RuntimeError, match="404"):
                conn.read_table("campaign_report_daily", {}, {})

    def test_keyword_report_404_without_marker_raises(self):
        def route(method, path, body, headers):
            if path.endswith("/keywords"):
                return _Response(404, text="no such path")
            return _report_route([1001])(method, path, body, headers)

        conn = _connector()
        with _http(_FakeApple(route)):
            with pytest.raises(RuntimeError, match="404"):
                conn.read_table("keyword_report_daily", {}, {})

    def test_campaigns_list_404_raises(self):
        def route(method, path, body, headers):
            return _Response(404, text="gone")

        conn = _connector()
        with _http(_FakeApple(route)):
            iterator, _ = conn.read_table("campaigns", {}, {})
            with pytest.raises(RuntimeError, match="404"):
                list(iterator)

    def test_child_list_404_is_skipped(self):
        def route(method, path, body, headers):
            if method == "GET" and path == "/campaigns":
                return _Response(200, {"data": [{"id": 1001}]})
            return _Response(404, text="deleted parent")

        conn = _connector()
        with _http(_FakeApple(route)):
            iterator, _ = conn.read_table("ad_groups", {}, {})
            assert list(iterator) == []

    def test_401_refreshes_the_token_and_retries(self):
        seen_tokens = []

        def route(method, path, body, headers):
            token = headers["Authorization"].split(" ", 1)[1]
            seen_tokens.append(token)
            if token == "token-1":
                return _Response(401, text="expired")
            return _Response(200, {"data": [{"id": 1001}]})

        fake = _FakeApple(route)
        conn = _connector()
        with _http(fake):
            iterator, _ = conn.read_table("campaigns", {}, {})
            records = list(iterator)
        assert seen_tokens == ["token-1", "token-2"]
        assert fake.token_calls == 2
        assert [r["id"] for r in records] == [1001]

    def test_connection_error_is_retried_with_backoff(self):
        attempts = []

        def route(method, path, body, headers):
            attempts.append(path)
            if len(attempts) == 1:
                raise requests.exceptions.ConnectionError("reset")
            return _Response(200, {"data": [{"id": 1001}]})

        conn = _connector()
        with _http(_FakeApple(route)) as sleep:
            iterator, _ = conn.read_table("campaigns", {}, {})
            list(iterator)
        assert len(attempts) == 2
        sleep.assert_called_once_with(connector_module.INITIAL_BACKOFF)

    def test_retry_after_header_is_honored(self):
        attempts = []

        def route(method, path, body, headers):
            attempts.append(path)
            if len(attempts) == 1:
                return _Response(429, text="slow down", headers={"Retry-After": "7"})
            return _Response(200, {"data": [{"id": 1001}]})

        conn = _connector()
        with _http(_FakeApple(route)) as sleep:
            iterator, _ = conn.read_table("campaigns", {}, {})
            list(iterator)
        sleep.assert_called_once_with(7.0)

    def test_token_error_includes_the_response_body(self):
        def post(url, **kwargs):
            return _Response(401, text="invalid_client: unknown client")

        conn = _connector()
        with mock.patch.object(connector_module.requests, "post", side_effect=post):
            iterator, _ = conn.read_table("campaigns", {}, {})
            with pytest.raises(RuntimeError, match="invalid_client"):
                list(iterator)

    # --- row shaping -------------------------------------------------------------

    def test_report_orderby_only_uses_grouped_fields(self):
        fake = _FakeApple(_report_route([1001]))
        conn = _connector()
        with _http(fake):
            list(conn.read_table("campaign_report_daily", {}, {})[0])
        bodies = [body for _, path, body, _ in fake.calls if path == "/reports/campaigns"]
        assert bodies
        for body in bodies:
            order_fields = {entry["field"] for entry in body["selector"]["orderBy"]}
            assert order_fields <= set(body["groupBy"])

    def test_empty_struct_values_become_null_so_spark_rows_convert(self):
        fake = _FakeApple(_report_route([1001], keywords_per_campaign=1))
        conn = _connector()
        with _http(fake):
            records = list(conn.read_table("keyword_report_daily", {}, {})[0])
        assert records
        assert records[0]["insights"] == {"bidRecommendation": None}

    def test_dedupe_keeps_the_first_row_per_key(self):
        rows = [{"id": 1, "v": "first"}, {"id": 1, "v": "second"}, {"id": 2, "v": "x"}]
        assert list(_dedupe(rows, ("id",))) == [{"id": 1, "v": "first"}, {"id": 2, "v": "x"}]

    def test_elements_for_day_keeps_only_the_requested_day(self):
        row = {"granularity": [{"date": "2026-12-07"}, {"date": "2026-12-08"}]}
        assert _elements_for_day(row, date(2026, 12, 8)) == [{"date": "2026-12-08"}]
