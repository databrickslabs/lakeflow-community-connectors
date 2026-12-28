# pylint: disable=protected-access,redefined-outer-name,missing-function-docstring,too-few-public-methods,use-implicit-booleaness-not-comparison
"""Branch-level tests for the YouTube Analytics connector with a recording fake."""

from datetime import date, timedelta

import pytest
import requests

from databricks.labs.community_connector.sources.youtube_analytics import youtube_analytics as mod
from databricks.labs.community_connector.sources.youtube_analytics.youtube_analytics import (
    YoutubeAnalyticsLakeflowConnect,
)

OPTIONS = {"client_id": "id", "client_secret": "secret", "refresh_token": "rt"}


class FakeResponse:
    def __init__(self, status=200, body=None, headers=None, text=None):
        self.status_code = status
        self._body = body if body is not None else {}
        self.headers = headers or {}
        self.text = text if text is not None else str(self._body)

    def json(self):
        return self._body


class FakeApi:
    """Routes by URL, records every call's params, and serves rows by date."""

    def __init__(self, videos=("v1", "v2"), first_day=None):
        self.calls = []
        self.videos = list(videos)
        self.queue = []  # responses served before normal routing
        self.first_day = first_day

    def __call__(self, method, url, params=None, data=None, headers=None, timeout=None):
        self.calls.append({"method": method, "url": url, "params": dict(params or {}),
                           "data": data, "headers": headers, "timeout": timeout})
        if self.queue:
            item = self.queue.pop(0)
            if isinstance(item, Exception):
                raise item
            return item
        if url == mod.TOKEN_URL:
            return FakeResponse(body={"access_token": "tok"})
        if url.endswith("/channels"):
            return FakeResponse(body={"items": [{"id": "UC1", "contentDetails": {
                "relatedPlaylists": {"uploads": "UU1"}}}]})
        if url.endswith("/playlistItems"):
            if params.get("pageToken") == "p2":
                return FakeResponse(body={"items": [{"contentDetails": {"videoId": "v2"}}]})
            return FakeResponse(body={
                "items": [{"contentDetails": {"videoId": "v1"}}], "nextPageToken": "p2"})
        return self._report(params)

    def _report(self, params):
        start = date.fromisoformat(params["startDate"])
        end = date.fromisoformat(params["endDate"])
        by_video = "video" in params["dimensions"]
        ids = params["filters"][len("video=="):].split(",") if by_video else [None]
        rows = []
        day = max(start, self.first_day) if self.first_day else start
        while day <= end:
            for vid in ids:
                row = ([vid] if by_video else []) + [day.isoformat()]
                rows.append(row + [1, 2.0])
            day += timedelta(days=1)
        idx = int(params["startIndex"]) - 1
        page = rows[idx: idx + 3]  # tiny pages exercise startIndex paging
        names = params["dimensions"].split(",") + ["views", "likes"]
        body = {"columnHeaders": [{"name": n} for n in names]}
        if page:
            body["rows"] = page
        return FakeResponse(body=body)

    def report_calls(self):
        return [c for c in self.calls if c["url"] == mod.ANALYTICS_URL]


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    sleeps = []
    monkeypatch.setattr(mod.time, "sleep", sleeps.append)
    return sleeps


@pytest.fixture
def api(monkeypatch):
    fake = FakeApi()
    monkeypatch.setattr(mod.requests, "request", fake)
    return fake


def _connector(**extra):
    return YoutubeAnalyticsLakeflowConnect({**OPTIONS, **extra})


def _days(rows):
    return [r["day"] for r in rows]


def test_missing_connection_option():
    with pytest.raises(ValueError, match="client_secret"):
        YoutubeAnalyticsLakeflowConnect({"client_id": "a", "refresh_token": "b"})


def test_unknown_table():
    with pytest.raises(ValueError):
        _connector().get_table_schema("nope", {})


def test_channel_first_read_params_and_rows(api):
    conn = _connector()
    today = conn._init_date
    rows, offset = conn.read_table(
        "channel_daily_metrics", {}, {"start_date": (today - timedelta(days=5)).isoformat(),
                                      "window_days": "30"})
    rows = list(rows)
    assert len(rows) == 6
    assert rows[0]["channel_id"] == "UC1"
    first = api.report_calls()[0]["params"]
    assert first["ids"] == "channel==MINE"
    assert first["startDate"] == (today - timedelta(days=5)).isoformat()
    assert first["endDate"] == today.isoformat()
    assert first["dimensions"] == "day" and first["sort"] == "day"
    assert first["metrics"].startswith("views,engagedViews")
    assert "filters" not in first
    # paging followed startIndex 1, 4, 7...
    assert [c["params"]["startIndex"] for c in api.report_calls()][:3] == ["1", "4", "7"]
    assert offset["cursor"] == rows[-1]["day"]
    assert api.calls[0]["url"] == mod.TOKEN_URL
    assert api.calls[1]["headers"]["Authorization"] == "Bearer tok"


def test_explicit_channel_id_sent(api):
    conn = _connector(channel_id="UCabc")
    list(conn.read_table("channel_daily_metrics", {}, {"start_date": conn._init_date.isoformat()})[0])
    channels = [c for c in api.calls if c["url"].endswith("/channels")][0]["params"]
    assert channels["id"] == "UCabc" and "mine" not in channels
    assert api.report_calls()[0]["params"]["ids"] == "channel==UCabc"


def test_video_params_and_listing(api):
    conn = _connector()
    today = conn._init_date
    rows, _ = conn.read_table("video_daily_metrics", {},
                              {"start_date": (today - timedelta(days=1)).isoformat()})
    rows = list(rows)
    params = api.report_calls()[0]["params"]
    assert params["dimensions"] == "video,day"
    assert params["filters"] == "video==v1,v2"
    assert params["sort"] == "day,video"
    assert {r["video"] for r in rows} == {"v1", "v2"}
    assert _days(rows) == sorted(_days(rows))
    assert [c["params"].get("pageToken") for c in api.calls if c["url"].endswith("/playlistItems")] \
        == [None, "p2"]


def test_video_ids_chunked(api, monkeypatch):
    monkeypatch.setattr(mod, "MAX_VIDEO_IDS_PER_QUERY", 1)
    conn = _connector()
    list(conn.read_table("video_daily_metrics", {},
                         {"start_date": conn._init_date.isoformat()})[0])
    filters = {c["params"]["filters"] for c in api.report_calls()}
    assert filters == {"video==v1", "video==v2"}


def test_window_advances_and_lookback_applied_once(api):
    conn = _connector()
    today = conn._init_date
    opts = {"start_date": (today - timedelta(days=9)).isoformat(), "window_days": "4",
            "lookback_days": "2"}
    _, off1 = conn.read_table("channel_daily_metrics", {}, opts)
    assert off1["cursor"] == (today - timedelta(days=6)).isoformat()
    # Same trigger: continue right after the cursor, no lookback again.
    api.calls.clear()
    _, off2 = conn.read_table("channel_daily_metrics", off1, opts)
    assert api.report_calls()[0]["params"]["startDate"] == (today - timedelta(days=5)).isoformat()
    # A new trigger (fresh instance) re-reads the lookback days once.
    api.calls.clear()
    fresh = _connector()
    fresh.read_table("channel_daily_metrics", off2, opts)
    assert api.report_calls()[0]["params"]["startDate"] == \
        (date.fromisoformat(off2["cursor"]) - timedelta(days=2)).isoformat()


def test_terminates_when_caught_up(api):
    conn = _connector()
    today = conn._init_date
    opts = {"start_date": (today - timedelta(days=3)).isoformat()}
    _, off = conn.read_table("channel_daily_metrics", {}, opts)
    rows, off2 = conn.read_table("channel_daily_metrics", off, opts)  # lookback re-read
    list(rows)
    rows3, off3 = conn.read_table("channel_daily_metrics", off2, opts)
    assert list(rows3) == [] and off3 == off2
    # Cursor already past init day: no API call at all.
    api.calls.clear()
    future = {"cursor": (today + timedelta(days=1)).isoformat()}
    fresh = _connector()
    fresh._lookback_applied.add("channel_daily_metrics")
    future = {"cursor": today.isoformat()}
    rows4, off4 = fresh.read_table("channel_daily_metrics", future, opts)
    assert list(rows4) == [] and off4 == future and api.report_calls() == []


def test_lookback_reread_changes_offset_as_of(api):
    conn = _connector()
    today = conn._init_date
    start = {"cursor": (today - timedelta(days=1)).isoformat(), "as_of": "2000-01-01"}
    rows, off = conn.read_table("channel_daily_metrics", start, {"lookback_days": "3"})
    assert len(list(rows)) == 5
    assert off != start and off["as_of"] == conn._as_of


def test_empty_final_window_returns_start_offset(api):
    api.first_day = date.today() + timedelta(days=10)
    conn = _connector()
    rows, off = conn.read_table("channel_daily_metrics", {}, {"start_date": conn._init_date.isoformat()})
    assert list(rows) == [] and off == {}


def test_empty_non_final_window_advances(api):
    api.first_day = date.today() + timedelta(days=10)
    conn = _connector()
    today = conn._init_date
    rows, off = conn.read_table("channel_daily_metrics", {}, {
        "start_date": (today - timedelta(days=10)).isoformat(), "window_days": "3"})
    assert list(rows) == []
    assert off["cursor"] == (today - timedelta(days=8)).isoformat()


def test_cap_cuts_only_at_day_boundary(api):
    conn = _connector()
    today = conn._init_date
    opts = {"start_date": (today - timedelta(days=3)).isoformat(), "max_records_per_batch": "3"}
    rows, off = conn.read_table("video_daily_metrics", {}, opts)
    rows = list(rows)
    # 2 videos per day: cap 3 lands mid-day, so the whole second day is kept.
    assert len(rows) == 4
    assert off["cursor"] == rows[-1]["day"] == (today - timedelta(days=2)).isoformat()
    # The deferred days are read by the next call, not dropped.
    rest, _ = conn.read_table("video_daily_metrics", off, opts)
    assert (today - timedelta(days=1)).isoformat() in _days(list(rest))


def test_cap_cut_before_saved_cursor_resumes_from_cut(api):
    conn = _connector()
    today = conn._init_date
    start = {"cursor": (today - timedelta(days=1)).isoformat(), "as_of": "2000-01-01"}
    opts = {"lookback_days": "3", "max_records_per_batch": "3"}
    rows, off = conn.read_table("video_daily_metrics", start, opts)
    rows = list(rows)
    cut = today - timedelta(days=3)
    assert api.report_calls()[0]["params"]["startDate"] == (today - timedelta(days=4)).isoformat()
    assert _days(rows)[-1] == cut.isoformat() and "_day" not in rows[0]
    assert off["cursor"] == cut.isoformat()  # before the saved cursor
    api.calls.clear()
    rest, _ = conn.read_table("video_daily_metrics", off, opts)
    assert api.report_calls()[0]["params"]["startDate"] == (cut + timedelta(days=1)).isoformat()
    assert (today - timedelta(days=2)).isoformat() in _days(list(rest))


def test_cap_not_applied_when_unset_or_not_exceeded(api):
    conn = _connector()
    today = conn._init_date
    rows, _ = conn.read_table("channel_daily_metrics", {}, {
        "start_date": (today - timedelta(days=3)).isoformat(), "max_records_per_batch": "100"})
    assert len(list(rows)) == 4


@pytest.mark.parametrize("opts", [{"window_days": "0"}, {"lookback_days": "x"},
                                  {"start_date": "01/02/2024"}, {"max_records_per_batch": "-1"}])
def test_bad_options(api, opts):
    with pytest.raises(ValueError):
        _connector().read_table("channel_daily_metrics", {}, opts)


def test_bad_offset_cursor(api):
    with pytest.raises(ValueError):
        _connector().read_table("channel_daily_metrics", {"cursor": "2024-01-01T00:00:00Z"}, {})


def test_401_refreshes_without_consuming_retries(api):
    conn = _connector()
    conn._access_token = "stale"
    api.queue = [FakeResponse(401, text="expired")]
    list(conn.read_table("channel_daily_metrics", {}, {"start_date": conn._init_date.isoformat()})[0])
    tokens = [c for c in api.calls if c["url"] == mod.TOKEN_URL]
    assert len(tokens) == 1
    assert api.calls[0]["headers"]["Authorization"] == "Bearer stale"


def test_429_honors_retry_after(api, no_sleep):
    conn = _connector()
    conn._access_token = "tok"
    api.queue = [FakeResponse(429, headers={"Retry-After": "7"}, text="slow"), FakeResponse()]
    conn._send("GET", mod.ANALYTICS_URL, params={})
    assert no_sleep == [7.0]


def test_5xx_backoff_with_jitter_then_giveup(api, no_sleep):
    conn = _connector()
    conn._access_token = "tok"
    api.queue = [FakeResponse(503, text="x" * 1000) for _ in range(mod.MAX_RETRIES + 1)]
    with pytest.raises(RuntimeError) as exc:
        conn._send("GET", mod.ANALYTICS_URL, params={})
    assert len(no_sleep) == mod.MAX_RETRIES
    assert no_sleep[1] >= 2.0
    assert len(str(exc.value)) < 600  # error body is truncated


def test_403_rate_limit_retried_but_other_403_fails(api, no_sleep):
    conn = _connector()
    conn._access_token = "tok"
    limited = {"error": {"errors": [{"reason": "rateLimitExceeded"}]}}
    api.queue = [FakeResponse(403, body=limited), FakeResponse()]
    conn._send("GET", mod.ANALYTICS_URL, params={})
    assert len(no_sleep) == 1
    api.queue = [FakeResponse(403, body={"error": {"errors": [{"reason": "forbidden"}]}})]
    with pytest.raises(RuntimeError, match="HTTP 403"):
        conn._send("GET", mod.ANALYTICS_URL, params={})
    assert len(no_sleep) == 1


def test_non_json_403_is_not_retried(api):
    class BadJson(FakeResponse):
        def json(self):
            raise ValueError("no json")

    conn = _connector()
    conn._access_token = "tok"
    api.queue = [BadJson(403, text="nope")]
    with pytest.raises(RuntimeError):
        conn._send("GET", mod.ANALYTICS_URL, params={})


def test_400_fails_immediately(api, no_sleep):
    conn = _connector()
    conn._access_token = "tok"
    api.queue = [FakeResponse(400, text="The query is not supported")]
    with pytest.raises(RuntimeError, match="not supported"):
        conn._send("GET", mod.ANALYTICS_URL, params={})
    assert no_sleep == [] and len(api.calls) == 1


def test_connection_error_retried_then_raised(api, no_sleep):
    conn = _connector()
    conn._access_token = "tok"
    api.queue = [requests.ConnectionError("boom"), FakeResponse()]
    conn._send("GET", mod.ANALYTICS_URL, params={})
    assert len(no_sleep) == 1
    api.queue = [requests.Timeout("t")] * (mod.MAX_RETRIES + 1)
    with pytest.raises(RuntimeError) as exc:
        conn._send("GET", mod.ANALYTICS_URL, params={})
    assert isinstance(exc.value.__cause__, requests.Timeout)


def test_token_response_without_access_token(api):
    api.queue = [FakeResponse(200, body={})]
    with pytest.raises(RuntimeError, match="access_token"):
        _connector()._refresh_access_token()


def test_no_channel_found(api):
    api.queue = [FakeResponse(200, body={"token": 1, "access_token": "t"}),
                 FakeResponse(200, body={"items": []})]
    with pytest.raises(RuntimeError, match="No channel"):
        _connector()._resolve_channel()


def test_video_table_without_videos(api):
    api.videos = []
    conn = _connector()
    conn._channel_id = "UC1"
    conn._video_ids = []
    rows, _ = conn.read_table("video_daily_metrics", {}, {"start_date": conn._init_date.isoformat()})
    assert list(rows) == [] and api.report_calls() == []


def test_same_day_lookback_reread_with_unchanged_cursor_still_changes_offset(api):
    today = date.today()
    first = _connector()
    start = {"cursor": today.isoformat(), "as_of": first._as_of}
    second = _connector()  # a later trigger on the same UTC day
    rows, off = second.read_table("channel_daily_metrics", start, {"lookback_days": "2"})
    assert len(list(rows)) == 3
    assert off["cursor"] == start["cursor"] and off != start
    # Within the trigger the next call has nothing new and the offset is unchanged.
    rows2, off2 = second.read_table("channel_daily_metrics", off, {"lookback_days": "2"})
    assert list(rows2) == [] and off2 == off


def test_cap_fetches_day_by_day_and_stops_early(api):
    conn = _connector()
    today = conn._init_date
    opts = {"start_date": (today - timedelta(days=20)).isoformat(), "max_records_per_batch": "4",
            "window_days": "30"}
    rows, off = conn.read_table("video_daily_metrics", {}, opts)
    rows = list(rows)
    reports = api.report_calls()
    assert len(rows) == 4  # two videos x two days
    assert all(c["params"]["startDate"] == c["params"]["endDate"] for c in reports)
    assert {c["params"]["startDate"] for c in reports} == {
        (today - timedelta(days=20)).isoformat(), (today - timedelta(days=19)).isoformat()}
    assert off["cursor"] == (today - timedelta(days=19)).isoformat()


def test_multi_video_400_falls_back_to_single_video_queries(api):
    conn = _connector()
    conn._access_token, conn._channel_id, conn._video_ids = "tok", "UC1", ["v1", "v2"]
    api.queue = [FakeResponse(400, text="The query is not supported")]
    today = conn._init_date
    rows, _ = conn.read_table("video_daily_metrics", {}, {"start_date": today.isoformat()})
    rows = list(rows)
    reports = api.report_calls()
    assert reports[0]["params"]["dimensions"] == "video,day"
    assert reports[0]["params"]["filters"] == "video==v1,v2"
    singles = [c["params"] for c in reports[1:] if c["params"]["startIndex"] == "1"]
    assert [(p["dimensions"], p["filters"], p["sort"]) for p in singles] == [
        ("day", "video==v1", "day"), ("day", "video==v2", "day")]
    assert {r["video"] for r in rows} == {"v1", "v2"}
    assert all(r["channel_id"] == "UC1" for r in rows)
    # Later reads go straight to per-video queries.
    api.calls.clear()
    list(conn.read_table("video_daily_metrics", {}, {"start_date": today.isoformat()})[0])
    assert all(c["params"]["dimensions"] == "day" for c in api.report_calls())


def test_multi_video_non_400_error_is_not_swallowed(api):
    conn = _connector()
    conn._access_token, conn._channel_id, conn._video_ids = "tok", "UC1", ["v1"]
    api.queue = [FakeResponse(403, body={"error": {"errors": [{"reason": "forbidden"}]}})]
    with pytest.raises(mod.YoutubeApiError) as exc:
        conn.read_table("video_daily_metrics", {}, {"start_date": conn._init_date.isoformat()})
    assert exc.value.status_code == 403 and not conn._single_video_mode


def test_page_size_sent(api):
    conn = _connector()
    list(conn.read_table("channel_daily_metrics", {}, {"start_date": conn._init_date.isoformat()})[0])
    assert api.report_calls()[0]["params"]["maxResults"] == str(mod.ANALYTICS_PAGE_SIZE)
