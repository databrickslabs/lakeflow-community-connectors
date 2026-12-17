import json
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict
from unittest import mock

import pytest
import requests

from databricks.labs.community_connector.sources.google_ad_manager import google_ad_manager as gam
from databricks.labs.community_connector.sources.google_ad_manager.google_ad_manager import (
    GoogleAdManagerLakeflowConnect,
)
from tests.unit.sources.test_suite import LakeflowConnectTests


def _build_simulator_creds() -> Dict[str, Any]:
    """Stand-in connection options; the simulator never validates them."""
    return {
        "network_code": "21700000",
        "client_id": "sim-client-id",
        "client_secret": "sim-client-secret",
        "refresh_token": "sim-refresh-token",
    }


class TestGoogleAdManagerConnector(LakeflowConnectTests):
    connector_class = GoogleAdManagerLakeflowConnect
    simulator_source = "google_ad_manager"
    sample_records = 10
    # Stand-in creds; the simulator never validates them.
    replay_config = {
        "network_code": "21700000",
        "client_id": "sim-client-id",
        "client_secret": "sim-client-secret",
        "refresh_token": "sim-refresh-token",
    }
    table_configs = {
        t: {"page_size": "2", "max_records_per_batch": "3"}
        for t in ("orders", "line_items", "ad_units", "placements", "companies")
    }


# ----------------------------------------------------------------------
# Connector-specific tests (fake _call records the params it receives)
# ----------------------------------------------------------------------


def _ts(i: int) -> str:
    return (datetime(2024, 1, 1, tzinfo=timezone.utc) + timedelta(hours=i)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )


def _make_connector() -> GoogleAdManagerLakeflowConnect:
    return GoogleAdManagerLakeflowConnect(_build_simulator_creds())


class FakeList:
    """Serves ``records`` (sorted by updateTime) in pages, recording every call."""

    def __init__(self, records, page_size=2, key="orders"):
        self.records = records
        self.page_size = page_size
        self.key = key
        self.calls = []

    def __call__(self, method, path, params=None, body=None):
        self.calls.append({"method": method, "path": path, "params": dict(params)})
        recs = self.records
        flt = params.get("filter")
        if flt:
            lower = flt.split('"')[1]
            recs = [r for r in recs if r["updateTime"] >= lower]
        start = int(params.get("pageToken", 0))
        page = recs[start : start + self.page_size]
        body = {self.key: page}
        if start + self.page_size < len(recs):
            body["nextPageToken"] = str(start + self.page_size)
        return body


def _drain(connector, table, options, fake):
    """Call read_table until the offset stops moving; return (rows, offsets)."""
    rows, offsets, offset = [], [], {}
    with mock.patch.object(connector, "_call", fake):
        for _ in range(50):
            it, end = connector.read_table(table, offset, options)
            rows.extend(it)
            if end == offset:
                return rows, offsets
            offsets.append(end)
            offset = end
    raise AssertionError("read did not terminate")


def _records(timestamps):
    return [
        {"name": f"networks/123456/orders/{i}", "updateTime": ts, "displayName": f"o{i}"}
        for i, ts in enumerate(timestamps)
    ]


def test_paging_sends_params_and_collects_pages():
    c = _make_connector()
    fake = FakeList(_records([_ts(i) for i in range(5)]))
    with mock.patch.object(c, "_call", fake):
        it, end = c.read_table("orders", {}, {"page_size": "2"})
        rows = list(it)
    assert [r["name"][-1] for r in rows] == list("01234")
    assert end == {"cursor": _ts(4), "ties": 1}
    assert len(fake.calls) == 3
    first = fake.calls[0]
    assert first["path"] == "/v1/networks/21700000/orders"
    assert first["params"]["pageSize"] == "2"
    assert first["params"]["orderBy"] == "updateTime asc"
    assert "filter" not in first["params"]
    assert fake.calls[1]["params"]["pageToken"] == "2"
    assert fake.calls[2]["params"]["pageToken"] == "4"


def test_start_timestamp_option_becomes_filter():
    c = _make_connector()
    fake = FakeList(_records([_ts(i) for i in range(4)]))
    with mock.patch.object(c, "_call", fake):
        it, _ = c.read_table(
            "orders", {}, {"start_timestamp": "2024-01-01T02:00:00+00:00", "page_size": "10"}
        )
        rows = list(it)
    assert fake.calls[0]["params"]["filter"] == f'updateTime >= "{_ts(2)}"'
    assert [r["updateTime"] for r in rows] == [_ts(2), _ts(3)]


def test_resume_cursor_becomes_filter():
    c = _make_connector()
    fake = FakeList(_records([_ts(i) for i in range(4)]))
    with mock.patch.object(c, "_call", fake):
        it, end = c.read_table("orders", {"cursor": _ts(1)}, {})
        rows = list(it)
    assert fake.calls[0]["params"]["filter"] == f'updateTime >= "{_ts(1)}"'
    assert len(rows) == 3 and end == {"cursor": _ts(3), "ties": 1}


def test_cap_and_resume_union_equals_corpus_with_ties_at_cut():
    # Records 2,3,4 share a cursor value, so the cut at 3 falls inside that group.
    stamps = [_ts(0), _ts(1), _ts(2), _ts(2), _ts(2), _ts(3), _ts(4), _ts(5)]
    recs = _records(stamps)
    c = _make_connector()
    fake = FakeList(recs, page_size=2)
    rows, offsets = _drain(c, "orders", {"page_size": "2", "max_records_per_batch": "3"}, fake)
    names = [r["name"] for r in rows]
    # Every key present; ties may be re-read on resume (upsert), but nothing is lost.
    assert set(names) == {r["name"] for r in recs}
    assert len(offsets) >= 2
    # The cut never advances the cursor into the middle of a tie group.
    assert offsets[0]["cursor"] == _ts(1)
    assert offsets[-1] == {"cursor": _ts(5), "ties": 1}


def test_complete_groups_defers_trailing_group_and_keeps_paging():
    c = _make_connector()
    recs = _records([_ts(1), _ts(1), _ts(1)])
    start = datetime(2024, 1, 1, 1, tzinfo=timezone.utc)
    assert c._complete_groups(recs, start) == []  # would not move past start
    assert c._complete_groups(recs, None) == []  # all share the last cursor
    recs2 = _records([_ts(1), _ts(2), _ts(2)])
    assert [r["updateTime"] for r in c._complete_groups(recs2, None)] == [_ts(1)]


def test_unsorted_list_raises():
    c = _make_connector()
    fake = FakeList(_records([_ts(3), _ts(1)]))
    with mock.patch.object(c, "_call", fake):
        with pytest.raises(RuntimeError, match="not sorted"):
            c.read_table("orders", {}, {})


def test_missing_update_time_raises():
    c = _make_connector()
    fake = FakeList([{"name": "x"}])
    with mock.patch.object(c, "_call", fake):
        with pytest.raises(RuntimeError, match="no updateTime"):
            c.read_table("orders", {}, {})


def test_cursor_past_init_returns_no_rows():
    c = _make_connector()
    future = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
    fake = FakeList([])
    with mock.patch.object(c, "_call", fake):
        it, end = c.read_table("orders", {"cursor": future}, {})
        assert list(it) == []
    assert end == {"cursor": future}
    assert fake.calls == []


def test_json_fields_are_json_text_not_repr():
    c = _make_connector()
    rec = {
        "name": "n",
        "updateTime": _ts(0),
        "appliedLabels": [{"label": "networks/1/labels/2", "negated": False}],
    }
    fake = FakeList([rec])
    with mock.patch.object(c, "_call", fake):
        it, _ = c.read_table("orders", {}, {})
        row = list(it)[0]
    assert isinstance(row["appliedLabels"], str)
    assert json.loads(row["appliedLabels"]) == rec["appliedLabels"]
    assert "'" not in row["appliedLabels"]


@pytest.mark.parametrize(
    "option,value",
    [
        ("page_size", "abc"),
        ("page_size", "0"),
        ("page_size", "1001"),
        ("max_records_per_batch", "0"),
        ("max_records_per_batch", "x"),
    ],
)
def test_bad_incremental_options_raise_naming_option(option, value):
    c = _make_connector()
    with pytest.raises(ValueError, match=option):
        c.read_table("orders", {}, {option: value})


@pytest.mark.parametrize(
    "options,match",
    [
        ({"start_timestamp": "yesterday"}, "start_timestamp"),
        ({"start_date": "2024/01/01"}, "start_date"),
        ({"lookback_days": "-1"}, "lookback_days"),
        ({"window_days": "0"}, "window_days"),
        ({"window_days": "abc"}, "window_days"),
    ],
)
def test_bad_options_raise(options, match):
    c = _make_connector()
    table = "orders" if "start_timestamp" in options else "delivery_report_daily"
    with pytest.raises(ValueError, match=match):
        c.read_table(table, {}, options)


def test_networks_snapshot_pages():
    c = _make_connector()
    calls = []

    def fake(method, path, params=None, body=None):
        calls.append((path, dict(params)))
        if "pageToken" not in params:
            return {"networks": [{"name": "networks/1"}], "nextPageToken": "t"}
        return {"networks": [{"name": "networks/2"}]}

    with mock.patch.object(c, "_call", fake):
        it, end = c.read_table("networks", {}, {})
        rows = list(it)
    assert [r["name"] for r in rows] == ["networks/1", "networks/2"]
    assert end == {}
    assert calls[0][0] == "/v1/networks" and calls[1][1]["pageToken"] == "t"


# --- delivery_report_daily ---------------------------------------------


def _report_row(day: int):
    return {
        "dimensionValues": [
            {"dateValue": {"year": 2024, "month": 1, "day": day}},
            {"stringValue": "1"},
            {"stringValue": "Order"},
            {"stringValue": "2"},
            {"stringValue": "Line"},
        ],
        "metricValueGroups": [
            {
                "primaryValues": [
                    {"intValue": "10"},
                    {"intValue": "1"},
                    {"doubleValue": 0.1},
                    {"intValue": "5"},
                    {"intValue": "99"},
                ]
            }
        ],
    }


def _report_fake(calls):
    def fake(method, path, params=None, body=None):
        calls.append({"method": method, "path": path, "body": body})
        if path.endswith("/reports"):
            return {"name": "networks/123456/reports/1"}
        if path.endswith(":run"):
            return {"name": "networks/123456/operations/reports/runs/2", "done": False}
        if "/operations/" in path:
            return {
                "done": True,
                "response": {"reportResult": "networks/123456/reports/1/results/3"},
            }
        return {"rows": [_report_row(1)]}

    return fake


def test_report_sends_date_range():
    c = _make_connector()
    calls = []
    with mock.patch.object(c, "_call", _report_fake(calls)), mock.patch.object(
        gam.time, "sleep"
    ):
        it, end = c.read_table(
            "delivery_report_daily",
            {},
            {"start_date": "2024-01-01", "window_days": "3"},
        )
        rows = list(it)
    create = calls[0]["body"]["reportDefinition"]
    assert create["dateRange"]["fixed"]["startDate"] == {"year": 2024, "month": 1, "day": 1}
    assert create["dateRange"]["fixed"]["endDate"] == {"year": 2024, "month": 1, "day": 3}
    assert [c_["path"].split("/")[-1] for c_ in calls][-1].endswith(":fetchRows")
    assert end == {"cursor": "2024-01-03"}
    assert rows[0]["date"] == "2024-01-01" and rows[0]["ad_server_revenue"] == "99"


def test_report_lookback_applied_once_on_resume():
    c = _make_connector()
    calls = []
    with mock.patch.object(c, "_call", _report_fake(calls)), mock.patch.object(gam.time, "sleep"):
        c.read_table("delivery_report_daily", {"cursor": "2024-01-10"}, {"lookback_days": "2"})
        c.read_table("delivery_report_daily", {"cursor": "2024-01-17"}, {"lookback_days": "2"})
    starts = [
        call["body"]["reportDefinition"]["dateRange"]["fixed"]["startDate"]["day"]
        for call in calls
        if call["path"].endswith("/reports")
    ]
    assert starts == [9, 18]  # first read re-reads 2 days; second does not


def test_report_cursor_at_last_day_returns_empty():
    c = _make_connector()
    last = (c._init_date - timedelta(days=1)).isoformat()
    calls = []
    with mock.patch.object(c, "_call", _report_fake(calls)):
        it, end = c.read_table("delivery_report_daily", {"cursor": last}, {})
        assert list(it) == []
    assert end == {"cursor": last} and calls == []


def test_report_polls_until_done_with_backoff():
    c = _make_connector()
    seq = iter([{"name": "op", "done": False}, {"name": "op", "done": False}, {"done": True, "response": {"reportResult": "r"}}])
    with mock.patch.object(c, "_call", lambda *a, **k: next(seq)), mock.patch.object(
        gam.time, "sleep"
    ) as sleep:
        assert c._wait_for_report({"name": "op", "done": False}) == "r"
    assert [s.args[0] for s in sleep.call_args_list] == [5, 10]


def test_report_error_and_timeout_raise():
    c = _make_connector()
    with pytest.raises(RuntimeError, match="Report run failed"):
        c._wait_for_report({"done": True, "error": {"code": 3}})
    with mock.patch.object(gam.time, "monotonic", side_effect=[0, 10**6]):
        with pytest.raises(RuntimeError, match="did not finish"):
            c._wait_for_report({"name": "op", "done": False})


def test_report_row_mismatch_raises():
    with pytest.raises(RuntimeError, match="does not match"):
        GoogleAdManagerLakeflowConnect._report_row(
            {"dimensionValues": [], "metricValueGroups": []}, ["DATE"], ["AD_SERVER_CLICKS"]
        )


def test_report_rows_follow_stored_definition():
    """Rows are mapped by the dimensions/metrics the API stored, not the requested ones."""
    c = _make_connector()
    calls = []
    base = _report_fake(calls)

    def fake(method, path, params=None, body=None):
        if path.endswith("/reports"):
            return {
                "name": "networks/1/reports/1",
                "reportDefinition": {
                    "dimensions": ["DATE", "LINE_ITEM_ID"],
                    "metrics": ["AD_SERVER_CLICKS"],
                },
            }
        if "fetchRows" in path:
            return {
                "rows": [
                    {
                        "dimensionValues": [{"intValue": "20240102"}, {"intValue": "77"}],
                        "metricValueGroups": [{"primaryValues": [{"intValue": "5"}]}],
                    }
                ]
            }
        return base(method, path, params, body)

    with mock.patch.object(c, "_call", fake):
        rows, _ = c.read_table("delivery_report_daily", {}, {"start_date": "2024-01-01"})
    assert list(rows) == [{"date": "2024-01-02", "line_item_id": "77", "ad_server_clicks": "5"}]


# --- HTTP retry behaviour ----------------------------------------------


def _resp(status, headers=None, body=None):
    r = requests.Response()
    r.status_code = status
    r.headers.update(headers or {})
    r._content = json.dumps(body if body is not None else {}).encode()
    return r


def _call_with(c, responses):
    c._session = mock.Mock()
    c._session.request.side_effect = responses
    with mock.patch.object(c, "_token", return_value="tok"), mock.patch.object(
        gam.time, "sleep"
    ) as sleep:
        result = c._call("GET", "/v1/x")
    return result, sleep, c._session.request


def test_429_honours_retry_after_then_succeeds():
    c = _make_connector()
    result, sleep, request = _call_with(
        c, [_resp(429, {"Retry-After": "7"}), _resp(200, body={"ok": 1})]
    )
    assert result == {"ok": 1}
    assert request.call_count == 2
    assert [s.args[0] for s in sleep.call_args_list] == [7.0]


def test_connection_error_is_retried():
    c = _make_connector()
    result, sleep, _ = _call_with(c, [requests.ConnectionError("x"), _resp(200, body={"a": 1})])
    assert result == {"a": 1} and sleep.call_count == 1


def test_retries_are_bounded():
    c = _make_connector()
    with pytest.raises(RuntimeError, match="failed after 5 attempts"):
        _call_with(c, [_resp(503)] * 5)


def test_non_retriable_4xx_raises():
    c = _make_connector()
    with pytest.raises(RuntimeError, match="HTTP 403"):
        _call_with(c, [_resp(403, body={"error": "denied"})])


def test_401_refreshes_token_once():
    c = _make_connector()
    c._session = mock.Mock()
    c._session.request.side_effect = [_resp(401), _resp(200, body={"ok": True})]
    with mock.patch.object(c, "_token", return_value="tok") as token:
        assert c._call("GET", "/v1/x") == {"ok": True}
    assert [call.args for call in token.call_args_list] == [(False,), (True,)]


def test_non_json_body_raises():
    c = _make_connector()
    r = requests.Response()
    r.status_code = 200
    r._content = b"<html>"
    with pytest.raises(RuntimeError, match="non-JSON"):
        _call_with(c, [r])


# --- connection options ------------------------------------------------


def test_connection_option_validation():
    good = _build_simulator_creds()
    with pytest.raises(ValueError, match="network_code"):
        GoogleAdManagerLakeflowConnect({**good, "network_code": "abc"})
    for name in ("client_id", "client_secret", "refresh_token"):
        with pytest.raises(ValueError, match=name):
            GoogleAdManagerLakeflowConnect({**good, name: ""})


def test_token_exchange_and_reuse():
    c = _make_connector()
    c._session = mock.Mock()
    c._session.request.return_value = _resp(200, body={"access_token": "abc", "expires_in": 3600})
    assert c._token() == "abc"
    assert c._token() == "abc"  # cached: no second exchange
    assert c._session.request.call_count == 1
    method, url = c._session.request.call_args.args
    assert (method, url) == ("POST", gam._TOKEN_URL)
    assert c._session.request.call_args.kwargs["data"] == {
        "grant_type": "refresh_token",
        "client_id": "sim-client-id",
        "client_secret": "sim-client-secret",
        "refresh_token": "sim-refresh-token",
    }
    c._token(force_refresh=True)
    assert c._session.request.call_count == 2


def test_token_failure_raises_without_body():
    c = _make_connector()
    c._session = mock.Mock()
    c._session.request.return_value = _resp(400, body={"error": "invalid_grant", "secret": "x"})
    with pytest.raises(RuntimeError, match="HTTP 400: invalid_grant") as info:
        c._token()
    assert "secret" not in str(info.value)


def _paged_report_fake(pages, calls):
    """Report fake: fetchRows serves ``pages`` (lists of day numbers) with page tokens."""
    base = _report_fake([])

    def fake(method, path, params=None, body=None):
        calls.append({"method": method, "path": path, "params": dict(params or {}), "body": body})
        if "fetchRows" in path:
            index = int((params or {}).get("pageToken", "0"))
            out = {"rows": [_report_row(d) for d in pages[index]]}
            if index + 1 < len(pages):
                out["nextPageToken"] = str(index + 1)
            return out
        return base(method, path, params, body)

    return fake


def test_report_cap_cuts_at_day_boundary_and_resumes_without_new_report():
    c = _make_connector()
    calls = []
    opts = {"start_date": "2024-01-01", "window_days": "5", "max_records_per_batch": "2"}
    with mock.patch.object(c, "_call", _paged_report_fake([[1, 1, 2], [2, 3]], calls)):
        rows, end = c.read_table("delivery_report_daily", {}, opts)
        # day 1 (2 rows) reaches the cap; day 2 is deferred, not dropped
        assert [r["date"] for r in rows] == ["2024-01-01", "2024-01-01"]
        assert end == {"cursor": "2024-01-01"}
        rows, end = c.read_table("delivery_report_daily", end, opts)
        assert [r["date"] for r in rows] == ["2024-01-02", "2024-01-02"]
        assert end == {"cursor": "2024-01-02"}
        rows, end = c.read_table("delivery_report_daily", end, opts)
        assert [r["date"] for r in rows] == ["2024-01-03"]
        assert end == {"cursor": "2024-01-05"}
    creates = [x for x in calls if x["method"] == "POST" and x["path"].endswith("/reports")]
    assert len(creates) == 1  # later batches resumed the same report
    assert creates[0]["body"]["reportDefinition"]["sorts"]
    fetches = [x for x in calls if "fetchRows" in x["path"]]
    assert all(x["params"]["pageSize"] == "2" for x in fetches)


def test_report_rows_must_be_sorted_by_date():
    c = _make_connector()
    with mock.patch.object(c, "_call", _paged_report_fake([[2, 1]], [])):
        with pytest.raises(RuntimeError, match="not sorted"):
            c.read_table("delivery_report_daily", {}, {"start_date": "2024-01-01"})


def test_late_committed_row_at_cursor_time_is_emitted():
    c = _make_connector()
    stamps = [_ts(0), _ts(1), _ts(1)]
    fake = FakeList(_records(stamps))
    with mock.patch.object(c, "_call", fake):
        # The previous batch saw one row at _ts(1); a second one has since appeared.
        rows, end = c.read_table("orders", {"cursor": _ts(1), "ties": 1}, {})
        assert len(list(rows)) == 2 and end == {"cursor": _ts(1), "ties": 2}
        rows, end2 = c.read_table("orders", end, {})
        assert list(rows) == [] and end2 == end
