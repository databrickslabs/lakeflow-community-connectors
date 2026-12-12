"""Focused tests: params reaching the ClickUp API, pagination and retry branches."""

import pytest

from databricks.labs.community_connector.sources.clickup import clickup as mod
from databricks.labs.community_connector.sources.clickup.clickup import ClickupLakeflowConnect


class Calls(list):
    routes: dict
    sleeps: list


class FakeResp:
    def __init__(self, status=200, body=None, headers=None):
        self.status_code = status
        self._body = body or {}
        self.headers = headers or {}
        self.text = "err"

    def json(self):
        return self._body


@pytest.fixture
def calls(monkeypatch):
    rec = Calls()
    routes = {}

    def fake_get(url, headers=None, params=None, timeout=None):
        path = url[len(mod.API_BASE):]
        rec.append((path, dict(params or {}), headers))
        handler = routes.get(path)
        return handler() if handler else FakeResp(body={})

    monkeypatch.setattr(mod.requests, "get", fake_get)
    rec.sleeps = []
    monkeypatch.setattr(mod.time, "sleep", rec.sleeps.append)
    rec.routes = routes
    return rec


def _conn():
    return ClickupLakeflowConnect({"api_token": "pk_x"})


def test_token_required():
    with pytest.raises(ValueError):
        ClickupLakeflowConnect({})


def test_auth_header_sent(calls):
    list(_conn().read_table("teams", {}, {})[0])
    assert calls[0][0] == "/team"
    assert calls[0][2] == {"Authorization": "pk_x"}


@pytest.mark.parametrize("opt,expected", [({}, ["false"]), ({"include_archived": "true"}, ["false", "true"])])
def test_spaces_archived_param(calls, opt, expected):
    calls.routes["/team"] = lambda: FakeResp(body={"teams": [{"id": "t1"}]})
    list(_conn().read_table("spaces", {}, opt)[0])
    sent = [p["archived"] for path, p, _ in calls if path == "/team/t1/space"]
    assert sent == expected


def _task_routes(calls, tasks):
    calls.routes["/team"] = lambda: FakeResp(body={"teams": [{"id": "t1"}]})
    calls.routes["/team/t1/space"] = lambda: FakeResp(body={"spaces": [{"id": "s1"}]})
    calls.routes["/space/s1/list"] = lambda: FakeResp(body={"lists": [{"id": "l1"}]})
    calls.routes["/list/l1/task"] = lambda: FakeResp(body={"tasks": tasks, "last_page": True})


def _task_params(calls):
    return [p for path, p, _ in calls if path == "/list/l1/task"]


def test_tasks_params_initial_and_incremental(calls):
    _task_routes(calls, [{"id": "a", "date_updated": "1700000000000"}])
    conn = _conn()
    rows, offset = conn.read_table("tasks", {}, {})
    assert len(list(rows)) == 1
    assert offset == {"cursor": 1700000000000, "run": conn._init_ts}
    base = {"include_closed": "true", "subtasks": "true", "page": "0"}
    assert _task_params(calls) == [{**base, "archived": "false"}, {**base, "archived": "true"}]

    # Same run: resume exactly at the cursor, no lookback.
    calls.clear()
    conn.read_table("tasks", offset, {"lookback_seconds": "10"})
    assert {p["date_updated_gt"] for p in _task_params(calls)} == {"1700000000000"}

    # A later run: the lookback is applied once.
    calls.clear()
    conn.read_table("tasks", {"cursor": 1700000000000, "run": 1}, {"lookback_seconds": "10"})
    assert {p["date_updated_gt"] for p in _task_params(calls)} == {str(1700000000000 - 10_000)}


def test_tasks_start_timestamp_option(calls):
    _task_routes(calls, [])
    _conn().read_table("tasks", {}, {"start_timestamp": "1700000000000"})
    assert {p["date_updated_gt"] for p in _task_params(calls)} == {"1700000000000"}


def test_tasks_paginates(monkeypatch, calls):
    monkeypatch.setattr(mod, "TASKS_PAGE_SIZE", 2)
    _task_routes(calls, [])
    pages = iter([
        {"tasks": [{"id": "a", "date_updated": "1"}, {"id": "b", "date_updated": "2"}],
         "last_page": False},
        {"tasks": [{"id": "c", "date_updated": "3"}], "last_page": True},
    ])
    calls.routes["/list/l1/task"] = lambda: FakeResp(body=next(pages))
    tasks = _conn()._list_tasks("l1", None, "false", None, 0)
    assert [t["id"] for t in tasks] == ["a", "b", "c"]
    assert [p["page"] for p in _task_params(calls)] == ["0", "1"]
    assert all("order_by" not in p for p in _task_params(calls))


def test_time_entries_window_params(calls):
    calls.routes["/team"] = lambda: FakeResp(
        body={"teams": [{"id": "t1", "members": [{"user": {"id": 1}}, {"user": {"id": 2}}]}]}
    )
    conn = _conn()
    _, offset = conn.read_table("time_entries", {}, {"window_seconds": "100"})
    sent_all = [p for path, p, _ in calls if path == "/team/t1/time_entries"]
    start = conn._init_ts - 30 * 86400 * 1000
    window = {"start_date": str(start), "end_date": str(start + 100_000)}
    assert sent_all == [{**window, "assignee": "1,2"}, window]
    assert offset == {"cursor": start + 100_000, "run": conn._init_ts}


def test_time_entries_caught_up_returns_empty(calls):
    conn = _conn()
    rows, offset = conn.read_table("time_entries", {"cursor": conn._init_ts}, {})
    assert list(rows) == [] and offset == {"cursor": conn._init_ts}
    assert calls == []


def test_time_entries_bad_window(calls):
    with pytest.raises(ValueError):
        _conn().read_table("time_entries", {}, {"window_seconds": "0"})


def test_retry_on_429_then_success(calls):
    seq = iter([FakeResp(429, headers={"Retry-After": "0"}), FakeResp(body={"teams": []})])
    calls.routes["/team"] = lambda: next(seq)
    assert _conn()._get("/team") == {"teams": []}
    assert len(calls) == 2


def test_retry_exhausted_raises(calls):
    calls.routes["/team"] = lambda: FakeResp(500)
    with pytest.raises(RuntimeError, match="500"):
        _conn()._get("/team")
    assert len(calls) == mod.MAX_RETRIES


def test_non_transient_error_not_retried(calls):
    calls.routes["/team"] = lambda: FakeResp(401)
    with pytest.raises(RuntimeError, match="401"):
        _conn()._get("/team")
    assert len(calls) == 1


def test_connection_error_retried(monkeypatch, calls):
    n = {"c": 0}

    def boom(*a, **k):
        n["c"] += 1
        raise mod.requests.ConnectionError("x")

    monkeypatch.setattr(mod.requests, "get", boom)
    with pytest.raises(RuntimeError, match="failed after"):
        _conn()._get("/team")
    assert n["c"] == mod.MAX_RETRIES


def test_time_entries_team_without_members_sends_one_request(calls):
    calls.routes["/team"] = lambda: FakeResp(body={"teams": [{"id": "t1"}]})
    _conn().read_table("time_entries", {}, {"window_seconds": "100"})
    sent = [p for path, p, _ in calls if path == "/team/t1/time_entries"]
    assert len(sent) == 1 and "assignee" not in sent[0]


# ---------------------------------------------------------------- option parsing


@pytest.mark.parametrize("value,expected", [
    ("1704067200000", 1704067200000),
    ("2024-01-01T00:00:00Z", 1704067200000),
    ("2024-01-01T02:00:00+02:00", 1704067200000),
    ("2024-01-01T00:00:00", 1704067200000),
])
def test_parse_timestamp_ms(value, expected):
    assert mod._parse_timestamp_ms(value, "start_timestamp") == expected


def test_parse_timestamp_ms_invalid():
    with pytest.raises(ValueError, match="start_timestamp"):
        mod._parse_timestamp_ms("yesterday", "start_timestamp")


@pytest.mark.parametrize("value", ["abc", "-1"])
def test_int_option_invalid(value):
    with pytest.raises(ValueError, match="lookback_seconds"):
        mod._int_option({"lookback_seconds": value}, "lookback_seconds", 5)


def test_int_option_default_and_value():
    assert mod._int_option({}, "x", 5) == 5
    assert mod._int_option({"x": "7"}, "x", 5) == 7


def test_bool_option_invalid():
    with pytest.raises(ValueError, match="include_archived"):
        mod._bool_option({"include_archived": "maybe"}, "include_archived")


@pytest.mark.parametrize("value", ["0", "-2", "x"])
def test_max_records_invalid(value):
    with pytest.raises(ValueError, match="max_records_per_batch"):
        mod._max_records_option({"max_records_per_batch": value})


# ------------------------------------------------------------------- include_archived


def test_folders_include_archived(calls):
    calls.routes["/team"] = lambda: FakeResp(body={"teams": [{"id": "t1"}]})
    calls.routes["/team/t1/space"] = lambda: FakeResp(body={"spaces": [{"id": "s1"}]})
    list(_conn().read_table("folders", {}, {"include_archived": "true"})[0])
    sent = [p["archived"] for path, p, _ in calls if path == "/space/s1/folder"]
    assert sent == ["false", "true"]


def test_lists_include_archived_both_endpoints(calls):
    calls.routes["/team"] = lambda: FakeResp(body={"teams": [{"id": "t1"}]})
    calls.routes["/team/t1/space"] = lambda: FakeResp(body={"spaces": [{"id": "s1"}]})
    calls.routes["/space/s1/folder"] = lambda: FakeResp(body={"folders": [{"id": "f1"}]})
    list(_conn().read_table("lists", {}, {"include_archived": "true"})[0])
    for path in ("/space/s1/list", "/folder/f1/list"):
        assert [p["archived"] for pth, p, _ in calls if pth == path] == ["false", "true"]


def test_tasks_include_archived_lists_traversal(calls):
    _task_routes(calls, [])
    _conn().read_table("tasks", {}, {"include_archived": "true"})
    sent = [p["archived"] for path, p, _ in calls if path == "/space/s1/list"]
    assert sent == ["false", "true"]


# ------------------------------------------------------------------- tasks cursor guards


def test_tasks_caught_up_makes_no_request(calls):
    conn = _conn()
    rows, offset = conn.read_table("tasks", {"cursor": conn._init_ts}, {})
    assert list(rows) == [] and offset == {"cursor": conn._init_ts}
    assert calls == []


def test_tasks_late_rows_in_lookback_are_emitted(calls):
    _task_routes(calls, [{"id": "a", "date_updated": "1700000000000"}])
    conn = _conn()
    rows, offset = conn.read_table("tasks", {"cursor": 1700000000000, "run": 1}, {})
    assert _ids(rows) == ["a"]
    # The offset still changes (new run marker), so the framework keeps the rows.
    assert offset == {"cursor": 1700000000000, "run": conn._init_ts}
    assert offset != {"cursor": 1700000000000, "run": 1}


def test_tasks_same_run_without_rows_keeps_offset(calls):
    _task_routes(calls, [])
    conn = _conn()
    start = {"cursor": 1700000000000, "run": conn._init_ts}
    rows, offset = conn.read_table("tasks", start, {})
    assert list(rows) == [] and offset == start


def test_tasks_offset_never_regresses(calls):
    _task_routes(calls, [{"id": "a", "date_updated": "1699999999000"}])
    conn = _conn()
    rows, offset = conn.read_table("tasks", {"cursor": 1700000000000, "run": 1}, {})
    assert _ids(rows) == ["a"]
    assert offset == {"cursor": 1700000000000, "run": conn._init_ts}


def _ids(rows):
    return [r["id"] for r in rows]


def test_tasks_cap_cuts_only_where_cursor_changes(calls):
    _task_routes(calls, [
        {"id": "d", "date_updated": "4000"},
        {"id": "a", "date_updated": "1000"},
        {"id": "b", "date_updated": "1000"},
        {"id": "c", "date_updated": "3000"},
    ])
    conn = _conn()
    rows, offset = conn.read_table("tasks", {}, {"max_records_per_batch": "1"})
    assert sorted(_ids(rows)) == ["a", "b"]
    assert offset == {"cursor": 1000, "run": conn._init_ts}
    first = _task_params(calls)[0]
    assert first["order_by"] == "updated" and first["reverse"] == "false"

    calls.clear()
    rows, offset = conn.read_table("tasks", offset, {"max_records_per_batch": "1"})
    assert {p["date_updated_gt"] for p in _task_params(calls)} == {"1000"}
    # a and b are re-reads at or below the saved cursor (the fake ignores the filter).
    assert _ids(rows) == ["a", "b", "c"]
    assert offset == {"cursor": 3000, "run": conn._init_ts}


def test_tasks_cap_keeps_lookback_rows_and_new_rows(calls):
    _task_routes(calls, [
        {"id": "old", "date_updated": "1500"},
        {"id": "n1", "date_updated": "2000"},
        {"id": "n2", "date_updated": "3000"},
    ])
    conn = _conn()
    rows, offset = conn.read_table(
        "tasks", {"cursor": 1999, "run": 1}, {"max_records_per_batch": "1", "lookback_seconds": "10"}
    )
    assert _ids(rows) == ["old", "n1"]
    assert offset == {"cursor": 2000, "run": conn._init_ts}


def test_tasks_without_cap_reads_everything(calls):
    _task_routes(calls, [{"id": "a", "date_updated": "1"}, {"id": "b", "date_updated": "2"}])
    conn = _conn()
    rows, offset = conn.read_table("tasks", {}, {})
    assert _ids(rows) == ["a", "b"] and offset == {"cursor": 2, "run": conn._init_ts}


# ------------------------------------------------------------------- time entries


def _entry_routes(calls, entries):
    calls.routes["/team"] = lambda: FakeResp(body={"teams": [{"id": "t1"}]})
    calls.routes["/team/t1/time_entries"] = lambda: FakeResp(body={"data": entries})


def test_time_entries_incremental_lookback_params(calls):
    _entry_routes(calls, [])
    conn = _conn()
    cursor = conn._init_ts - 50_000
    rows, offset = conn.read_table(
        "time_entries",
        {"cursor": cursor, "run": 1},
        {"lookback_seconds": "10", "window_seconds": "100"},
    )
    sent = [p for path, p, _ in calls if path == "/team/t1/time_entries"][0]
    assert sent == {"start_date": str(cursor - 10_000), "end_date": str(conn._init_ts)}
    assert list(rows) == []
    assert offset == {"cursor": conn._init_ts, "run": conn._init_ts}


def test_time_entries_same_run_has_no_lookback(calls):
    _entry_routes(calls, [])
    conn = _conn()
    cursor = conn._init_ts - 50_000
    conn.read_table(
        "time_entries",
        {"cursor": cursor, "run": conn._init_ts},
        {"lookback_seconds": "10", "window_seconds": "100"},
    )
    sent = [p for path, p, _ in calls if path == "/team/t1/time_entries"][0]
    assert sent["start_date"] == str(cursor)


def test_time_entries_start_timestamp_iso_with_offset(calls):
    _entry_routes(calls, [])
    conn = _conn()
    _, offset = conn.read_table(
        "time_entries", {}, {"start_timestamp": "2024-01-01T02:00:00+02:00", "window_seconds": "100"}
    )
    sent = [p for path, p, _ in calls if path == "/team/t1/time_entries"][0]
    assert sent == {"start_date": "1704067200000", "end_date": "1704067300000"}
    assert offset == {"cursor": 1704067300000, "run": conn._init_ts}


def test_time_entries_start_timestamp_in_future_returns_empty(calls):
    conn = _conn()
    start = conn._init_ts + 10_000
    rows, offset = conn.read_table("time_entries", {}, {"start_timestamp": str(start)})
    assert list(rows) == [] and offset == {}
    assert calls == []


def test_time_entries_cap_defers_after_value_change(calls):
    _entry_routes(calls, [
        {"id": "c", "start": "1000200"},
        {"id": "a", "start": "1000100"},
        {"id": "b", "start": "1000100"},
    ])
    conn = _conn()
    rows, offset = conn.read_table(
        "time_entries", {}, {"start_timestamp": "1000000", "max_records_per_batch": "1"}
    )
    assert sorted(_ids(rows)) == ["a", "b"]
    assert offset == {"cursor": 1000200, "run": conn._init_ts}


def test_time_entries_cap_not_reached_advances_to_window_end(calls):
    _entry_routes(calls, [{"id": "a", "start": "1000100"}])
    conn = _conn()
    rows, offset = conn.read_table(
        "time_entries",
        {},
        {"start_timestamp": "1000000", "window_seconds": "100", "max_records_per_batch": "5"},
    )
    assert _ids(rows) == ["a"] and offset == {"cursor": 1100000, "run": conn._init_ts}


def test_time_entries_non_dict_task_becomes_none(calls):
    _entry_routes(calls, [{"id": "a", "start": "1000100", "task": "0"}])
    rows, _ = _conn().read_table("time_entries", {}, {"start_timestamp": "1000000"})
    assert list(rows)[0]["task"] is None


# ------------------------------------------------------------------- retries


def test_retry_after_numeric_is_slept(calls):
    seq = iter([FakeResp(429, headers={"Retry-After": "7"}), FakeResp(body={"ok": 1})])
    calls.routes["/team"] = lambda: next(seq)
    assert _conn()._get("/team") == {"ok": 1}
    assert calls.sleeps == [7.0]


def test_retry_after_non_numeric_falls_back_to_backoff(calls):
    seq = iter([FakeResp(503, headers={"Retry-After": "Wed, 21 Oct"}), FakeResp(body={"ok": 1})])
    calls.routes["/team"] = lambda: next(seq)
    assert _conn()._get("/team") == {"ok": 1}
    assert mod.INITIAL_BACKOFF <= calls.sleeps[0] <= mod.INITIAL_BACKOFF + 1


def test_retry_after_missing_uses_exponential_backoff(calls):
    seq = iter([FakeResp(500), FakeResp(500), FakeResp(body={"ok": 1})])
    calls.routes["/team"] = lambda: next(seq)
    _conn()._get("/team")
    first, second = calls.sleeps
    assert 1 <= first <= 2 and 2 <= second <= 3


def test_client_error_fails_immediately(calls):
    calls.routes["/team"] = lambda: FakeResp(404)
    with pytest.raises(RuntimeError, match="404"):
        _conn()._get("/team")
    assert len(calls) == 1 and calls.sleeps == []


def test_error_body_is_truncated(calls):
    resp = FakeResp(400)
    resp.text = "x" * 5000
    calls.routes["/team"] = lambda: resp
    with pytest.raises(RuntimeError) as err:
        _conn()._get("/team")
    assert len(str(err.value)) < 500


def test_connection_error_retried_then_raised(monkeypatch, calls):
    def boom(*args, **kwargs):
        raise mod.requests.ConnectionError("down")

    monkeypatch.setattr(mod.requests, "get", boom)
    with pytest.raises(RuntimeError, match="down") as err:
        _conn()._get("/team")
    assert isinstance(err.value.__cause__, mod.requests.ConnectionError)
    assert len(calls.sleeps) == mod.MAX_RETRIES - 1


# ------------------------------------------------------------------- task listing details


def _paged_get(monkeypatch, conn, pages):
    sent = []

    def fake(path, params=None):
        sent.append(dict(params))
        return pages[int(params["page"])]

    monkeypatch.setattr(conn, "_get", fake)
    return sent


def test_list_tasks_cap_stops_after_enough_ascending_rows(monkeypatch, calls):
    monkeypatch.setattr(mod, "TASKS_PAGE_SIZE", 2)
    conn = _conn()
    pages = [
        {"tasks": [{"id": "a", "date_updated": "1000"}, {"id": "b", "date_updated": "2000"}]},
        {"tasks": [{"id": "c", "date_updated": "3000"}], "last_page": True},
    ]
    sent = _paged_get(monkeypatch, conn, pages)
    tasks = conn._list_tasks("l1", None, "false", 1, 0)
    assert [t["id"] for t in tasks] == ["a", "b"]
    assert [p["page"] for p in sent] == ["0"]
    assert sent[0]["order_by"] == "updated" and sent[0]["reverse"] == "false"


def test_list_tasks_cap_keeps_paging_while_values_tie(monkeypatch, calls):
    monkeypatch.setattr(mod, "TASKS_PAGE_SIZE", 2)
    conn = _conn()
    pages = [
        {"tasks": [{"id": "a", "date_updated": "1000"}, {"id": "b", "date_updated": "1000"}]},
        {"tasks": [{"id": "c", "date_updated": "1000"}, {"id": "d", "date_updated": "2000"}]},
        {"tasks": [{"id": "e", "date_updated": "3000"}], "last_page": True},
    ]
    sent = _paged_get(monkeypatch, conn, pages)
    tasks = conn._list_tasks("l1", None, "false", 1, 0)
    assert [t["id"] for t in tasks] == ["a", "b", "c", "d"]
    assert [p["page"] for p in sent] == ["0", "1"]


def test_list_tasks_cap_drains_list_when_not_ascending(monkeypatch, calls):
    monkeypatch.setattr(mod, "TASKS_PAGE_SIZE", 2)
    conn = _conn()
    pages = [
        {"tasks": [{"id": "a", "date_updated": "2000"}, {"id": "b", "date_updated": "1000"}]},
        {"tasks": [{"id": "c", "date_updated": "4000"}, {"id": "d", "date_updated": "5000"}]},
        {"tasks": [{"id": "e", "date_updated": "3000"}], "last_page": True},
    ]
    sent = _paged_get(monkeypatch, conn, pages)
    tasks = conn._list_tasks("l1", None, "false", 1, 0)
    assert [t["id"] for t in tasks] == ["a", "b", "c", "d", "e"]
    assert [p["page"] for p in sent] == ["0", "1", "2"]


def test_tasks_request_active_and_archived_pass(calls):
    _task_routes(calls, [])
    _conn().read_table("tasks", {}, {})
    assert [p["archived"] for p in _task_params(calls)] == ["false", "true"]


def test_cap_records_single_cursor_value_keeps_all_rows():
    rows = [{"id": str(i), "v": 5} for i in range(4)]
    kept, deferred = mod._cap_records(rows, lambda r: r["v"], 0, 2)
    assert len(kept) == 4 and deferred is None


# ------------------------------------------------------------------- member filter


def _team_with_members(calls, count):
    members = [{"user": {"id": i}} for i in range(1, count + 1)]
    calls.routes["/team"] = lambda: FakeResp(body={"teams": [{"id": "t1", "members": members}]})


def test_member_filter_refused_falls_back_to_own_entries(calls, caplog):
    _team_with_members(calls, 2)
    seq = iter([FakeResp(403), FakeResp(body={"data": [{"id": "own", "start": "1000100"}]})])
    calls.routes["/team/t1/time_entries"] = lambda: next(seq)
    conn = _conn()
    rows, _ = conn.read_table("time_entries", {}, {"start_timestamp": "1000000"})
    assert _ids(rows) == ["own"]
    sent = [p for path, p, _ in calls if path == "/team/t1/time_entries"]
    assert "assignee" in sent[0] and "assignee" not in sent[1]
    assert "refused the member filter" in caplog.text


def test_member_filter_not_retried_after_refusal(calls):
    _team_with_members(calls, 2)
    seq = iter([FakeResp(401), FakeResp(body={"data": []}), FakeResp(body={"data": []})])
    calls.routes["/team/t1/time_entries"] = lambda: next(seq)
    conn = _conn()
    conn.read_table("time_entries", {}, {"start_timestamp": "1000000", "window_seconds": "100"})
    calls.clear()
    conn.read_table(
        "time_entries", {"cursor": 1100000, "run": conn._init_ts}, {"window_seconds": "100"}
    )
    sent = [p for path, p, _ in calls if path == "/team/t1/time_entries"]
    assert len(sent) == 1 and "assignee" not in sent[0]


def test_member_filter_other_errors_propagate(calls):
    _team_with_members(calls, 2)
    calls.routes["/team/t1/time_entries"] = lambda: FakeResp(400)
    with pytest.raises(mod.ClickupApiError) as err:
        _conn().read_table("time_entries", {}, {"start_timestamp": "1000000"})
    assert err.value.status_code == 400


def test_member_ids_are_sent_in_batches(calls):
    _team_with_members(calls, 120)
    _conn().read_table("time_entries", {}, {"start_timestamp": "1000000"})
    sent = [p for path, p, _ in calls if path == "/team/t1/time_entries"]
    sizes = [len(p["assignee"].split(",")) for p in sent if "assignee" in p]
    assert sizes == [50, 50, 20] and "assignee" not in sent[-1]


# ------------------------------------------------------------------- shaping and metadata


def test_task_custom_fields_json_encoded_and_empty_structs_dropped(calls):
    _task_routes(calls, [{
        "id": "a",
        "date_updated": "1",
        "custom_fields": [
            {"id": "f1", "value": {"x": 1}, "type_config": {"opts": [1]}},
            {"id": "f2", "value": "plain", "type_config": None},
        ],
        "priority": {},
    }])
    rows, _ = _conn().read_table("tasks", {}, {})
    task = list(rows)[0]
    assert task["custom_fields"][0]["value"] == '{"x": 1}'
    assert task["custom_fields"][0]["type_config"] == '{"opts": [1]}'
    assert task["custom_fields"][1]["value"] == "plain"
    assert task["priority"] is None


def test_space_features_json_encoded(calls):
    calls.routes["/team"] = lambda: FakeResp(body={"teams": [{"id": "t1"}]})
    calls.routes["/team/t1/space"] = lambda: FakeResp(
        body={"spaces": [{"id": "s1", "features": {"tags": {"enabled": True}}}]}
    )
    rows, offset = _conn().read_table("spaces", {}, {})
    assert list(rows)[0]["features"] == '{"tags": {"enabled": true}}' and offset == {}


def test_time_entries_cursor_is_start():
    meta = _conn().read_table_metadata("time_entries", {})
    assert meta["cursor_field"] == "start" and meta["ingestion_type"] == "cdc"
