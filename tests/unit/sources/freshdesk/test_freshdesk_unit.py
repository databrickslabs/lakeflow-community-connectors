"""Branch-level unit tests for the Freshdesk connector (fake HTTP, params recorded)."""
# pylint: disable=missing-function-docstring,protected-access

import json
from datetime import datetime, timedelta, timezone

import pytest
import requests

from databricks.labs.community_connector.sources.freshdesk import freshdesk as fd
from databricks.labs.community_connector.sources.freshdesk.freshdesk import (
    FreshdeskAPIError,
    FreshdeskLakeflowConnect,
)

OPTIONS = {"domain": "acme.freshdesk.com", "api_key": "k"}


def _response(status=200, body=None, headers=None, has_next=False):
    resp = requests.Response()
    resp.status_code = status
    resp._content = json.dumps([] if body is None else body).encode()  # pylint: disable=protected-access
    resp.headers.update(headers or {})
    if has_next:
        resp.headers["Link"] = '<https://acme.freshdesk.com/api/v2/x?page=2>; rel="next"'
    return resp


class FakeApi:
    """Serves queued responses per path and records every request."""

    def __init__(self):
        self.routes = {}
        self.calls = []

    def add(self, path, *responses):
        self.routes.setdefault(path, []).extend(responses)

    def get(self, url, params=None, **kwargs):
        path = url.split("/api/v2", 1)[1]
        self.calls.append((path, dict(params or {}), kwargs))
        queue = self.routes.get(path)
        if not queue:
            raise AssertionError(f"unexpected request {path} {params}")
        item = queue.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def calls_to(self, path):
        return [c for c in self.calls if c[0] == path]


@pytest.fixture(name="api")
def _api(monkeypatch):
    fake = FakeApi()
    monkeypatch.setattr(fd.requests, "get", fake.get)
    monkeypatch.setattr(fd.time, "sleep", lambda s: fake.calls.append(("sleep", s, {})))
    return fake


def _connector():
    return FreshdeskLakeflowConnect(OPTIONS)


def _ticket(i, ts):
    return {"id": i, "updated_at": ts}


def _sleeps(api):
    return [c[1] for c in api.calls if c[0] == "sleep"]


def test_options_validation():
    with pytest.raises(ValueError, match="domain"):
        FreshdeskLakeflowConnect({"api_key": "k"})
    with pytest.raises(ValueError, match="domain"):
        FreshdeskLakeflowConnect({"domain": "a.com/x", "api_key": "k"})
    with pytest.raises(ValueError, match="api_key"):
        FreshdeskLakeflowConnect({"domain": "a.freshdesk.com"})
    conn = FreshdeskLakeflowConnect({"domain": "https://a.freshdesk.com/", "api_key": "k"})
    assert conn._base_url == "https://a.freshdesk.com/api/v2"  # pylint: disable=protected-access


def test_unknown_table_and_bad_options(api):
    conn = _connector()
    with pytest.raises(ValueError, match="not supported"):
        conn.read_table("nope", {}, {})
    with pytest.raises(ValueError, match="max_records_per_batch"):
        conn.read_table("tickets", {}, {"max_records_per_batch": "abc"})
    with pytest.raises(ValueError, match="max_records_per_batch"):
        conn.read_table("tickets", {}, {"max_records_per_batch": "0"})
    with pytest.raises(ValueError, match="start_date"):
        conn.read_table("tickets", {}, {"start_date": "yesterday"})
    assert not api.calls


def test_tickets_request_params_and_auth(api):
    api.add("/tickets", _response(body=[_ticket(1, "2024-01-02T00:00:00Z")]))
    rows, offset = _connector().read_table(
        "tickets", {}, {"start_date": "2024-01-01T05:30:00+05:30"}
    )
    path, params, kwargs = api.calls[0]
    assert path == "/tickets"
    assert params == {
        "updated_since": "2024-01-01T00:00:00Z",
        "order_by": "updated_at",
        "order_type": "asc",
        "include": "description,requester,stats",
        "per_page": 100,
        "page": 1,
    }
    assert kwargs["auth"] == ("k", "X")
    assert kwargs["timeout"] == fd.REQUEST_TIMEOUT
    assert list(rows) == [_ticket(1, "2024-01-02T00:00:00Z")]
    assert offset == {"cursor": "2024-01-02T00:00:00Z", "ids": [1]}


def test_tickets_default_start_and_pagination(api):
    api.add(
        "/tickets",
        _response(body=[_ticket(1, "2024-01-01T00:00:00Z")], has_next=True),
        _response(body=[_ticket(2, "2024-01-02T00:00:00Z")]),
    )
    rows, offset = _connector().read_table("tickets", {}, {})
    assert [c[1]["page"] for c in api.calls] == [1, 2]
    since = datetime.strptime(api.calls[0][1]["updated_since"], "%Y-%m-%dT%H:%M:%SZ")
    assert datetime.now(timezone.utc).replace(tzinfo=None) - since > timedelta(days=3649)
    assert [r["id"] for r in rows] == [1, 2]
    assert offset == {"cursor": "2024-01-02T00:00:00Z", "ids": [2]}


def test_tickets_cap_cuts_where_cursor_changes(api):
    api.add(
        "/tickets",
        _response(
            body=[
                _ticket(1, "2024-01-01T00:00:00Z"),
                _ticket(2, "2024-01-02T00:00:00Z"),
                _ticket(3, "2024-01-02T00:00:00Z"),
            ],
            has_next=True,
        ),
    )
    rows, offset = _connector().read_table(
        "tickets", {}, {"max_records_per_batch": "2", "start_date": "2023-01-01T00:00:00Z"}
    )
    assert len(api.calls) == 1  # no further page requested after the cap
    assert [r["id"] for r in rows] == [1]  # rows sharing the last cursor are deferred
    assert offset == {"cursor": "2024-01-01T00:00:00Z", "ids": [1]}


def test_tickets_cap_keeps_draining_when_cut_makes_no_progress(api):
    start = {"cursor": "2024-01-01T00:00:00Z"}
    api.add(
        "/tickets",
        _response(
            body=[_ticket(1, "2024-01-01T00:00:00Z"), _ticket(2, "2024-01-02T00:00:00Z")],
            has_next=True,
        ),
        _response(body=[_ticket(3, "2024-01-02T00:00:00Z"), _ticket(4, "2024-01-03T00:00:00Z")]),
    )
    rows, offset = _connector().read_table("tickets", start, {"max_records_per_batch": "2"})
    # Cutting after page 1 would leave only the row at the start cursor, so page 2 is read.
    assert len(api.calls) == 2
    assert [r["id"] for r in rows] == [1, 2, 3]  # no ids recorded for row 1: re-delivered
    assert offset == {"cursor": "2024-01-02T00:00:00Z", "ids": [2, 3]}


def test_tickets_page_limit_without_cursor_change_raises(api, monkeypatch):
    monkeypatch.setattr(fd, "MAX_TICKET_PAGES", 2)
    same = "2024-01-02T00:00:00Z"
    api.add(
        "/tickets",
        _response(body=[_ticket(1, same)], has_next=True),
        _response(body=[_ticket(2, same)], has_next=True),
    )
    with pytest.raises(RuntimeError, match="300 pages"):
        _connector().read_table("tickets", {}, {"max_records_per_batch": "1000"})


def test_tickets_cursor_compared_by_parsed_value(api):
    # +05:30 offset: 2024-01-02T05:30:00+05:30 == 2024-01-02T00:00:00Z
    api.add(
        "/tickets",
        _response(
            body=[_ticket(1, "2024-01-02T00:00:00Z"), _ticket(2, "2024-01-02T05:30:00+05:30")],
        ),
    )
    rows, offset = _connector().read_table(
        "tickets", {"cursor": "2024-01-01T00:00:00Z"}, {"max_records_per_batch": "2"}
    )
    # Both share one instant (different spellings), so no cut is made: all rows are kept.
    assert len(api.calls) == 1
    assert [r["id"] for r in rows] == [1, 2]
    assert offset["cursor"].startswith("2024-01-02")


def test_short_circuit_when_cursor_reaches_init_time(api):
    future = (datetime.now(timezone.utc) + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    start = {"cursor": future}
    rows, offset = _connector().read_table("tickets", start, {})
    assert not api.calls
    assert list(rows) == [] and offset == start


def test_unchanged_cursor_returns_no_rows_and_same_offset(api):
    start = {"cursor": "2024-01-01T00:00:00Z", "ids": [1]}
    api.add("/tickets", _response(body=[_ticket(1, "2024-01-01T00:00:00+00:00")]))
    rows, offset = _connector().read_table("tickets", start, {})
    assert list(rows) == [] and offset == start


def test_empty_first_read_returns_empty_offset(api):
    api.add("/contacts", _response(body=[]))
    rows, offset = _connector().read_table("contacts", {}, {})
    assert list(rows) == [] and offset == {}


@pytest.mark.parametrize("table", ["contacts"])
def test_drained_tables_send_updated_since_and_take_max_cursor(api, table):
    api.add(
        f"/{table}",
        _response(
            body=[_ticket(1, "2024-03-01T00:00:00Z"), _ticket(2, "2024-02-01T00:00:00Z")],
            has_next=True,
        ),
        _response(body=[_ticket(3, "2024-01-01T00:00:00Z")]),
    )
    rows, offset = _connector().read_table(
        table,
        {"cursor": "2023-12-31T00:00:00Z"},
        {"max_records_per_batch": "1"},  # not applied: unsorted endpoints drain the window
    )
    assert [c[1]["_updated_since"] for c in api.calls] == ["2023-12-31T00:00:00Z"] * 2
    assert "order_by" not in api.calls[0][1]
    assert len(list(rows)) == 3
    assert offset == {"cursor": "2024-03-01T00:00:00Z", "ids": [1]}


def test_ratings_lookback_applied_once_per_trigger(api):
    path = "/surveys/satisfaction_ratings"
    api.add(
        path,
        _response(body=[_ticket(1, "2024-01-10T00:00:00Z")]),
        _response(body=[_ticket(2, "2024-01-11T00:00:00Z")]),
    )
    conn = _connector()
    _, offset = conn.read_table(
        "satisfaction_ratings", {"cursor": "2024-01-10T00:00:00Z"}, {"lookback_days": "3"}
    )
    assert api.calls[0][1]["created_since"] == "2024-01-07T00:00:00Z"
    assert offset == {"cursor": "2024-01-10T00:00:00Z", "ids": [1]}
    conn.read_table("satisfaction_ratings", {"cursor": "2024-01-10T00:00:00Z"}, {"lookback_days": "3"})
    assert api.calls[1][1]["created_since"] == "2024-01-10T00:00:00Z"


def test_ratings_default_lookback_and_first_read_has_none(api):
    path = "/surveys/satisfaction_ratings"
    api.add(path, _response(body=[]), _response(body=[]))
    _connector().read_table("satisfaction_ratings", {"cursor": "2024-01-20T00:00:00Z"}, {})
    assert api.calls[0][1]["created_since"] == "2024-01-06T00:00:00Z"  # 14 days
    _connector().read_table("satisfaction_ratings", {}, {"start_date": "2024-01-01T00:00:00Z"})
    assert api.calls[1][1]["created_since"] == "2024-01-01T00:00:00Z"
    with pytest.raises(ValueError, match="lookback_days"):
        _connector().read_table(
            "satisfaction_ratings", {"cursor": "2024-01-20T00:00:00Z"}, {"lookback_days": "-1"}
        )


def test_ratings_error_names_table_and_is_not_swallowed(api):
    api.add("/surveys/satisfaction_ratings", _response(status=403, body={"message": "no"}))
    with pytest.raises(FreshdeskAPIError, match="satisfaction_ratings") as exc:
        _connector().read_table("satisfaction_ratings", {}, {})
    assert exc.value.status_code == 403
    assert len(api.calls) == 1  # no retry on 4xx


def test_conversations_per_ticket_requests_and_cursor(api):
    api.add(
        "/tickets",
        _response(body=[_ticket(10, "2024-01-01T00:00:00Z"), _ticket(11, "2024-01-02T00:00:00Z")]),
    )
    api.add("/tickets/10/conversations", _response(body=[{"id": 100, "ticket_id": 10}]))
    api.add("/tickets/11/conversations", _response(body=[{"id": 101, "ticket_id": 11}]))
    rows, offset = _connector().read_table("conversations", {}, {"start_date": "2023-01-01T00:00:00Z"})
    ticket_params = api.calls_to("/tickets")[0][1]
    assert "include" not in ticket_params
    assert ticket_params["order_by"] == "updated_at" and ticket_params["order_type"] == "asc"
    assert api.calls_to("/tickets/10/conversations")[0][1] == {"per_page": 100, "page": 1}
    assert [r["id"] for r in rows] == [100, 101]
    assert offset == {"cursor": "2024-01-02T00:00:00Z", "ids": [11]}


def test_conversations_cursor_advances_when_tickets_have_no_conversations(api):
    api.add("/tickets", _response(body=[_ticket(10, "2024-01-01T00:00:00Z")]))
    api.add("/tickets/10/conversations", _response(body=[]))
    rows, offset = _connector().read_table("conversations", {}, {"start_date": "2023-01-01T00:00:00Z"})
    assert list(rows) == []
    assert offset == {"cursor": "2024-01-01T00:00:00Z", "ids": [10]}


def test_conversations_skip_404_only(api):
    api.add(
        "/tickets",
        _response(body=[_ticket(10, "2024-01-01T00:00:00Z"), _ticket(11, "2024-01-02T00:00:00Z")]),
    )
    api.add("/tickets/10/conversations", _response(status=404, body={}))
    api.add("/tickets/11/conversations", _response(body=[{"id": 101, "ticket_id": 11}]))
    rows, _ = _connector().read_table("conversations", {}, {})
    assert [r["id"] for r in rows] == [101]

    api.add("/tickets", _response(body=[_ticket(10, "2024-01-01T00:00:00Z")]))
    api.add("/tickets/10/conversations", _response(status=403, body={}))
    with pytest.raises(FreshdeskAPIError):
        _connector().read_table("conversations", {}, {})


@pytest.mark.parametrize(
    "table,path", [
        ("time_entries", "/time_entries"),
        ("companies", "/companies"),
        ("agents", "/agents"),
        ("groups", "/groups"),
    ]
)
def test_snapshot_tables_drain_and_ignore_offset(api, table, path):
    api.add(path, _response(body=[{"id": 1}], has_next=True), _response(body=[{"id": 2}]))
    rows, offset = _connector().read_table(table, {"cursor": "ignored"}, {})
    assert [c[1] for c in api.calls] == [{"per_page": 100, "page": 1}, {"per_page": 100, "page": 2}]
    assert [r["id"] for r in rows] == [1, 2]
    assert offset == {}


def test_unexpected_body_shape_raises(api):
    resp = _response()
    resp._content = b'{"x": 1}'  # pylint: disable=protected-access
    api.add("/agents", resp)
    with pytest.raises(RuntimeError, match="JSON array"):
        _connector().read_table("agents", {}, {})


def test_retry_after_header_honored_on_429(api):
    api.add(
        "/groups",
        _response(status=429, headers={"Retry-After": "7"}),
        _response(body=[{"id": 1}]),
    )
    rows, _ = _connector().read_table("groups", {}, {})
    assert _sleeps(api) == [7.0]
    assert len(list(rows)) == 1


def test_5xx_backoff_with_jitter_then_exhaustion_truncates_body(api):
    api.add("/groups", *[_response(status=503, body="x" * 5000) for _ in range(fd.MAX_RETRIES)])
    with pytest.raises(FreshdeskAPIError) as exc:
        _connector().read_table("groups", {}, {})
    assert len(_sleeps(api)) == fd.MAX_RETRIES - 1
    assert _sleeps(api)[0] >= fd.INITIAL_BACKOFF
    assert len(str(exc.value)) < 600
    assert exc.value.status_code == 503


def test_connection_errors_retried_then_chained(api):
    api.add("/groups", requests.exceptions.ConnectionError("boom"), _response(body=[{"id": 1}]))
    rows, _ = _connector().read_table("groups", {}, {})
    assert len(list(rows)) == 1

    api.add("/agents", *[requests.exceptions.Timeout("t") for _ in range(fd.MAX_RETRIES)])
    with pytest.raises(RuntimeError, match="agents") as exc:
        _connector().read_table("agents", {}, {})
    assert isinstance(exc.value.__cause__, requests.exceptions.Timeout)


def test_non_transient_4xx_fails_immediately(api):
    api.add("/groups", _response(status=401, body={"description": "bad"}))
    with pytest.raises(FreshdeskAPIError, match="401"):
        _connector().read_table("groups", {}, {})
    assert len(api.calls) == 1 and not _sleeps(api)


def test_schema_and_metadata():
    conn = _connector()
    assert conn.list_tables() == [
        "tickets", "conversations", "time_entries", "satisfaction_ratings",
        "contacts", "companies", "agents", "groups",
    ]
    for table in conn.list_tables():
        schema = conn.get_table_schema(table, {})
        meta = conn.read_table_metadata(table, {})
        assert "id" in schema.fieldNames() and meta["primary_keys"] == ["id"]
        if meta["ingestion_type"] == "cdc":
            assert meta["cursor_field"] in schema.fieldNames()


def test_drained_tables_validate_cap_and_log_oversized_window(api, caplog):
    api.add("/contacts", _response(body=[_ticket(1, "2024-01-01T00:00:00Z"), _ticket(2, "2024-01-02T00:00:00Z")]))
    with caplog.at_level("INFO"):
        rows, _ = _connector().read_table("contacts", {}, {"max_records_per_batch": "1"})
    assert len(list(rows)) == 2  # never cut
    assert "above max_records_per_batch=1" in caplog.text
    with pytest.raises(ValueError, match="max_records_per_batch"):
        _connector().read_table("contacts", {}, {"max_records_per_batch": "0"})


def test_late_row_at_stored_cursor_is_delivered_once(api):
    ts = "2024-01-02T00:00:00Z"
    start = {"cursor": ts, "ids": [1]}
    api.add("/tickets", _response(body=[_ticket(1, ts), _ticket(2, ts)]))
    rows, offset = _connector().read_table("tickets", start, {})
    assert [r["id"] for r in rows] == [2]  # row 1 was delivered, row 2 committed later
    assert offset == {"cursor": ts, "ids": [1, 2]}
    api.add("/tickets", _response(body=[_ticket(1, ts), _ticket(2, ts)]))
    rows, again = _connector().read_table("tickets", offset, {})
    assert list(rows) == [] and again == offset


def test_late_row_at_stored_cursor_for_drained_table(api):
    ts = "2024-01-02T00:00:00Z"
    api.add("/contacts", _response(body=[_ticket(1, ts), _ticket(2, ts)]))
    rows, offset = _connector().read_table("contacts", {"cursor": ts, "ids": [1]}, {})
    assert [r["id"] for r in rows] == [2]
    assert offset == {"cursor": ts, "ids": [1, 2]}


def test_conversations_skip_tickets_already_delivered_at_cursor(api):
    ts = "2024-01-02T00:00:00Z"
    api.add("/tickets", _response(body=[_ticket(10, ts), _ticket(11, ts)]))
    api.add("/tickets/11/conversations", _response(body=[{"id": 101, "ticket_id": 11}]))
    rows, offset = _connector().read_table("conversations", {"cursor": ts, "ids": [10]}, {})
    assert [r["id"] for r in rows] == [101]
    assert not api.calls_to("/tickets/10/conversations")
    assert offset == {"cursor": ts, "ids": [10, 11]}


def test_rows_older_than_requested_start_are_dropped_and_logged(api, caplog):
    start = {"cursor": "2024-01-05T00:00:00Z"}
    old, new = _ticket(1, "2023-01-01T00:00:00Z"), _ticket(2, "2024-01-06T00:00:00Z")
    api.add("/contacts", _response(body=[old, new]))
    api.add("/tickets", _response(body=[old, new]))
    for table in ("contacts", "tickets"):
        caplog.clear()
        with caplog.at_level("WARNING"):
            rows, offset = _connector().read_table(table, start, {})
        assert [r["id"] for r in rows] == [2]
        assert offset == {"cursor": "2024-01-06T00:00:00Z", "ids": [2]}
        assert "did not apply its date filter" in caplog.text


def test_stale_ratings_guard_uses_created_at(api):
    path = "/surveys/satisfaction_ratings"
    stale = {"id": 1, "created_at": "2020-01-01T00:00:00Z", "updated_at": "2024-01-06T00:00:00Z"}
    fresh = {"id": 2, "created_at": "2024-01-06T00:00:00Z", "updated_at": "2024-01-06T00:00:00Z"}
    api.add(path, _response(body=[stale, fresh]))
    rows, _ = _connector().read_table(
        "satisfaction_ratings", {"cursor": "2024-01-05T00:00:00Z"}, {"lookback_days": "1"}
    )
    assert api.calls[0][1]["created_since"] == "2024-01-04T00:00:00Z"
    assert [r["id"] for r in rows] == [2]
