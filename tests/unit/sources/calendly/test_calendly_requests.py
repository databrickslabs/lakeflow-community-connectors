"""Focused tests: retries, skips, caps and the params that reach each request.

``requests.get`` is replaced by a fake that records every call (URL path and params).
"""

import logging
from datetime import datetime, timedelta, timezone

import pytest
import requests

from databricks.labs.community_connector.sources.calendly import calendly as module
from databricks.labs.community_connector.sources.calendly.calendly import CalendlyLakeflowConnect

ORG = "https://api.calendly.com/organizations/ORG1"
BASE = "https://api.calendly.com"


class FakeResponse:
    def __init__(self, status=200, body=None, headers=None, text=""):
        self.status_code = status
        self._body = body if body is not None else {}
        self.headers = headers or {}
        self.text = text or str(self._body)

    def json(self):
        return self._body


def page(records, token=None):
    return FakeResponse(
        body={"collection": records, "pagination": {"next_page_token": token}}
    )


def ts(delta_hours, base=None):
    base = base or datetime(2024, 1, 1, tzinfo=timezone.utc)
    return (base + timedelta(hours=delta_hours)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def event(name, updated):
    return {
        "uri": f"{BASE}/scheduled_events/{name}",
        "updated_at": updated,
        "start_time": updated,
    }


class Router:
    """Fake ``requests.get``: pops scripted responses per path and records the calls."""

    def __init__(self, script):
        self.script = {path: list(items) for path, items in script.items()}
        self.calls = []

    def __call__(self, url, headers=None, params=None, timeout=None):
        path = url[len(BASE):]
        self.calls.append((path, dict(params or {}), timeout))
        item = self.script[path].pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def params(self, path):
        return [p for call_path, p, _ in self.calls if call_path == path]


@pytest.fixture
def sleeps(monkeypatch):
    recorded = []
    monkeypatch.setattr(module.time, "sleep", recorded.append)
    return recorded


def make(monkeypatch, script, **options):
    router = Router(script)
    monkeypatch.setattr(module.requests, "get", router)
    connector = CalendlyLakeflowConnect({"api_key": "tok", "organization": ORG, **options})
    return connector, router


def test_retry_after_header_is_honored(monkeypatch, sleeps):
    conn, router = make(
        monkeypatch,
        {"/event_types": [FakeResponse(429, headers={"Retry-After": "7"}), page([])]},
    )
    list(conn.read_table("event_types", {}, {})[0])
    assert sleeps == [7.0]
    assert len(router.calls) == 2


def test_server_error_without_retry_after_backs_off_with_jitter(monkeypatch, sleeps):
    conn, _ = make(
        monkeypatch,
        {"/event_types": [FakeResponse(503), FakeResponse(500), page([])]},
    )
    list(conn.read_table("event_types", {}, {})[0])
    assert len(sleeps) == 2
    assert 0.5 <= sleeps[0] <= 1.0
    assert 1.0 <= sleeps[1] <= 2.0


def test_connection_error_is_retried(monkeypatch, sleeps):
    conn, router = make(
        monkeypatch, {"/event_types": [requests.ConnectionError("boom"), page([])]}
    )
    list(conn.read_table("event_types", {}, {})[0])
    assert len(router.calls) == 2 and len(sleeps) == 1


def test_retries_are_bounded(monkeypatch, sleeps):
    failures = [FakeResponse(500, text="x" * 1000) for _ in range(module.MAX_ATTEMPTS)]
    conn, router = make(monkeypatch, {"/event_types": failures})
    with pytest.raises(RuntimeError) as err:
        list(conn.read_table("event_types", {}, {})[0])
    assert len(router.calls) == module.MAX_ATTEMPTS
    assert len(sleeps) == module.MAX_ATTEMPTS - 1
    assert len(str(err.value)) < 500


def test_client_error_fails_immediately(monkeypatch, sleeps):
    conn, router = make(monkeypatch, {"/event_types": [FakeResponse(403, text="nope")]})
    with pytest.raises(RuntimeError, match="403"):
        list(conn.read_table("event_types", {}, {})[0])
    assert len(router.calls) == 1 and not sleeps



def test_page_token_is_sent_with_identical_other_params(monkeypatch):
    conn, router = make(
        monkeypatch,
        {"/event_types": [page([], token="T2"), page([])]},
    )
    list(conn.read_table("event_types", {}, {})[0])
    first, second = router.params("/event_types")
    assert "page_token" not in first
    assert second == {**first, "page_token": "T2"}
    assert first == {"organization": ORG, "count": module.PAGE_SIZE}



def test_explicit_organization_skips_discovery(monkeypatch):
    conn, router = make(monkeypatch, {"/organization_memberships": [page([])]})
    list(conn.read_table("organization_memberships", {}, {})[0])
    assert [path for path, _, _ in router.calls] == ["/organization_memberships"]
    assert router.params("/organization_memberships")[0]["organization"] == ORG


def test_organization_discovered_from_users_me(monkeypatch):
    router = Router(
        {
            "/users/me": [FakeResponse(body={"resource": {"current_organization": ORG}})],
            "/organization_memberships": [page([{"uri": "m1"}])],
        }
    )
    monkeypatch.setattr(module.requests, "get", router)
    conn = CalendlyLakeflowConnect({"api_key": "tok"})
    rows, offset = conn.read_table("organization_memberships", {"cursor": "ignored"}, {})
    assert list(rows) == [{"uri": "m1"}] and offset == {}
    assert router.params("/organization_memberships")[0]["organization"] == ORG








def test_records_updated_after_init_are_left_for_next_run(monkeypatch):
    now = datetime.now(timezone.utc)
    future = event("F", ts(24, now))
    past = event("P", ts(-24, now))
    conn, _ = make(monkeypatch, {"/scheduled_events": [page([past, future])]})
    rows, offset = conn.read_table("scheduled_events", {}, {})
    assert [r["id"] for r in rows] == ["P"]
    assert offset == {"cursor": ts(-24, now)}


def test_caught_up_cursor_short_circuits_without_requests(monkeypatch):
    conn, router = make(monkeypatch, {})
    start = {"cursor": ts(24, datetime.now(timezone.utc))}
    for table in ("scheduled_events", "event_invitees", "event_types"):
        rows, offset = conn.read_table(table, start, {})
        assert list(rows) == [] and offset == start
    assert router.calls == []


def test_start_date_sent_as_utc_min_start_time(monkeypatch):
    conn, router = make(monkeypatch, {"/scheduled_events": [page([])]})
    list(conn.read_table("scheduled_events", {}, {"start_date": "2024-03-01T02:00:00+02:00"})[0])
    assert router.params("/scheduled_events")[0]["min_start_time"] == "2024-03-01T00:00:00.000000Z"


def invitee(event_id, name, updated):
    return {"uri": f"{BASE}/scheduled_events/{event_id}/invitees/{name}", "updated_at": updated}


def test_invitees_use_their_own_updated_at(monkeypatch):
    # The parent events are old; only the invitee updated after the cursor is returned.
    events = [event("A", ts(1)), event("B", ts(2))]
    conn, router = make(
        monkeypatch,
        {
            "/scheduled_events": [page(events)],
            "/scheduled_events/A/invitees": [page([invitee("A", "I1", ts(5))])],
            "/scheduled_events/B/invitees": [page([invitee("B", "I2", ts(20))])],
        },
    )
    rows, offset = conn.read_table("event_invitees", {"cursor": ts(10)}, {})
    rows = list(rows)
    assert [(r["id"], r["scheduled_event_id"]) for r in rows] == [("I2", "B")]
    assert offset == {"cursor": ts(20)}
    assert [p for p, _, _ in router.calls].count("/scheduled_events/A/invitees") == 1


def test_invitees_404_is_skipped_and_logged(monkeypatch, caplog):
    events = [event("A", ts(1)), event("B", ts(2))]
    conn, _ = make(
        monkeypatch,
        {
            "/scheduled_events": [page(events)],
            "/scheduled_events/A/invitees": [FakeResponse(404)],
            "/scheduled_events/B/invitees": [page([invitee("B", "I1", ts(3))])],
        },
    )
    with caplog.at_level(logging.WARNING):
        rows = list(conn.read_table("event_invitees", {}, {})[0])
    assert [r["id"] for r in rows] == ["I1"]
    assert "/scheduled_events/A/invitees" in caplog.text


def test_only_start_date_reaches_scheduled_events_request(monkeypatch):
    conn, router = make(monkeypatch, {"/scheduled_events": [page([])]})
    list(conn.read_table("scheduled_events", {}, {"status": "canceled", "active": "true"})[0])
    assert router.params("/scheduled_events")[0] == {
        "organization": ORG, "sort": "start_time:asc", "count": module.PAGE_SIZE,
    }


def test_rows_equal_to_cursor_are_read_again(monkeypatch):
    events = [event("A", ts(10)), event("B", ts(9)), event("C", ts(11))]
    conn, _ = make(monkeypatch, {"/scheduled_events": [page(events)]})
    rows, offset = conn.read_table("scheduled_events", {"cursor": ts(10)}, {})
    assert sorted(r["id"] for r in rows) == ["A", "C"]
    assert offset == {"cursor": ts(11)}


def test_cursors_with_different_offsets_compare_by_value(monkeypatch):
    # 12:00+02:00 is 10:00Z, older than the 11:00Z cursor despite the larger string.
    older = event("A", "2024-01-01T12:00:00+02:00")
    newer = event("B", "2024-01-01T11:30:00Z")
    conn, _ = make(monkeypatch, {"/scheduled_events": [page([older, newer])]})
    rows, offset = conn.read_table("scheduled_events", {"cursor": "2024-01-01T11:00:00Z"}, {})
    assert [r["id"] for r in rows] == ["B"]
    assert offset == {"cursor": "2024-01-01T11:30:00.000000Z"}


def test_one_scan_per_run_second_read_makes_no_requests(monkeypatch):
    conn, router = make(monkeypatch, {"/scheduled_events": [page([event("A", ts(1))])]})
    rows, offset = conn.read_table("scheduled_events", {}, {})
    assert [r["id"] for r in rows] == ["A"]
    rows, again = conn.read_table("scheduled_events", offset, {})
    assert list(rows) == [] and again == offset
    assert len(router.params("/scheduled_events")) == 1


def test_empty_first_read_is_not_rescanned(monkeypatch):
    conn, router = make(monkeypatch, {"/event_types": [page([])]})
    rows, offset = conn.read_table("event_types", {}, {})
    assert list(rows) == [] and offset == {}
    rows, offset = conn.read_table("event_types", offset, {})
    assert list(rows) == [] and offset == {}
    assert len(router.params("/event_types")) == 1


def test_event_repeated_across_pages_has_invitees_read_once(monkeypatch):
    conn, router = make(
        monkeypatch,
        {
            "/scheduled_events": [page([event("A", ts(1))], token="T"), page([event("A", ts(1))])],
            "/scheduled_events/A/invitees": [page([invitee("A", "I1", ts(2))])],
        },
    )
    rows = list(conn.read_table("event_invitees", {}, {})[0])
    assert [r["id"] for r in rows] == ["I1"]
    assert len(router.params("/scheduled_events/A/invitees")) == 1


def test_connection_error_exhaustion_raises_chained_runtime_error(monkeypatch, sleeps):
    errors = [requests.ConnectionError("down") for _ in range(module.MAX_ATTEMPTS)]
    conn, router = make(monkeypatch, {"/event_types": errors})
    with pytest.raises(RuntimeError) as err:
        conn.read_table("event_types", {}, {})
    assert isinstance(err.value.__cause__, requests.ConnectionError)
    assert len(router.calls) == module.MAX_ATTEMPTS and len(sleeps) == module.MAX_ATTEMPTS - 1


def test_location_data_object_is_serialized_to_json_string(monkeypatch):
    row = {**event("A", ts(1)), "location": {"type": "zoom", "data": {"id": 7}}}
    plain = {**event("B", ts(2)), "location": {"type": "physical"}}
    conn, _ = make(monkeypatch, {"/scheduled_events": [page([row, plain])]})
    rows = list(conn.read_table("scheduled_events", {}, {})[0])
    assert rows[0]["location"] == {"type": "zoom", "data": '{"id": 7}'}
    assert rows[1]["location"] == {"type": "physical"}


def test_cap_cuts_only_where_updated_at_changes_and_defers_the_rest(monkeypatch):
    events = [event("A", ts(1)), event("B", ts(2)), event("C", ts(2)), event("D", ts(3))]
    conn, router = make(monkeypatch, {"/scheduled_events": [page(events)]})
    options = {"max_records_per_batch": "2"}
    rows, offset = conn.read_table("scheduled_events", {}, options)
    assert [r["id"] for r in rows] == ["A", "B", "C"]
    assert offset == {"cursor": ts(2)}
    rows, offset = conn.read_table("scheduled_events", offset, options)
    assert [r["id"] for r in rows] == ["D"]
    assert offset == {"cursor": ts(3)}
    rows, again = conn.read_table("scheduled_events", offset, options)
    assert list(rows) == [] and again == offset
    assert len(router.params("/scheduled_events")) == 1  # deferred rows need no rescan


def test_cap_applies_to_invitees_and_event_types(monkeypatch):
    types = [{"uri": f"t{i}", "updated_at": ts(i)} for i in (1, 2, 3)]
    conn, router = make(monkeypatch, {"/event_types": [page(types)]})
    rows, offset = conn.read_table("event_types", {}, {"max_records_per_batch": "1"})
    assert [r["uri"] for r in rows] == ["t1"]
    rows, offset = conn.read_table("event_types", offset, {"max_records_per_batch": "1"})
    assert [r["uri"] for r in rows] == ["t2"]
    assert len(router.params("/event_types")) == 1

    events = [event("A", ts(1))]
    invitees = [invitee("A", "I1", ts(2)), invitee("A", "I2", ts(3))]
    conn, _ = make(
        monkeypatch,
        {"/scheduled_events": [page(events)], "/scheduled_events/A/invitees": [page(invitees)]},
    )
    rows, offset = conn.read_table("event_invitees", {}, {"max_records_per_batch": "1"})
    assert [r["id"] for r in rows] == ["I1"] and offset == {"cursor": ts(2)}


@pytest.mark.parametrize("value", ["0", "-3", "many"])
def test_invalid_cap_rejected(monkeypatch, value):
    conn, _ = make(monkeypatch, {})
    with pytest.raises(ValueError, match="max_records_per_batch"):
        conn.read_table("event_types", {}, {"max_records_per_batch": value})
