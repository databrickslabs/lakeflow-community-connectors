"""Focused tests asserting the query parameters the Brevo connector sends."""

from datetime import datetime, timezone

import pytest

from databricks.labs.community_connector.sources.brevo import brevo as brevo_mod
from databricks.labs.community_connector.sources.brevo.brevo import BrevoLakeflowConnect


class _Resp:
    status_code = 200
    headers: dict = {}

    def __init__(self, body):
        self._body = body

    def json(self):
        return self._body


@pytest.fixture
def calls(monkeypatch):
    recorded = []

    def fake_get(url, params=None, headers=None, timeout=None):
        recorded.append({"url": url, "params": dict(params or {}), "headers": headers})
        key = {"/contacts": "contacts", "/emailCampaigns": "campaigns",
               "/smtp/statistics/events": "events"}.get(url.split("/v3")[1], "lists")
        return _Resp({key: []})

    monkeypatch.setattr(brevo_mod.requests, "get", fake_get)
    return recorded


def _connector(**extra):
    c = BrevoLakeflowConnect({"api_key": "k", **extra})
    c._init_ts = datetime(2024, 3, 10, 12, 0, tzinfo=timezone.utc)
    return c


def test_contacts_sends_modified_since_from_cursor(calls):
    c = _connector()
    list(c.read_table("contacts", {"cursor": "2024-03-01T02:00:00+02:00"}, {})[0])
    p = calls[0]["params"]
    assert calls[0]["headers"]["api-key"] == "k"
    assert p["modifiedSince"] == "2024-03-01T00:00:00.000Z"
    assert p["sort"] == "asc" and p["offset"] == 0 and p["limit"] == 1000


def test_contacts_first_read_has_no_modified_since(calls):
    list(_connector().read_table("contacts", {}, {})[0])
    assert "modifiedSince" not in calls[0]["params"]


def test_campaigns_exclude_html_content_option(calls):
    c = _connector()
    list(c.read_table("email_campaigns", {}, {"exclude_html_content": "true"})[0])
    list(c.read_table("email_campaigns", {}, {})[0])
    assert calls[0]["params"]["excludeHtmlContent"] == "true"
    assert "excludeHtmlContent" not in calls[1]["params"]


def test_email_events_skips_empty_windows_until_rows(monkeypatch):
    c = _connector(start_date="2024-03-01T00:00:00Z")
    sent = []

    def fake_get(path, params=None):
        sent.append((params["startDate"], params["endDate"], params["offset"]))
        rows = [{"date": "2024-03-05T10:00:00Z", "email": "a@x.com", "event": "opened"}]
        return {"events": rows if params["startDate"] == "2024-03-04" else []}

    monkeypatch.setattr(c, "_get", fake_get)
    it, off = c.read_table("email_events", {}, {"window_days": "3"})
    assert sent == [("2024-03-01", "2024-03-03", 0), ("2024-03-04", "2024-03-06", 0)]
    assert off == {"cursor": "2024-03-06"}
    assert list(it)[0]["link"] == ""


def test_email_events_all_windows_empty_advances_to_last_complete_day(calls):
    c = _connector(start_date="2024-03-01T00:00:00Z")
    it, off = c.read_table("email_events", {}, {"window_days": "3"})
    assert list(it) == []
    assert [x["params"]["startDate"] for x in calls] == ["2024-03-01", "2024-03-04", "2024-03-07"]
    assert calls[-1]["params"]["endDate"] == "2024-03-09"
    assert off == {"cursor": "2024-03-09"}


def test_email_events_stops_at_last_complete_day(calls):
    c = _connector()
    it, off = c.read_table("email_events", {"cursor": "2024-03-09"}, {})
    assert list(it) == [] and off == {"cursor": "2024-03-09"} and calls == []


def test_pagination_continues_until_short_page(monkeypatch):
    c = _connector()
    offsets = []

    def fake_get(path, params=None):
        offsets.append(params["offset"])
        return {"lists": [{"id": i} for i in range(50)] if params["offset"] == 0 else [{"id": 99}]}

    monkeypatch.setattr(c, "_get", fake_get)
    recs = list(c.read_table("lists", {}, {})[0])
    assert offsets == [0, 50] and len(recs) == 51


def test_invalid_window_days_rejected():
    with pytest.raises(ValueError):
        _connector().read_table("email_events", {}, {"window_days": "0"})


# ---- retry / error handling in _get -------------------------------------


class _R:
    def __init__(self, status, body=None, headers=None, text=""):
        self.status_code, self._body = status, body
        self.headers, self.text = headers or {}, text

    def json(self):
        return self._body


def _scripted(monkeypatch, responses):
    sleeps, sent = [], []
    queue = list(responses)

    def fake_get(url, params=None, headers=None, timeout=None):
        sent.append(dict(params or {}))
        item = queue.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    monkeypatch.setattr(brevo_mod.requests, "get", fake_get)
    monkeypatch.setattr(brevo_mod.time, "sleep", sleeps.append)
    return sleeps, sent


def test_get_honors_retry_after_on_429(monkeypatch):
    sleeps, sent = _scripted(
        monkeypatch, [_R(429, headers={"Retry-After": "7"}), _R(200, {"senders": [{"id": 1}]})]
    )
    rows = list(_connector().read_table("senders", {}, {})[0])
    assert rows == [{"id": 1}] and sleeps == [7.0] and len(sent) == 2


def test_get_uses_ratelimit_reset_header_on_5xx(monkeypatch):
    sleeps, _ = _scripted(
        monkeypatch,
        [_R(503, headers={"x-sib-ratelimit-reset": "3"}), _R(200, {"senders": []})],
    )
    _connector().read_table("senders", {}, {})
    assert sleeps == [3.0]


def test_get_backs_off_with_jitter_without_header(monkeypatch):
    sleeps, _ = _scripted(monkeypatch, [_R(500), _R(200, {"senders": []})])
    _connector().read_table("senders", {}, {})
    assert 1.0 <= sleeps[0] <= 1.5


def test_get_retries_connection_errors_then_succeeds(monkeypatch):
    sleeps, _ = _scripted(
        monkeypatch,
        [brevo_mod.requests.ConnectionError("x"), brevo_mod.requests.Timeout("y"),
         _R(200, {"senders": []})],
    )
    _connector().read_table("senders", {}, {})
    assert len(sleeps) == 2


def test_get_raises_after_connection_errors_exhausted(monkeypatch):
    err = brevo_mod.requests.ConnectionError("x")
    _scripted(monkeypatch, [err] * brevo_mod.MAX_ATTEMPTS)
    with pytest.raises(RuntimeError) as exc:
        _connector().read_table("senders", {}, {})
    assert exc.value.__cause__ is err


def test_get_fails_immediately_on_4xx_with_bounded_body(monkeypatch):
    sleeps, sent = _scripted(monkeypatch, [_R(400, text="x" * 5000)])
    with pytest.raises(RuntimeError) as exc:
        _connector().read_table("senders", {}, {})
    assert len(sent) == 1 and sleeps == [] and len(str(exc.value)) < 500


def test_get_gives_up_on_persistent_429(monkeypatch):
    _, sent = _scripted(monkeypatch, [_R(429)] * brevo_mod.MAX_ATTEMPTS)
    with pytest.raises(RuntimeError, match="429"):
        _connector().read_table("senders", {}, {})
    assert len(sent) == brevo_mod.MAX_ATTEMPTS


# ---- incremental guards ----------------------------------------------------


def test_cursor_past_init_ts_short_circuits_without_request(calls):
    c = _connector()
    off = {"cursor": "2024-03-10T14:00:00+02:00"}  # 12:00Z == init time
    it, out = c.read_table("contacts", off, {})
    assert list(it) == [] and out == off and calls == []


def test_user_start_date_with_offset_is_parsed_for_cap(calls):
    c = _connector(start_date="2024-03-11T00:00:00+00:00")
    it, out = c.read_table("email_campaigns", {}, {})
    assert list(it) == [] and out == {} and calls == []


def test_campaigns_filter_client_side_by_parsed_modified_at(monkeypatch):
    c = _connector()
    rows = [
        {"id": 1, "modifiedAt": "2024-03-01T12:00:00+02:00"},  # 10:00Z, older
        {"id": 2, "modifiedAt": "2024-03-01T10:30:00Z"},
        {"id": 3},
    ]
    monkeypatch.setattr(c, "_get", lambda path, params=None: {"campaigns": rows})
    it, off = c.read_table("email_campaigns", {"cursor": "2024-03-01T10:00:30Z"}, {})
    assert [r["id"] for r in it] == [2]
    assert off == {"cursor": "2024-03-01T10:30:00Z"}


def test_boundary_row_reread_is_dropped_and_offset_kept(monkeypatch):
    c = _connector()
    rows = [{"id": 1, "modifiedAt": "2024-03-01T10:00:00.000Z"}]
    monkeypatch.setattr(c, "_get", lambda path, params=None: {"contacts": rows})
    off = {"cursor": "2024-03-01T12:00:00+02:00"}
    it, out = c.read_table("contacts", off, {})
    assert list(it) == [] and out == off


def test_normalize_contact_stringifies_attributes_and_consent_groups(monkeypatch):
    c = _connector()
    row = {
        "id": 1,
        "modifiedAt": "2024-03-01T10:00:00Z",
        "attributes": {"AGE": 30, "VIP": True, "NAME": "a", "NONE": None},
        "consentGroups": ["a", {"id": 2}],
    }
    monkeypatch.setattr(c, "_get", lambda path, params=None: {"contacts": [row]})
    (out,) = list(c.read_table("contacts", {}, {})[0])
    assert out["attributes"] == {"AGE": "30", "VIP": "true", "NAME": "a", "NONE": None}
    assert out["consentGroups"] == ["a", '{"id": 2}']


# ---- email_events max_records_per_batch ------------------------------------


def _event(day, i):
    return {"date": f"2024-03-0{day}T10:00:00Z", "email": f"{i}@x.com", "event": "opened"}


def test_events_cap_cuts_only_at_day_boundary(monkeypatch):
    monkeypatch.setattr(brevo_mod, "EVENTS_PAGE_LIMIT", 3)
    c = _connector(start_date="2024-03-01T00:00:00Z")
    pages = {
        0: [_event(1, 0), _event(1, 1), _event(2, 2)],
        3: [_event(2, 3), _event(3, 4), _event(3, 5)],
    }
    sent = []

    def fake_get(path, params=None):
        sent.append(params["offset"])
        return {"events": pages.get(params["offset"], [])}

    monkeypatch.setattr(c, "_get", fake_get)
    it, off = c.read_table("email_events", {}, {"max_records_per_batch": "3"})
    rows = list(it)
    assert [r["email"] for r in rows] == ["0@x.com", "1@x.com"]
    assert off == {"cursor": "2024-03-01"} and sent == [0]


def test_events_cap_keeps_reading_while_single_day(monkeypatch):
    monkeypatch.setattr(brevo_mod, "EVENTS_PAGE_LIMIT", 2)
    c = _connector(start_date="2024-03-01T00:00:00Z")
    pages = {0: [_event(1, 0), _event(1, 1)], 2: [_event(1, 2), _event(2, 3)]}
    sent = []

    def fake_get(path, params=None):
        sent.append(params["offset"])
        return {"events": pages.get(params["offset"], [])}

    monkeypatch.setattr(c, "_get", fake_get)
    it, off = c.read_table("email_events", {}, {"max_records_per_batch": "1"})
    assert [r["email"] for r in it] == ["0@x.com", "1@x.com", "2@x.com"]
    assert off == {"cursor": "2024-03-01"} and sent == [0, 2]


def test_invalid_max_records_rejected():
    with pytest.raises(ValueError):
        _connector().read_table("email_events", {}, {"max_records_per_batch": "0"})


# ---- contacts / campaigns max_records_per_batch ------------------------------


def _contact(i, ts):
    return {"id": i, "modifiedAt": ts}


def test_contacts_cap_sorts_and_cuts_only_where_cursor_changes(monkeypatch):
    c = _connector()
    rows = [
        _contact(4, "2024-03-01T10:00:03Z"),
        _contact(1, "2024-03-01T10:00:01Z"),
        _contact(3, "2024-03-01T10:00:02Z"),
        _contact(2, "2024-03-01T10:00:02Z"),
    ]
    sent = []

    def fake_get(path, params=None):
        sent.append(dict(params))
        return {"contacts": rows}

    monkeypatch.setattr(c, "_get", fake_get)
    it, off = c.read_table("contacts", {}, {"max_records_per_batch": "2"})
    # cap of 2 falls inside the tied 10:00:02 value, so both tied rows are kept
    assert sorted(r["id"] for r in it) == [1, 2, 3]
    assert off == {"cursor": "2024-03-01T10:00:02Z"}
    assert "modifiedSince" not in sent[0]


def test_campaigns_cap_resumes_after_cursor(monkeypatch):
    c = _connector()
    rows = [
        {"id": 1, "modifiedAt": "2024-03-01T10:00:00Z"},
        {"id": 2, "modifiedAt": "2024-03-01T10:00:05Z"},
        {"id": 3, "modifiedAt": "2024-03-01T10:00:06Z"},
    ]
    monkeypatch.setattr(c, "_get", lambda path, params=None: {"campaigns": rows})
    it, off = c.read_table(
        "email_campaigns", {"cursor": "2024-03-01T10:00:00Z"}, {"max_records_per_batch": "1"}
    )
    assert [r["id"] for r in it] == [2]
    assert off == {"cursor": "2024-03-01T10:00:05Z"}
    it, off = c.read_table("email_campaigns", off, {"max_records_per_batch": "1"})
    assert [r["id"] for r in it] == [3] and off == {"cursor": "2024-03-01T10:00:06Z"}
