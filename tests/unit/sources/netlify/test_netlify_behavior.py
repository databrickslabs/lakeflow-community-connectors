"""Focused tests of Netlify guard/fallback branches with a param-recording fake."""

from datetime import datetime, timedelta, timezone

import pytest

from databricks.labs.community_connector.sources.netlify import netlify as mod
from databricks.labs.community_connector.sources.netlify.netlify import NetlifyLakeflowConnect


class FakeResponse:
    def __init__(self, status=200, body=None, links=None, headers=None):
        self.status_code = status
        self._body = body if body is not None else []
        self.links = links or {}
        self.headers = headers or {}
        self.text = ""

    def json(self):
        return self._body


class FakeGet:
    """Serves queued responses per URL and records every (url, params, headers)."""

    def __init__(self, routes):
        self.routes = {k: list(v) for k, v in routes.items()}
        self.calls = []

    def __call__(self, url, params=None, headers=None, timeout=None):
        self.calls.append((url, params, headers))
        queue = self.routes[url]
        return queue.pop(0) if len(queue) > 1 else queue[0]


@pytest.fixture
def conn(monkeypatch):
    c = NetlifyLakeflowConnect({"api_token": "t"})
    monkeypatch.setattr(c, "_sleep", lambda s: None)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    return c


def install(monkeypatch, routes):
    fake = FakeGet(routes)
    monkeypatch.setattr(mod.requests, "get", fake)
    return fake


SITES = mod.BASE_URL + "/sites"


def test_missing_token():
    with pytest.raises(ValueError):
        NetlifyLakeflowConnect({})


def test_sites_sends_paging_params_and_auth(conn, monkeypatch):
    fake = install(monkeypatch, {SITES: [FakeResponse(body=[{"id": "s1", "updated_at": "2024-01-01T00:00:00Z"}])]})
    rows, _ = conn.read_table("sites", {}, {})
    assert len(list(rows)) == 1
    url, params, headers = fake.calls[0]
    assert params == {"page": 1, "per_page": mod.PER_PAGE}
    assert headers["Authorization"] == "Bearer t"


def test_pagination_by_full_page_and_link_header(conn, monkeypatch):
    full = [{"id": str(i)} for i in range(mod.PER_PAGE)]
    fake = install(monkeypatch, {SITES: [FakeResponse(body=full), FakeResponse(body=[{"id": "x"}])]})
    assert len(list(conn._paginate("/sites", paged=True))) == mod.PER_PAGE + 1
    assert fake.calls[1][1] == {"page": 2, "per_page": mod.PER_PAGE}

    nxt = "https://api.netlify.com/next"
    fake = install(monkeypatch, {
        SITES: [FakeResponse(body=[{"id": "a"}], links={"next": {"url": nxt}})],
        nxt: [FakeResponse(body=[{"id": "b"}])],
    })
    assert [r["id"] for r in conn._paginate("/sites", paged=True)] == ["a", "b"]
    assert fake.calls[1][:2] == (nxt, None)


def test_retry_on_transient_then_success(conn, monkeypatch):
    fake = install(monkeypatch, {SITES: [FakeResponse(503), FakeResponse(429, headers={"Retry-After": "1"}), FakeResponse(body=[])]})
    assert list(conn._paginate("/sites", paged=True)) == []
    assert len(fake.calls) == 3


def test_retry_exhausted_and_401(conn, monkeypatch):
    install(monkeypatch, {SITES: [FakeResponse(503)]})
    with pytest.raises(RuntimeError, match="still failing"):
        list(conn._paginate("/sites", paged=True))
    install(monkeypatch, {SITES: [FakeResponse(401)]})
    with pytest.raises(RuntimeError, match="401"):
        list(conn._paginate("/sites", paged=True))


def test_non_list_response_rejected(conn, monkeypatch):
    install(monkeypatch, {SITES: [FakeResponse(body={"a": 1})]})
    with pytest.raises(RuntimeError, match="JSON array"):
        list(conn._paginate("/sites", paged=True))


def test_child_table_skips_404_site_and_hits_site_path(conn, monkeypatch):
    base = mod.BASE_URL
    fake = install(monkeypatch, {
        SITES: [FakeResponse(body=[{"id": "gone"}, {"id": "ok"}])],
        f"{base}/sites/gone/forms": [FakeResponse(404)],
        f"{base}/sites/ok/forms": [FakeResponse(body=[{"id": "f1"}])],
    })
    recs = list(conn._read_all("forms"))
    assert [r["site_id"] for r in recs] == ["ok"]
    assert f"{base}/sites/ok/forms" in [c[0] for c in fake.calls]


def fresh(monkeypatch):
    c = NetlifyLakeflowConnect({"api_token": "t"})
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    return c


def test_incremental_cursor_filter_and_short_circuit(monkeypatch):
    body = [
        {"id": "old", "updated_at": "2024-01-01T00:00:00Z"},
        {"id": "new", "updated_at": "2024-03-01T00:00:00Z"},
        {"id": "nocursor"},
    ]
    install(monkeypatch, {SITES: [FakeResponse(body=body)]})
    rows, off = fresh(monkeypatch).read_table("sites", {"cursor": "2024-02-01T00:00:00Z"}, {})
    assert [r["id"] for r in rows] == ["new"]
    assert off == {"cursor": "2024-03-01T00:00:00Z", "seen_ids": ["new"]}

    # Offset at/after init time returns without any request.
    fake = install(monkeypatch, {SITES: [FakeResponse(body=body)]})
    future = (datetime.now(timezone.utc) + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    rows, off = fresh(monkeypatch).read_table("sites", {"cursor": future}, {})
    assert list(rows) == [] and off == {"cursor": future} and fake.calls == []

    # Nothing newer: offset unchanged.
    install(monkeypatch, {SITES: [FakeResponse(body=body)]})
    start = {"cursor": "2025-01-01T00:00:00Z"}
    rows, off = fresh(monkeypatch).read_table("sites", start, {})
    assert list(rows) == [] and off == start


def test_row_sharing_stored_cursor_is_read_once(monkeypatch):
    ts = "2024-03-01T00:00:00Z"
    install(monkeypatch, {SITES: [FakeResponse(body=[{"id": "a", "updated_at": ts}])]})
    c = fresh(monkeypatch)
    rows, off = c.read_table("sites", {}, {})
    assert [r["id"] for r in rows] == ["a"] and off["seen_ids"] == ["a"]

    # A later run finds a new row with the same cursor (different offset format) and the old one.
    install(monkeypatch, {SITES: [FakeResponse(body=[
        {"id": "a", "updated_at": ts},
        {"id": "b", "updated_at": "2024-03-01T02:00:00+02:00"},
    ])]})
    rows, off2 = fresh(monkeypatch).read_table("sites", off, {})
    assert [r["id"] for r in rows] == ["b"]
    assert off2["seen_ids"] == ["a", "b"]

    rows, off3 = fresh(monkeypatch).read_table("sites", off2, {})
    assert list(rows) == [] and off3 == off2


def test_max_records_cut_only_at_cursor_change_and_resumes(monkeypatch):
    body = [
        {"id": "c", "updated_at": "2024-01-03T00:00:00Z"},
        {"id": "a1", "updated_at": "2024-01-01T00:00:00Z"},
        {"id": "a2", "updated_at": "2024-01-01T02:00:00+02:00"},  # same instant as a1
        {"id": "b", "updated_at": "2024-01-02T00:00:00Z"},
    ]
    fake = install(monkeypatch, {SITES: [FakeResponse(body=body)]})
    c = fresh(monkeypatch)
    opts = {"max_records_per_batch": "1"}
    seen_ids, off, batches = [], {}, []
    for _ in range(5):
        rows, new_off = c.read_table("sites", off, opts)
        ids = [r["id"] for r in rows]
        if new_off == off:
            break
        batches.append(ids)
        off = new_off
    assert [sorted(b) for b in batches] == [["a1", "a2"], ["b"], ["c"]]
    # Whole listing drained once; later batches come from the in-memory listing.
    assert len(fake.calls) == 1


def test_max_records_invalid(conn):
    with pytest.raises(ValueError):
        conn.read_table("sites", {}, {"max_records_per_batch": "x"})
    with pytest.raises(ValueError):
        conn.read_table("sites", {}, {"max_records_per_batch": "0"})


def test_undated_rows_only_on_first_read(monkeypatch):
    body = [{"id": "n1"}, {"id": "d", "updated_at": "2024-01-01T00:00:00Z"}]
    install(monkeypatch, {SITES: [FakeResponse(body=body)]})
    rows, off = fresh(monkeypatch).read_table("sites", {}, {})
    assert sorted(r["id"] for r in rows) == ["d", "n1"]

    install(monkeypatch, {SITES: [FakeResponse(body=body)]})
    rows, off2 = fresh(monkeypatch).read_table("sites", off, {})
    assert list(rows) == [] and off2 == off

    # Only undated rows exist: emitted, nothing to checkpoint.
    install(monkeypatch, {SITES: [FakeResponse(body=[{"id": "n1"}])]})
    rows, off3 = fresh(monkeypatch).read_table("sites", {}, {})
    assert [r["id"] for r in rows] == ["n1"] and off3 == {}


def test_connection_error_retried_then_raised(conn, monkeypatch):
    calls = []

    def flaky(url, params=None, headers=None, timeout=None):
        calls.append(url)
        if len(calls) < 3:
            raise mod.requests.ConnectionError("boom")
        return FakeResponse(body=[])

    monkeypatch.setattr(mod.requests, "get", flaky)
    assert list(conn._paginate("/sites", paged=True)) == []
    assert len(calls) == 3

    def dead(url, params=None, headers=None, timeout=None):
        raise mod.requests.Timeout("slow")

    monkeypatch.setattr(mod.requests, "get", dead)
    with pytest.raises(RuntimeError, match="failed after"):
        list(conn._paginate("/sites", paged=True))


def test_unsupported_table(conn):
    with pytest.raises(ValueError):
        conn.read_table("nope", {}, {})
