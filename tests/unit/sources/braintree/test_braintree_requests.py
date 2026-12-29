"""Focused unit tests: requests the Braintree connector sends and the branches it takes.

The fake transport records every request (method, URL, JSON body, params, data) so each
table option can be asserted against what actually reached the wire.
"""

import json
from datetime import datetime, timezone

import pytest
import requests

from databricks.labs.community_connector.sources.braintree import braintree as bt
from databricks.labs.community_connector.sources.braintree.braintree import (
    MAX_RETRIES,
    BraintreeLakeflowConnect,
    _parse_ts,
)

INIT = datetime(2024, 1, 10, tzinfo=timezone.utc)
OPTIONS = {
    "merchant_id": "m1",
    "public_key": "pub",
    "private_key": "priv",
    "environment": "Sandbox",
    "start_date": "2024-01-01T00:00:00Z",
}


class FakeResponse:
    def __init__(self, status=200, body=None, text=None, headers=None):
        self.status_code = status
        self.headers = headers or {}
        self._body = body
        self.text = text if text is not None else json.dumps(body)
        self.content = self.text.encode("utf-8")

    def json(self):
        return json.loads(self.text)


class FakeHTTP:
    """Replays queued responses (or calls a responder) and records every request."""

    def __init__(self, responder):
        self.responder = responder
        self.calls = []

    def __call__(self, method, url, **kwargs):
        self.calls.append({"method": method, "url": url, **kwargs})
        result = self.responder(self, len(self.calls) - 1)
        if isinstance(result, Exception):
            raise result
        return result

    def bodies(self):
        return [c["json"] for c in self.calls]


def connector(**overrides):
    conn = BraintreeLakeflowConnect({**OPTIONS, **overrides})
    conn._init_ts = INIT  # pylint: disable=protected-access
    return conn


def install(monkeypatch, responder):
    fake = FakeHTTP(responder)
    monkeypatch.setattr(bt.requests, "request", fake)
    monkeypatch.setattr(bt.time, "sleep", lambda s: fake.calls[-1].setdefault("slept", s))
    return fake


def page(field, nodes, has_next=False, end="c1"):
    edges = [{"node": n} for n in nodes]
    return FakeResponse(
        body={
            "data": {
                field: {"pageInfo": {"hasNextPage": has_next, "endCursor": end}, "edges": edges}
            }
        }
    )


def empty_page(field="transactions"):
    return page(field, [])


# ---------------------------------------------------------------- retry / errors



def read_all(conn, table, offset, opts):
    """Call read_table and drain the lazily streamed records."""
    records, end = conn.read_table(table, offset, opts)
    return list(records), end


def test_retry_honors_numeric_retry_after_then_succeeds(monkeypatch):
    sleeps = []
    fake = install(
        monkeypatch,
        lambda f, i: FakeResponse(503, text="busy", headers={"Retry-After": "7"})
        if i < 2
        else empty_page(),
    )
    monkeypatch.setattr(bt.time, "sleep", sleeps.append)
    records, _ = read_all(connector(), "transactions", None, {"window_seconds": "3600"})
    assert not list(records)
    assert len(fake.calls) == 3
    assert sleeps == [7.0, 7.0]


def test_retry_without_retry_after_uses_bounded_backoff(monkeypatch):
    sleeps = []
    fake = install(
        monkeypatch, lambda f, i: FakeResponse(429, text="slow") if i == 0 else empty_page()
    )
    monkeypatch.setattr(bt.time, "sleep", sleeps.append)
    read_all(connector(), "transactions", None, {"window_seconds": "3600"})
    assert len(fake.calls) == 2
    assert len(sleeps) == 1 and 0.5 <= sleeps[0] <= 1.5


def test_connection_errors_retried_then_raise_runtime_error(monkeypatch):
    sleeps = []
    fake = install(monkeypatch, lambda f, i: requests.exceptions.ConnectionError("down"))
    monkeypatch.setattr(bt.time, "sleep", sleeps.append)
    with pytest.raises(RuntimeError, match="retries") as err:
        read_all(connector(), "transactions", None, {"window_seconds": "3600"})
    assert isinstance(err.value.__cause__, requests.exceptions.ConnectionError)
    assert len(fake.calls) == MAX_RETRIES + 1
    assert len(sleeps) == MAX_RETRIES


def test_permanent_4xx_fails_immediately_with_bounded_body(monkeypatch):
    fake = install(monkeypatch, lambda f, i: FakeResponse(401, text="x" * 5000))
    with pytest.raises(RuntimeError) as err:
        read_all(connector(), "transactions", None, {})
    assert len(fake.calls) == 1
    assert "401" in str(err.value) and len(str(err.value)) < 400


def test_graphql_errors_raise(monkeypatch):
    install(monkeypatch, lambda f, i: FakeResponse(body={"errors": [{"message": "bad"}]}))
    with pytest.raises(RuntimeError, match="GraphQL errors"):
        read_all(connector(), "transactions", None, {})


def test_request_carries_auth_timeout_and_headers(monkeypatch):
    fake = install(monkeypatch, lambda f, i: empty_page())
    read_all(connector(), "transactions", None, {"window_seconds": "3600"})
    call = fake.calls[0]
    assert call["auth"] == ("pub", "priv")
    assert call["timeout"] == bt.REQUEST_TIMEOUT
    assert call["url"] == bt.GRAPHQL_HOSTS["sandbox"]
    assert call["headers"]["Braintree-Version"] == bt.GRAPHQL_VERSION


# ---------------------------------------------------------------- options


@pytest.mark.parametrize(
    "opts",
    [{"window_seconds": "abc"}, {"window_seconds": "0"}, {"lookback_seconds": "-5"}],
)
def test_invalid_table_options_raise_value_error(monkeypatch, opts):
    install(monkeypatch, lambda f, i: empty_page())
    with pytest.raises(ValueError, match="Table option"):
        read_all(connector(), "transactions", None, opts)


def test_invalid_connection_options():
    with pytest.raises(ValueError, match="Missing required"):
        BraintreeLakeflowConnect({**OPTIONS, "private_key": ""})
    with pytest.raises(ValueError, match="Invalid environment"):
        BraintreeLakeflowConnect({**OPTIONS, "environment": "Qa"})
    with pytest.raises(ValueError, match="Invalid timestamp"):
        BraintreeLakeflowConnect({**OPTIONS, "start_date": "yesterday"})


def test_unknown_table_rejected():
    with pytest.raises(ValueError, match="Unsupported table"):
        connector().read_table("plans", None, {})


def test_parse_ts_handles_z_offsets_and_naive():
    assert _parse_ts("2024-01-01T02:00:00+02:00") == _parse_ts("2024-01-01T00:00:00Z")
    assert _parse_ts("2024-01-01T00:00:00") == _parse_ts("2024-01-01T00:00:00+00:00")


# ---------------------------------------------------------------- incremental windows


def test_window_seconds_and_pagination_variables_sent(monkeypatch):
    def responder(f, i):
        if i == 0:
            return page("transactions", [{"id": "t1"}], has_next=True, end="cur1")
        return page("transactions", [{"id": "t2"}])

    fake = install(monkeypatch, responder)
    records, end = read_all(connector(), "transactions", None, {"window_seconds": "3600"})
    assert [r["id"] for r in records] == ["t1", "t2"]
    first, second = fake.bodies()
    window = {
        "createdAt": {
            "greaterThanOrEqualTo": "2024-01-01T00:00:00+00:00",
            "lessThanOrEqualTo": "2024-01-01T01:00:00+00:00",
        }
    }
    assert first["variables"] == {"input": window, "first": bt.PAGE_SIZE, "after": None}
    assert second["variables"] == {"input": window, "first": bt.PAGE_SIZE, "after": "cur1"}
    assert "transactions(input: $input" in first["query"]
    assert end["cursor"] == "2024-01-01T01:00:00+00:00"


def test_refunds_use_refund_search_input(monkeypatch):
    fake = install(monkeypatch, lambda f, i: empty_page("refunds"))
    read_all(connector(), "refunds", None, {"window_seconds": "60"})
    assert "RefundSearchInput" in fake.bodies()[0]["query"]
    assert fake.bodies()[0]["variables"]["input"]["createdAt"]["lessThanOrEqualTo"] == (
        "2024-01-01T00:01:00+00:00"
    )


def test_disputes_window_uses_received_date_days(monkeypatch):
    fake = install(monkeypatch, lambda f, i: empty_page("disputes"))
    read_all(connector(), "disputes", None, {"window_seconds": "172800"})
    assert fake.bodies()[0]["variables"]["input"] == {
        "receivedDate": {
            "greaterThanOrEqualTo": "2024-01-01",
            "lessThanOrEqualTo": "2024-01-03",
        }
    }


def test_lookback_applied_once_per_trigger(monkeypatch):
    fake = install(monkeypatch, lambda f, i: empty_page())
    conn = connector()
    opts = {"window_seconds": "3600", "lookback_seconds": "7200"}
    offset = {"cursor": "2024-01-05T00:00:00+00:00", "trigger": "an-earlier-trigger"}
    _, end = read_all(conn, "transactions", offset, opts)
    assert fake.bodies()[0]["variables"]["input"]["createdAt"] == {
        "greaterThanOrEqualTo": "2024-01-04T22:00:00+00:00",
        "lessThanOrEqualTo": "2024-01-05T01:00:00+00:00",
    }
    assert end == {"cursor": "2024-01-05T01:00:00+00:00", "trigger": INIT.isoformat()}
    _, end2 = read_all(conn, "transactions", end, opts)
    assert fake.bodies()[1]["variables"]["input"]["createdAt"] == {
        "greaterThanOrEqualTo": "2024-01-05T01:00:00+00:00",
        "lessThanOrEqualTo": "2024-01-05T02:00:00+00:00",
    }
    assert end2["cursor"] == "2024-01-05T02:00:00+00:00"


def test_default_lookback_read_only_with_prior_offset(monkeypatch):
    fake = install(monkeypatch, lambda f, i: empty_page())
    read_all(connector(), "transactions", None, {"window_seconds": "3600"})
    assert fake.bodies()[0]["variables"]["input"]["createdAt"]["greaterThanOrEqualTo"] == (
        "2024-01-01T00:00:00+00:00"
    )


def test_one_window_per_read_streamed_lazily(monkeypatch):
    fake = install(monkeypatch, lambda f, i: empty_page())
    records, end = connector().read_table("transactions", None, {"window_seconds": "3600"})
    assert not fake.calls
    assert not list(records)
    assert len(fake.calls) == 1
    assert end["cursor"] == "2024-01-01T01:00:00+00:00"


def test_window_capped_at_init_time_then_short_circuits(monkeypatch):
    fake = install(monkeypatch, lambda f, i: empty_page())
    conn = connector()
    _, end = read_all(conn, 
        "transactions", {"cursor": "2024-01-09T23:00:00+00:00"}, {"window_seconds": "86400"}
    )
    assert end["cursor"] == INIT.isoformat()
    sent = fake.bodies()[0]["variables"]["input"]["createdAt"]["lessThanOrEqualTo"]
    assert sent == INIT.isoformat()
    calls = len(fake.calls)
    records, end2 = read_all(conn, "transactions", end, {})
    assert not list(records) and end2 == end
    assert len(fake.calls) == calls


def test_start_date_in_future_returns_without_requests(monkeypatch):
    fake = install(monkeypatch, lambda f, i: empty_page())
    conn = connector(start_date="2030-01-01T00:00:00+02:00")
    records, end = read_all(conn, "transactions", None, {})
    assert not list(records) and end is None and not fake.calls


# ---------------------------------------------------------------- snapshots


def test_customers_snapshot_ignores_offset_and_returns_none(monkeypatch):
    def responder(f, i):
        if i == 0:
            return page("customers", [{"id": "c1"}], has_next=True, end="n1")
        return page("customers", [{"id": "c2"}])

    fake = install(monkeypatch, responder)
    records, end = connector().read_table("customers", {"cursor": "ignored"}, {})
    assert [r["id"] for r in records] == ["c1", "c2"]
    assert end is None
    assert [b["variables"]["after"] for b in fake.bodies()] == [None, "n1"]
    assert fake.bodies()[0]["variables"]["input"] == {}


def pm_edges(ids, has_next, end):
    return {
        "pageInfo": {"hasNextPage": has_next, "endCursor": end},
        "edges": [{"node": {"id": i}} for i in ids],
    }


def test_payment_methods_follow_up_paging_and_customer_pages(monkeypatch):
    def responder(f, i):
        if i == 0:
            customers = {
                "pageInfo": {"hasNextPage": True, "endCursor": "cust-page-2"},
                "edges": [
                    {"node": {"id": "c1", "paymentMethods": pm_edges(["p1"], True, "pm1")}}
                ],
            }
            return FakeResponse(body={"data": {"customers": customers}})
        if i == 1:
            return FakeResponse(
                body={"data": {"node": {"paymentMethods": pm_edges(["p2"], False, None)}}}
            )
        customers = {
            "pageInfo": {"hasNextPage": False, "endCursor": None},
            "edges": [{"node": {"id": "c2", "paymentMethods": pm_edges(["p3"], False, None)}}],
        }
        return FakeResponse(body={"data": {"customers": customers}})

    fake = install(monkeypatch, responder)
    records, end = connector().read_table("payment_methods", None, {})
    rows = list(records)
    assert [(r["id"], r["customer_id"]) for r in rows] == [
        ("p1", "c1"),
        ("p2", "c1"),
        ("p3", "c2"),
    ]
    assert end is None
    first, follow_up, third = fake.bodies()
    assert first["variables"] == {
        "input": {},
        "first": bt.PAGE_SIZE,
        "after": None,
        "pmFirst": bt.NESTED_PAGE_SIZE,
    }
    assert follow_up["variables"] == {"id": "c1", "first": bt.NESTED_PAGE_SIZE, "after": "pm1"}
    assert third["variables"]["after"] == "cust-page-2"


# ---------------------------------------------------------------- REST


def xml_response(text):
    return FakeResponse(text=text)


def test_subscriptions_two_step_search_batches_ids(monkeypatch):
    def responder(f, i):
        if i == 0:
            return xml_response(
                '<search-results><page-size type="integer">2</page-size>'
                '<ids type="array"><item>a</item><item>b</item><item>c&amp;d</item></ids>'
                "</search-results>"
            )
        batches = {
            1: ("a", "b"),
            2: ("c&d",),
        }
        items = "".join(
            f"<subscription><id>{s.replace('&', '&amp;')}</id><never-expires type=\"boolean\">true</never-expires>"
            '<failure-count type="integer">3</failure-count>'
            '<transactions type="array"><item><id>x</id></item></transactions>'
            "</subscription>"
            for s in batches[i]
        )
        return xml_response(f'<subscriptions type="collection">{items}</subscriptions>')

    fake = install(monkeypatch, responder)
    records, end = connector().read_table("subscriptions", {"cursor": "x"}, {})
    rows = list(records)
    assert [r["id"] for r in rows] == ["a", "b", "c&d"]
    assert rows[0]["never_expires"] is True and rows[0]["failure_count"] == 3
    assert "transactions" not in rows[0]
    assert end is None
    urls = [c["url"] for c in fake.calls]
    assert urls[0].endswith("/merchants/m1/subscriptions/advanced_search_ids")
    assert urls[1].endswith("/subscriptions/advanced_search")
    assert fake.calls[0]["data"] == b"<search/>"
    assert b"<item>a</item><item>b</item>" in fake.calls[1]["data"]
    assert b"<item>c&amp;d</item>" in fake.calls[2]["data"]
    assert fake.calls[0]["headers"]["X-ApiVersion"] == bt.REST_API_VERSION


def test_merchant_accounts_pages_until_total_reached(monkeypatch):
    def responder(f, i):
        total = '<total-items type="integer">3</total-items><page-size type="integer">2</page-size>'
        ids = ("a", "b") if i == 0 else ("c",)
        items = "".join(
            f'<merchant-account><id>{m}</id><default type="boolean">false</default>'
            "<business-details><legal-name>L</legal-name></business-details>"
            "</merchant-account>"
            for m in ids
        )
        return xml_response(f'<merchant-accounts type="collection">{total}{items}</merchant-accounts>')

    fake = install(monkeypatch, responder)
    records, end = connector().read_table("merchant_accounts", None, {})
    rows = list(records)
    assert [r["id"] for r in rows] == ["a", "b", "c"]
    assert rows[0]["business_details"] == {"legal_name": "L"}
    assert end is None
    assert [c["params"] for c in fake.calls] == [{"page": 1}, {"page": 2}]
    assert fake.calls[0]["method"] == "GET"


def test_invalid_xml_raises_runtime_error(monkeypatch):
    install(monkeypatch, lambda f, i: xml_response("<not-xml"))
    with pytest.raises(RuntimeError, match="invalid XML"):
        list(connector().read_table("merchant_accounts", None, {})[0])
