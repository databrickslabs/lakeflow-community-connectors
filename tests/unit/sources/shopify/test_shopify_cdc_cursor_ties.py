"""Regression tests for Shopify CDC admission-cap cursor ties.

When ``max_records_per_batch`` cuts a batch in the middle of records that
share one ``updated_at``, the next call's exclusive ``> since`` filter
must not skip the rest of that group. Shopify timestamps have second
precision, so ties are common.

These exercise the CDC readers directly (no network). ``paginate_get`` /
``api_get`` are stubbed; ``_init_time`` is raised so the init-time cap
does not filter the fixtures.
"""

from databricks.labs.community_connector.sources.shopify import shopify as shopify_mod
from databricks.labs.community_connector.sources.shopify.shopify import (
    ShopifyLakeflowConnect,
    _MAX_POST_CAP_LOOKAHEAD_ORDERS,
)

# Comfortably after every fixture timestamp so the init-time cap is inert.
_FAR_FUTURE = "2099-01-01T00:00:00Z"


def _connector() -> ShopifyLakeflowConnect:
    conn = ShopifyLakeflowConnect(
        {
            "shop": "simulator-shop",
            "access_token": "simulator-fake-token",
            "api_version": "2026-04",
        }
    )
    conn._init_time = _FAR_FUTURE
    return conn


def _drain(result):
    records, end_offset = result
    return list(records), end_offset


def test_cdc_soft_cap_does_not_skip_tied_updated_at(monkeypatch):
    """A hard cap of 2 inside a three-record ``updated_at`` tie group must
    still emit the whole group. Otherwise the next call's ``<= since``
    skip permanently drops the un-emitted ties."""
    conn = _connector()
    tie = "2024-06-15T16:30:00Z"
    later = "2024-06-15T16:30:01Z"
    arrival = [
        {"id": 1, "updated_at": "2024-06-15T16:29:00Z"},
        {"id": 2, "updated_at": tie},
        {"id": 3, "updated_at": tie},
        {"id": 4, "updated_at": tie},
        {"id": 5, "updated_at": later},
    ]

    monkeypatch.setattr(shopify_mod, "paginate_get", lambda *args, **kwargs: iter(arrival))

    records, end_offset = _drain(
        conn._read_cdc_table(
            {},
            {"max_records_per_batch": "2"},
            table_name="customers",
            response_key="customers",
        )
    )
    # Whole tie group drained past the soft cap; the later record is excluded
    # (strictly greater cursor ends the batch).
    assert [r["id"] for r in records] == [1, 2, 3, 4]
    assert end_offset == {"updated_at": tie}

    records2, _end2 = _drain(
        conn._read_cdc_table(
            {"updated_at": tie},
            {"max_records_per_batch": "2"},
            table_name="customers",
            response_key="customers",
        )
    )
    assert [r["id"] for r in records2] == [5]


def test_cdc_soft_cap_stops_on_missing_updated_at_after_cap(monkeypatch):
    """A record with no ``updated_at`` after the cap ends the drain.

    Two tied records then a missing timestamp, cap 1: emit the ties and
    stop so the missing-timestamp row (and anything after it) is not
    appended. Fails on master, which hard-stops at the cap and never
    reaches the missing-timestamp guard.
    """
    conn = _connector()
    tie = "2024-06-15T16:30:00Z"
    arrival = [
        {"id": 1, "updated_at": tie},
        {"id": 2, "updated_at": tie},
        {"id": 3},
        {"id": 4, "updated_at": "2024-06-15T16:30:01Z"},
    ]

    monkeypatch.setattr(
        shopify_mod, "paginate_get", lambda *args, **kwargs: iter(arrival)
    )

    records, end_offset = _drain(
        conn._read_cdc_table(
            {},
            {"max_records_per_batch": "1"},
            table_name="customers",
            response_key="customers",
        )
    )
    assert [r["id"] for r in records] == [1, 2]
    assert end_offset == {"updated_at": tie}


def _stub_per_order(monkeypatch, orders, by_order):
    """Stub order discovery and per-order sub-resource reads.

    Returns ``(fetched, discovery_params)``: the order ids whose
    sub-resource was requested, in request order, and the params passed
    to the orders discovery call.
    """
    fetched: list[int] = []
    discovery_params: dict = {}

    def _fake_paginate_get(session, url, params, label, response_key):
        discovery_params.update(params)
        return iter(orders)

    def _fake_api_get(session, url, params, label):
        order_id = int(url.removesuffix(".json").split("/")[-2])
        fetched.append(order_id)
        return {label: by_order[order_id]}, None

    monkeypatch.setattr(shopify_mod, "paginate_get", _fake_paginate_get)
    monkeypatch.setattr(shopify_mod, "api_get", _fake_api_get)
    return fetched, discovery_params


def _chain_per_order(conn, sub_resource, cursor_field, cap, limit=10):
    """Chain capped reads until the offset stops moving."""
    emitted: list[int] = []
    offset: dict = {}
    end_offset: dict = {}
    batches: list[list[int]] = []
    for _ in range(limit):
        records, end_offset = _drain(
            conn._read_per_order_table(
                offset,
                {"max_records_per_batch": str(cap)},
                sub_resource=sub_resource,
                cursor_field=cursor_field,
            )
        )
        batches.append([r["id"] for r in records])
        emitted.extend(r["id"] for r in records)
        if end_offset == offset:
            break
        offset = end_offset
    return emitted, batches, end_offset


def test_per_order_soft_cap_does_not_skip_tied_cursor(monkeypatch):
    """Fulfillments sharing ``updated_at`` in the same order must not be
    split at ``max_records_per_batch``; the next exclusive resume would
    skip the rest of the group. The look-ahead still fetches later
    orders in the window but emits only boundary ties from them."""
    conn = _connector()
    tie = "2024-07-25T14:00:00-07:00"
    later = "2024-07-25T14:00:01-07:00"
    orders = [
        {"id": 101, "updated_at": tie},
        {"id": 102, "updated_at": later},
    ]
    by_order = {
        101: [
            {"id": 1, "order_id": 101, "updated_at": "2024-07-25T13:00:00-07:00"},
            {"id": 2, "order_id": 101, "updated_at": tie},
            {"id": 3, "order_id": 101, "updated_at": tie},
            {"id": 4, "order_id": 101, "updated_at": tie},
        ],
        102: [
            {"id": 5, "order_id": 102, "updated_at": later},
        ],
    }
    fetched, _params = _stub_per_order(monkeypatch, orders, by_order)

    records, end_offset = _drain(
        conn._read_per_order_table(
            {},
            {"max_records_per_batch": "2"},
            sub_resource="fulfillments",
            cursor_field="updated_at",
        )
    )
    assert [r["id"] for r in records] == [1, 2, 3, 4]
    assert end_offset == {"updated_at": tie}
    # Cap landed in order 101. Order 102 is still fetched; its later
    # child is left for the next exclusive resume.
    assert fetched == [101, 102]

    fetched.clear()
    records2, _end2 = _drain(
        conn._read_per_order_table(
            end_offset,
            {"max_records_per_batch": "2"},
            sub_resource="fulfillments",
            cursor_field="updated_at",
        )
    )
    assert [r["id"] for r in records2] == [5]


def test_per_order_cap_looks_ahead_through_later_orders_in_window(monkeypatch):
    """After the cap, the look-ahead fetches later orders within the
    bound and emits children whose cursor is at or before the batch's
    maximum (a tied child and an older child in a later order). Newer
    children wait for the next exclusive resume. Row ids ``[1, 2, 3, 5]``
    fail on master, which stops at order 101 with ``[1, 2]``. First-read
    ``fetched == [101, 102, 103, 104]``."""
    conn = _connector()
    older = "2024-07-25T13:00:00-07:00"
    tie = "2024-07-25T14:00:00-07:00"
    later = "2024-07-25T14:00:01-07:00"
    much_later = "2024-07-25T15:00:00-07:00"
    orders = [
        {"id": 101, "updated_at": tie},
        {"id": 102, "updated_at": later},
        {"id": 103, "updated_at": much_later},
        {"id": 104, "updated_at": much_later},
    ]
    by_order = {
        101: [
            {"id": 1, "order_id": 101, "updated_at": older},
            {"id": 2, "order_id": 101, "updated_at": tie},
        ],
        102: [],
        103: [
            {"id": 3, "order_id": 103, "updated_at": older},
            {"id": 5, "order_id": 103, "updated_at": tie},
        ],
        104: [
            {"id": 4, "order_id": 104, "updated_at": later},
        ],
    }
    fetched, _params = _stub_per_order(monkeypatch, orders, by_order)

    records, end_offset = _drain(
        conn._read_per_order_table(
            {},
            {"max_records_per_batch": "2"},
            sub_resource="fulfillments",
            cursor_field="updated_at",
        )
    )
    # Child 3 is older than max_seen in later order 103; child 5 is a
    # boundary tie in that same later order. Master emits only [1, 2].
    assert [r["id"] for r in records] == [1, 2, 3, 5]
    assert end_offset == {"updated_at": tie}
    assert fetched == [101, 102, 103, 104]

    fetched.clear()
    records2, _end2 = _drain(
        conn._read_per_order_table(
            end_offset,
            {"max_records_per_batch": "2"},
            sub_resource="fulfillments",
            cursor_field="updated_at",
        )
    )
    assert [r["id"] for r in records2] == [4]


def test_per_order_cap_looks_ahead_at_limit_emits_nth_later_order(monkeypatch):
    """The Nth later order after the cap is fetched and its
    ``ts <= max_seen`` children (older and tied) are emitted. Row ids
    ``[1, 2, 3]`` fail on master, which stops at order 101 with ``[1]``."""
    conn = _connector()
    older = "2024-07-25T13:00:00-07:00"
    tie = "2024-07-25T14:00:00-07:00"
    n = _MAX_POST_CAP_LOOKAHEAD_ORDERS
    nth_later = 101 + n
    orders = [{"id": 101, "updated_at": tie}]
    by_order: dict[int, list[dict]] = {
        101: [{"id": 1, "order_id": 101, "updated_at": tie}],
    }
    for i in range(n):
        oid = 102 + i
        orders.append({"id": oid, "updated_at": tie})
        if oid == nth_later:
            by_order[oid] = [
                {"id": 2, "order_id": oid, "updated_at": older},
                {"id": 3, "order_id": oid, "updated_at": tie},
            ]
        else:
            by_order[oid] = []
    fetched, _params = _stub_per_order(monkeypatch, orders, by_order)

    records, end_offset = _drain(
        conn._read_per_order_table(
            {},
            {"max_records_per_batch": "1"},
            sub_resource="fulfillments",
            cursor_field="updated_at",
        )
    )
    assert [r["id"] for r in records] == [1, 2, 3]
    assert end_offset == {"updated_at": tie}
    assert fetched == list(range(101, 102 + n))
    assert nth_later in fetched


def test_per_order_cap_looks_ahead_stops_after_limit(monkeypatch):
    """The (N+1)th later order after the cap is not fetched. The Nth
    later order is still fetched, so this fails on master (which stops
    at order 101) rather than only asserting an absence master already
    satisfies."""
    conn = _connector()
    older = "2024-07-25T13:00:00-07:00"
    tie = "2024-07-25T14:00:00-07:00"
    n = _MAX_POST_CAP_LOOKAHEAD_ORDERS
    nth_later = 101 + n
    extra_id = 102 + n
    orders = [{"id": 101, "updated_at": tie}]
    by_order: dict[int, list[dict]] = {
        101: [{"id": 1, "order_id": 101, "updated_at": tie}],
    }
    for i in range(n):
        oid = 102 + i
        orders.append({"id": oid, "updated_at": tie})
        by_order[oid] = []
    orders.append({"id": extra_id, "updated_at": tie})
    by_order[extra_id] = [
        {"id": 99, "order_id": extra_id, "updated_at": older},
        {"id": 100, "order_id": extra_id, "updated_at": tie},
    ]
    fetched, _params = _stub_per_order(monkeypatch, orders, by_order)

    records, end_offset = _drain(
        conn._read_per_order_table(
            {},
            {"max_records_per_batch": "1"},
            sub_resource="fulfillments",
            cursor_field="updated_at",
        )
    )
    ids = [r["id"] for r in records]
    assert ids == [1]
    assert 99 not in ids
    assert 100 not in ids
    assert end_offset == {"updated_at": tie}
    assert fetched == list(range(101, 102 + n))
    assert nth_later in fetched
    assert extra_id not in fetched


def test_per_order_cap_keeps_tied_child_in_later_order_updated_after_boundary(
    monkeypatch,
):
    """Later-order tie: cap 1, order 101 at the tie with child 1 at the
    tie, order 102 updated after the tie with child 2 at the tie and
    child 3 after. The look-ahead must emit [1, 2] in the first read.
    Stopping at the first later order with ``updated_at`` after the
    boundary permanently loses child 2. The chained second read from
    that offset must return [3]. Fails on master."""
    conn = _connector()
    tie = "2024-07-25T14:00:00Z"
    later = "2024-07-25T14:00:01Z"
    orders = [
        {"id": 101, "updated_at": tie},
        {"id": 102, "updated_at": later},
    ]
    by_order = {
        101: [{"id": 1, "order_id": 101, "updated_at": tie}],
        102: [
            {"id": 2, "order_id": 102, "updated_at": tie},
            {"id": 3, "order_id": 102, "updated_at": later},
        ],
    }
    fetched, _params = _stub_per_order(monkeypatch, orders, by_order)

    emitted, batches, final_offset = _chain_per_order(
        conn, "fulfillments", "updated_at", 1
    )
    # Completeness across chained reads. Master and e391658 lose child 2
    # (``batches[0] == [1]``, ``batches[1] == [3]``).
    assert emitted == [1, 2, 3]
    assert batches[0] == [1, 2]
    assert batches[1] == [3]
    assert final_offset == {"updated_at": _FAR_FUTURE}

    fetched.clear()
    records, end_offset = _drain(
        conn._read_per_order_table(
            {},
            {"max_records_per_batch": "1"},
            sub_resource="fulfillments",
            cursor_field="updated_at",
        )
    )
    assert [r["id"] for r in records] == [1, 2]
    assert end_offset == {"updated_at": tie}
    assert fetched == [101, 102]

    fetched.clear()
    records2, _end2 = _drain(
        conn._read_per_order_table(
            end_offset,
            {"max_records_per_batch": "1"},
            sub_resource="fulfillments",
            cursor_field="updated_at",
        )
    )
    assert [r["id"] for r in records2] == [3]


def test_per_order_cap_looks_ahead_through_window_for_boundary_ties(monkeypatch):
    """The look-ahead fetches later orders even when they were updated
    after the boundary, and emits children whose cursor is at or before
    the batch's maximum (older child 2 and ties 3 and 5). Newer children
    wait for the next read. Row ids ``[1, 2, 3, 5]`` fail on master,
    which stops at order 101 with ``[1]``."""
    conn = _connector()
    older = "2024-07-25T13:00:00-07:00"
    tie = "2024-07-25T14:00:00-07:00"
    later = "2024-07-25T14:00:01-07:00"
    orders = [
        {"id": 101, "updated_at": tie},
        {"id": 102, "updated_at": tie},
        {"id": 103, "updated_at": later},
        {"id": 104, "updated_at": later},
    ]
    by_order = {
        101: [
            {"id": 1, "order_id": 101, "updated_at": tie},
        ],
        102: [
            {"id": 2, "order_id": 102, "updated_at": older},
            {"id": 3, "order_id": 102, "updated_at": tie},
            {"id": 4, "order_id": 102, "updated_at": later},
        ],
        103: [
            {"id": 5, "order_id": 103, "updated_at": tie},
        ],
        104: [],
    }
    fetched, _params = _stub_per_order(monkeypatch, orders, by_order)

    records, end_offset = _drain(
        conn._read_per_order_table(
            {},
            {"max_records_per_batch": "1"},
            sub_resource="fulfillments",
            cursor_field="updated_at",
        )
    )
    assert [r["id"] for r in records] == [1, 2, 3, 5]
    assert end_offset == {"updated_at": tie}
    assert fetched == [101, 102, 103, 104]


def test_per_order_cap_keeps_older_child_listed_after_cap(monkeypatch):
    """Children of one order are not listed by cursor. A child listed after
    the cap with an older cursor (but newer than the start offset) must
    still be emitted, because the returned offset is the boundary value and
    the next read's ``<= since`` filter would skip it for good."""
    conn = _connector()
    orders = [{"id": 101, "updated_at": "2024-07-25T14:00:00-07:00"}]
    by_order = {
        101: [
            {"id": 1, "order_id": 101, "updated_at": "2024-07-25T13:00:00-07:00"},
            {"id": 2, "order_id": 101, "updated_at": "2024-07-25T14:00:00-07:00"},
            {"id": 3, "order_id": 101, "updated_at": "2024-07-25T13:30:00-07:00"},
        ],
    }
    _stub_per_order(monkeypatch, orders, by_order)

    emitted, _batches, end_offset = _chain_per_order(
        conn, "fulfillments", "updated_at", 2
    )
    assert sorted(emitted) == [1, 2, 3]
    # First read finishes the capped order with the max child cursor;
    # the next read drains the window and advances to init time.
    assert end_offset == {"updated_at": _FAR_FUTURE}


def test_per_order_cap_keeps_tied_children_in_later_orders(monkeypatch):
    """One fulfillment per order, all at the same ``updated_at``, cap of 1.
    Each order's ``updated_at`` is that same timestamp, so the look-ahead
    reads the later orders. The first read returns order 101's child and
    the boundary cursor. The next read's ``<= since`` filter would skip
    the later tied children, so they have to be emitted in the first read.
    Fails on master, which stops at the order boundary and loses ids 2
    and 3."""
    conn = _connector()
    tie = "2024-07-25T14:00:00-07:00"
    orders = [
        {"id": 101, "updated_at": tie},
        {"id": 102, "updated_at": tie},
        {"id": 103, "updated_at": tie},
    ]
    by_order = {
        101: [{"id": 1, "order_id": 101, "updated_at": tie}],
        102: [{"id": 2, "order_id": 102, "updated_at": tie}],
        103: [{"id": 3, "order_id": 103, "updated_at": tie}],
    }
    fetched, _params = _stub_per_order(monkeypatch, orders, by_order)

    records, end_offset = _drain(
        conn._read_per_order_table(
            {},
            {"max_records_per_batch": "1"},
            sub_resource="fulfillments",
            cursor_field="updated_at",
        )
    )
    assert [r["id"] for r in records] == [1, 2, 3]
    assert end_offset == {"updated_at": tie}
    assert fetched == [101, 102, 103]

    emitted, _batches, end_offset = _chain_per_order(conn, "fulfillments", "updated_at", 1)
    assert sorted(emitted) == [1, 2, 3]
    assert end_offset == {"updated_at": _FAR_FUTURE}


def test_refunds_cap_keeps_tied_children_in_later_orders(monkeypatch):
    """Same cross-order tie for ``refunds``, whose cursor is ``created_at``.
    The look-ahead reads later orders in the window and emits the tied
    refund on order 102. Order 103's newer refund is left for the next
    exclusive resume. Fails on master, which loses id 2."""
    conn = _connector()
    tie = "2024-07-25T14:00:00-07:00"
    later = "2024-07-25T14:00:01-07:00"
    orders = [
        {"id": 101, "updated_at": tie},
        {"id": 102, "updated_at": tie},
        {"id": 103, "updated_at": later},
    ]
    by_order = {
        101: [{"id": 1, "order_id": 101, "created_at": tie}],
        102: [{"id": 2, "order_id": 102, "created_at": tie}],
        103: [{"id": 3, "order_id": 103, "created_at": later}],
    }
    fetched, _params = _stub_per_order(monkeypatch, orders, by_order)

    records, end_offset = _drain(
        conn._read_per_order_table(
            {},
            {"max_records_per_batch": "1"},
            sub_resource="refunds",
            cursor_field="created_at",
        )
    )
    assert [r["id"] for r in records] == [1, 2]
    assert end_offset == {"created_at": tie}
    assert fetched == [101, 102, 103]

    emitted, batches, end_offset = _chain_per_order(conn, "refunds", "created_at", 1)
    assert emitted == [1, 2, 3]
    assert batches[0] == [1, 2]
    assert batches[1] == [3]
    assert end_offset == {"created_at": _FAR_FUTURE}
