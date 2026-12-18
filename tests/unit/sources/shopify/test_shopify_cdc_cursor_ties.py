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


def test_per_order_soft_cap_does_not_skip_tied_cursor(monkeypatch):
    """Fulfillments sharing ``updated_at`` in the same order must not be
    split at ``max_records_per_batch``; the next strict ``> since`` resume
    would skip the rest of the group."""
    conn = _connector()
    tie = "2024-07-25T14:00:00-07:00"
    later = "2024-07-25T14:00:01-07:00"
    orders = [{"id": 101}, {"id": 102}]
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

    monkeypatch.setattr(shopify_mod, "paginate_get", lambda *args, **kwargs: iter(orders))

    fetched: list[int] = []

    def _fake_api_get(session, url, params, label):
        order_id = int(url.removesuffix(".json").split("/")[-2])
        fetched.append(order_id)
        return {label: by_order[order_id]}, None

    monkeypatch.setattr(shopify_mod, "api_get", _fake_api_get)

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
    # Cap landed in order 101. Later orders are still fetched to look for
    # children tied at the boundary cursor; order 102's child is newer, so
    # it is left for the next read.
    assert fetched == [101, 102]

    fetched.clear()
    records2, _end2 = _drain(
        conn._read_per_order_table(
            {"updated_at": tie},
            {"max_records_per_batch": "2"},
            sub_resource="fulfillments",
            cursor_field="updated_at",
        )
    )
    assert [r["id"] for r in records2] == [5]


def test_per_order_cap_does_not_fetch_later_empty_or_older_orders(monkeypatch):
    """After the cap, later orders are fetched only to collect children tied
    at the boundary cursor. Empty orders, older children and newer children
    in those orders are not emitted in this batch."""
    conn = _connector()
    older = "2024-07-25T13:00:00-07:00"
    tie = "2024-07-25T14:00:00-07:00"
    later = "2024-07-25T14:00:01-07:00"
    orders = [{"id": 101}, {"id": 102}, {"id": 103}, {"id": 104}]
    by_order = {
        101: [
            {"id": 1, "order_id": 101, "updated_at": older},
            {"id": 2, "order_id": 101, "updated_at": tie},
        ],
        102: [],
        103: [
            {"id": 3, "order_id": 103, "updated_at": older},
        ],
        104: [
            {"id": 4, "order_id": 104, "updated_at": later},
        ],
    }

    monkeypatch.setattr(shopify_mod, "paginate_get", lambda *args, **kwargs: iter(orders))

    fetched: list[int] = []

    def _fake_api_get(session, url, params, label):
        order_id = int(url.removesuffix(".json").split("/")[-2])
        fetched.append(order_id)
        return {label: by_order[order_id]}, None

    monkeypatch.setattr(shopify_mod, "api_get", _fake_api_get)

    records, end_offset = _drain(
        conn._read_per_order_table(
            {},
            {"max_records_per_batch": "2"},
            sub_resource="fulfillments",
            cursor_field="updated_at",
        )
    )
    assert [r["id"] for r in records] == [1, 2]
    assert end_offset == {"updated_at": tie}
    assert fetched == [101, 102, 103, 104]


def test_per_order_cap_keeps_older_child_listed_after_cap(monkeypatch):
    """Children of one order are not listed by cursor. A child listed after
    the cap with an older cursor (but newer than the start offset) must
    still be emitted, because the returned offset is the boundary value and
    the next read's ``<= since`` filter would skip it for good."""
    conn = _connector()
    orders = [{"id": 101}]
    by_order = {
        101: [
            {"id": 1, "order_id": 101, "updated_at": "2024-07-25T13:00:00-07:00"},
            {"id": 2, "order_id": 101, "updated_at": "2024-07-25T14:00:00-07:00"},
            {"id": 3, "order_id": 101, "updated_at": "2024-07-25T13:30:00-07:00"},
        ],
    }

    monkeypatch.setattr(shopify_mod, "paginate_get", lambda *args, **kwargs: iter(orders))
    monkeypatch.setattr(
        shopify_mod,
        "api_get",
        lambda session, url, params, label: ({label: by_order[101]}, None),
    )

    emitted: list[int] = []
    offset: dict = {}
    end_offset: dict = {}
    for _ in range(5):
        records, end_offset = _drain(
            conn._read_per_order_table(
                offset,
                {"max_records_per_batch": "2"},
                sub_resource="fulfillments",
                cursor_field="updated_at",
            )
        )
        emitted.extend(r["id"] for r in records)
        if end_offset == offset:
            break
        offset = end_offset

    assert sorted(emitted) == [1, 2, 3]
    # First read finishes the capped order with the max child cursor;
    # the next read drains the window and advances to init time.
    assert end_offset == {"updated_at": _FAR_FUTURE}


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


def _stub_orders(monkeypatch, orders, by_order):
    monkeypatch.setattr(shopify_mod, "paginate_get", lambda *args, **kwargs: iter(orders))

    def _fake_api_get(session, url, params, label):
        order_id = int(url.removesuffix(".json").split("/")[-2])
        return {label: by_order[order_id]}, None

    monkeypatch.setattr(shopify_mod, "api_get", _fake_api_get)


def test_per_order_cap_keeps_tied_children_in_later_orders(monkeypatch):
    """One fulfillment per order, all at the same ``updated_at``, cap of 1.
    The first read returns order 101's child and the boundary cursor. The
    next read's ``<= since`` filter would skip order 102's child, so it has
    to be emitted in the first read. Fails on master, which stops at the
    order boundary and loses id 2."""
    conn = _connector()
    tie = "2024-07-25T14:00:00-07:00"
    orders = [{"id": 101}, {"id": 102}, {"id": 103}]
    by_order = {
        101: [{"id": 1, "order_id": 101, "updated_at": tie}],
        102: [{"id": 2, "order_id": 102, "updated_at": tie}],
        103: [{"id": 3, "order_id": 103, "updated_at": tie}],
    }
    _stub_orders(monkeypatch, orders, by_order)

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

    emitted, _batches, end_offset = _chain_per_order(conn, "fulfillments", "updated_at", 1)
    assert sorted(emitted) == [1, 2, 3]
    assert end_offset == {"updated_at": _FAR_FUTURE}


def test_refunds_cap_keeps_tied_children_in_later_orders(monkeypatch):
    """Same cross-order tie for ``refunds``, whose cursor is ``created_at``.
    A newer refund in a later order is left for the next read. Fails on
    master, which loses id 2."""
    conn = _connector()
    tie = "2024-07-25T14:00:00-07:00"
    later = "2024-07-25T14:00:01-07:00"
    orders = [{"id": 101}, {"id": 102}, {"id": 103}]
    by_order = {
        101: [{"id": 1, "order_id": 101, "created_at": tie}],
        102: [{"id": 2, "order_id": 102, "created_at": tie}],
        103: [{"id": 3, "order_id": 103, "created_at": later}],
    }
    _stub_orders(monkeypatch, orders, by_order)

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

    emitted, batches, end_offset = _chain_per_order(conn, "refunds", "created_at", 1)
    assert sorted(emitted) == [1, 2, 3]
    assert batches[1] == [3]
    assert end_offset == {"created_at": _FAR_FUTURE}
