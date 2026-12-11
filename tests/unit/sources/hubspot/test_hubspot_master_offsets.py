"""v0.1.0 checkpoints must keep working, with no skipped rows, after the upgrade.

v0.1.0 searched ``updatedAt GTE checkpoint`` and stored the latest
``updatedAt`` it emitted; its delete offset is the latest ``archivedAt``
emitted. A v0.1.0 page/batch boundary can fall inside a group of records
sharing one timestamp, so those rows must still be read after the upgrade.
"""

import gc
import os
import tempfile
import tracemalloc
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlparse

import pytest
from requests import Request

from databricks.labs.community_connector.source_simulator.specs.hubspot.handlers.search import (
    serve_search,
)
from tests.unit.sources.hubspot.test_hubspot_custom_objects import _Response, _connector_class

T1 = "2026-01-02T00:00:00.000Z"
T2 = "2026-01-02T00:00:05.000Z"
INIT = "2026-01-03T00:00:00.000Z"
METADATA = {
    "property_names": [], "associations": [], "association_value_mode": "ids",
    "numeric_value_mode": "bigint", "cursor_property_field": "lastmodifieddate",
    "ingestion_type": "cdc_with_deletes",
}


def _contact(identity, stamp):
    return {"id": str(identity), "createdAt": T1, "updatedAt": stamp,
            "archived": False, "properties": {}}


def _discovered(generated):
    """A connector whose (empty) custom-object discovery already ran offline."""
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    with patch("requests.get", return_value=_Response({"results": []})):
        conn.list_tables()
    conn._init_ts = INIT
    conn.list_tables = Mock(return_value=["contacts"])
    return conn


def _connector(generated, corpus):
    conn = _discovered(generated)
    conn.read_table_metadata = Mock(return_value=dict(METADATA))

    def post(url, **kwargs):
        return serve_search(Request("POST", url, json=kwargs["json"]).prepare(), None, corpus)

    return conn, post


@pytest.mark.parametrize("generated", [False, True])
def test_master_checkpoint_rereads_records_tied_at_its_timestamp(generated):
    # v0.1.0 stopped after contact 1 (a page/batch boundary) and stored T1.
    corpus = {"contacts": [_contact(1, T1), _contact(2, T1), _contact(3, T2)]}
    conn, post = _connector(generated, corpus)
    with patch("requests.post", side_effect=post), patch("time.sleep"):
        rows, offset = conn.read_table("contacts", {"updatedAt": T1}, {})
        rows = list(rows)
    # 2 sits exactly at the checkpoint and must not be skipped; 1 is re-read
    # (idempotent PK merge), exactly as v0.1.0's GTE search would.
    assert [row["id"] for row in rows] == ["1", "2", "3"]
    assert offset == {"updatedAt": T2}


@pytest.mark.parametrize("generated", [False, True])
def test_checkpoint_tie_larger_than_the_batch_cap_still_progresses(generated):
    corpus = {"contacts": [_contact(i, T1) for i in range(1, 6)] + [_contact(9, T2)]}
    conn, post = _connector(generated, corpus)
    offset, emitted = {"updatedAt": T1}, []
    with patch("requests.post", side_effect=post), patch("time.sleep"):
        for _ in range(6):
            rows, offset = conn.read_table("contacts", offset, {"max_records_per_batch": "2"})
            emitted += [row["id"] for row in rows]
            if offset == {"updatedAt": T2}:
                break
    assert offset == {"updatedAt": T2}
    assert set(emitted) == {"1", "2", "3", "4", "5", "9"}


def _archived(identity, stamp):
    return {"id": str(identity), "archived": True, "archivedAt": stamp,
            "updatedAt": stamp, "createdAt": T1, "properties": {}}


@pytest.mark.parametrize("generated", [False, True])
def test_delete_offset_is_latest_archived_at_and_honors_the_batch_cap(generated):
    # ID order (HubSpot's listing order) differs from archivedAt order.
    archives = [_archived(5, "2026-01-02T00:00:03.000Z"), _archived(6, "2026-01-02T00:00:01.000Z"),
                _archived(7, "2026-01-02T00:00:03.000Z"), _archived(8, "2026-01-04T00:00:00.000Z")]
    conn = _discovered(generated)
    conn.read_table_metadata = Mock(return_value=dict(METADATA, associations=["companies"]))
    with patch("requests.get", return_value=_Response({"results": archives})), \
            patch("time.sleep"):
        # No checkpoint and a cap of 1: 6, then the whole 00:00:03 group (5, 7)
        # is not split, so a strict "> offset" resume skips nothing. 8 was
        # archived after init: returned like v0.1.0, with the offset capped.
        rows, offset = conn.read_table_deletes("contacts", {}, {"max_records_per_batch": "1"})
        rows = list(rows)
        assert [row["id"] for row in rows] == ["6"]
        assert offset == {"updatedAt": "2026-01-02T00:00:01.000Z"}
        assert rows[0]["companies"] == []  # association columns stay [] as on v0.1.0
        rows, offset = conn.read_table_deletes("contacts", offset, {"max_records_per_batch": "1"})
        assert [row["id"] for row in rows] == ["5", "7"]
        assert offset == {"updatedAt": "2026-01-02T00:00:03.000Z"}
        rows, offset = conn.read_table_deletes("contacts", offset, {})
        assert [row["id"] for row in rows] == ["8"]
        assert offset == {"updatedAt": INIT}
        # Caught up at the init-time cap: short-circuit, offset unchanged.
        rows, repeat = conn.read_table_deletes("contacts", offset, {})
        assert list(rows) == [] and repeat == offset
    with patch("requests.get", return_value=_Response({"results": []})), patch("time.sleep"):
        rows, none = conn.read_table_deletes("contacts", {}, {})
        assert list(rows) == [] and none == {}


JAN1, JAN15, FEB1 = (
    "2026-01-01T00:00:00.000Z", "2026-01-15T00:00:00.000Z", "2026-02-01T00:00:00.000Z",
)


@pytest.mark.parametrize("generated", [False, True])
def test_incremental_returns_records_updated_after_init_like_master(generated):
    """v0.1.0: no upper bound on the search, offset capped at init time."""
    corpus = {"contacts": [_contact(1, JAN1), _contact(2, FEB1)]}
    conn, post = _connector(generated, corpus)
    conn._init_ts = JAN15
    with patch("requests.post", side_effect=post), patch("time.sleep"):
        rows, offset = conn.read_table("contacts", {"updatedAt": JAN1}, {})
        assert [row["id"] for row in rows] == ["1", "2"]
        assert offset == {"updatedAt": JAN15}
        # Same trigger: the capped offset short-circuits, as on v0.1.0.
        rows, again = conn.read_table("contacts", offset, {})
        assert list(rows) == [] and again == offset


@pytest.mark.parametrize("generated", [False, True])
def test_full_read_offset_is_the_real_latest_update_like_master(generated):
    conn = _discovered(generated)
    conn._init_ts = JAN15
    conn.read_table_metadata = Mock(return_value=dict(METADATA))
    page = {"results": [_contact(1, JAN1), _contact(2, FEB1)]}
    with patch("requests.get", return_value=_Response(page)), patch("time.sleep"):
        rows, offset = conn.read_table("contacts", {}, {})
    assert [row["id"] for row in rows] == ["1", "2"]
    assert offset == {"updatedAt": FEB1}


@pytest.mark.parametrize("generated", [False, True])
def test_search_cap_past_init_stops_instead_of_chasing_updates(generated):
    """Without an upper bound, a 10k-capped walk whose last timestamp is past
    init time stops (offset capped) rather than restarting indefinitely."""
    conn = _discovered(generated)
    conn._init_ts = JAN15
    conn.read_table_metadata = Mock(return_value=dict(METADATA))
    page = [_contact(1, "2026-01-10T00:00:00.000Z"), _contact(2, FEB1)]
    fetch = Mock(side_effect=[([], None, None), (page, 10_000, None)])
    conn._fetch_incremental_batch = fetch
    with patch("time.sleep"):
        rows, offset = conn.read_table("contacts", {"updatedAt": JAN1}, {})
    # 2 sits at the cap timestamp (past init) and was dropped from the batch;
    # the offset is the latest row emitted, so the next read resumes there.
    # (v0.1.0 had no 10k-window handling: HubSpot answered after=10000 with 400.)
    assert [row["id"] for row in rows] == ["1"]
    assert offset == {"updatedAt": "2026-01-10T00:00:00.000Z"}
    assert fetch.call_count == 2


@pytest.mark.parametrize("generated", [False, True])
def test_delete_window_is_spooled_to_disk_not_held_in_memory(generated):
    """10k archives of ~2 KB with a batch cap of 1: the whole window is
    scanned (ID-ordered archives), but payloads are spooled, so the Python
    heap peak stays far below the ~20 MB window."""
    total, page_size, blob = 10_000, 100, "x" * 2_000

    def get(url, **_kwargs):
        start = int((parse_qs(urlparse(url).query).get("after") or ["0"])[0])
        page = [dict(_archived(i, f"2026-01-02T00:00:{i % 50:02d}.000Z"),
                     properties={"note": f"{i:05d}{blob}"})  # distinct strings
                for i in range(start + 1, min(start + page_size, total) + 1)]
        body = {"results": page}
        if start + page_size < total:
            body["paging"] = {"next": {"after": str(start + page_size)}}
        return _Response(body)

    conn = _discovered(generated)
    conn.read_table_metadata = Mock(return_value=dict(METADATA))
    with patch("requests.get", side_effect=get), patch("time.sleep"):
        tracemalloc.start()
        try:
            rows, offset = conn.read_table_deletes(
                "contacts", {}, {"max_records_per_batch": "1"}
            )
            rows = list(rows)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
    window_bytes = total * len(blob)
    assert peak < window_bytes / 5, (peak, window_bytes)
    # Earliest archivedAt group (second 00): IDs 50, 100, ..., 10000.
    assert offset == {"updatedAt": "2026-01-02T00:00:00.000Z"}
    assert [row["id"] for row in rows][:3] == ["50", "100", "150"] and len(rows) == 200


@pytest.mark.parametrize("consume", [True, False])
def test_delete_spool_directory_is_removed(consume):
    """The on-disk window is removed after streaming, or when dropped unread."""
    conn = _discovered(False)
    conn.read_table_metadata = Mock(return_value=dict(METADATA))
    archives = {"results": [_archived(5, "2026-01-02T00:00:01.000Z")]}
    created = []
    real_mkdtemp = tempfile.mkdtemp

    def mkdtemp(*args, **kwargs):
        created.append(real_mkdtemp(*args, **kwargs))
        return created[-1]

    with patch("requests.get", return_value=_Response(archives)), patch("time.sleep"), \
            patch("tempfile.mkdtemp", side_effect=mkdtemp):
        rows, _ = conn.read_table_deletes("contacts", {}, {})
    assert created and os.path.isdir(created[0])
    if consume:
        assert [row["id"] for row in rows] == ["5"]
    else:
        del rows
        gc.collect()
    assert not os.path.exists(created[0])


@pytest.mark.parametrize("generated", [False, True])
def test_delete_read_with_nothing_new_keeps_the_v010_checkpoint(generated):
    conn = _discovered(generated)
    conn.read_table_metadata = Mock(return_value=dict(METADATA))
    archives = {"results": [_archived(5, "2026-01-02T00:00:01.000Z")]}
    checkpoint = {"updatedAt": "2026-01-02T00:00:03.000Z"}
    with patch("requests.get", return_value=_Response(archives)), patch("time.sleep"):
        rows, offset = conn.read_table_deletes("contacts", dict(checkpoint), {})
    assert list(rows) == [] and offset == checkpoint
