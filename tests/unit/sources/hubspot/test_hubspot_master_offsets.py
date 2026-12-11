"""v0.1.0 checkpoints must keep working, with no skipped rows, after the upgrade.

v0.1.0 searched ``updatedAt GTE checkpoint`` and stored the latest
``updatedAt`` it emitted; its delete offset is the latest ``archivedAt``
emitted. A v0.1.0 page/batch boundary can fall inside a group of records
sharing one timestamp, so those rows must still be read after the upgrade.
"""

from unittest.mock import Mock, patch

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
        # archived after init and waits for a later run.
        rows, offset = conn.read_table_deletes("contacts", {}, {"max_records_per_batch": "1"})
        assert [row["id"] for row in rows] == ["6"]
        assert offset == {"updatedAt": "2026-01-02T00:00:01.000Z"}
        assert rows[0]["companies"] == []  # association columns stay [] as on v0.1.0
        rows, offset = conn.read_table_deletes("contacts", offset, {"max_records_per_batch": "1"})
        assert [row["id"] for row in rows] == ["5", "7"]
        assert offset == {"updatedAt": "2026-01-02T00:00:03.000Z"}
        # Caught up: nothing new keeps the incoming (v0.1.0-format) checkpoint.
        rows, repeat = conn.read_table_deletes("contacts", offset, {})
        assert list(rows) == [] and repeat == offset
        rows, empty = conn.read_table_deletes(
            "contacts", {"updatedAt": "2026-01-02T00:00:03.000Z"}, {}
        )
        assert list(rows) == [] and empty == {"updatedAt": "2026-01-02T00:00:03.000Z"}
    with patch("requests.get", return_value=_Response({"results": []})), patch("time.sleep"):
        rows, none = conn.read_table_deletes("contacts", {}, {})
        assert list(rows) == [] and none == {}
