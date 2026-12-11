"""Archive reconciliation must not checkpoint past unordered, unscanned pages."""

import copy
from urllib.parse import parse_qs, urlparse
from unittest.mock import Mock, patch

import pytest
from pyspark.sql.types import _make_type_verifier

from databricks.labs.community_connector.sparkpds.lakeflow_datasource import IS_DELETE_FLOW
from tests.unit.sources.hubspot.test_hubspot_activity_consumer import ActivityAPI, FIELDS, consumer

UPPER = "2026-03-04T00:00:00.000Z"
START = {"updatedAt": "2026-02-28T00:00:00.000Z"}


class ArchiveAPI(ActivityAPI):
    def __init__(self, table):
        super().__init__(table)
        self.pages = [self.archived("1", "2026-03-03T00:00:00Z"),
                      self.archived("2", "2026-03-01T00:00:00Z"),
                      self.archived("3", "2026-03-05T00:00:00Z")]
        self.archive_calls = 0
        self.fail_page = None
        self.cycle = False

    def archived(self, identity, stamp):
        return {**self.parent(), "id": identity, "archived": True, "archivedAt": stamp}

    def get(self, url, **kwargs):
        if urlparse(url).path != f"/crm/objects/2026-09/{self.table}":
            return super().get(url, **kwargs)
        query = parse_qs(urlparse(url).query)
        assert query["archived"] == ["true"]
        index = int(query.get("after", ["0"])[0])
        self.archive_calls += 1
        # One successful page plus six bounded attempts for the failing page.
        assert self.archive_calls <= 7, "unbounded archive pagination"
        if index == self.fail_page:
            return Mock(status_code=503, text="synthetic later page failure")
        data = {"results": [self.pages[index]]}
        if index < len(self.pages) - 1:
            data["paging"] = {"next": {"after": "1" if self.cycle else str(index + 1)}}
        return Mock(status_code=200, json=lambda: copy.deepcopy(data))


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("table", [table for table in FIELDS if table != "meetings"])
def test_activity_archives_drain_pages_including_post_init_archives(table, generated):
    api = ArchiveAPI(table)
    with patch("requests.get", side_effect=api.get), patch("time.sleep", return_value=None):
        conn, schema, stream = consumer(table, generated)
        conn._init_ts = UPPER
        expected = "cdc" if table == "calls" else "cdc_with_deletes"
        assert conn.read_table_metadata(table, {})["ingestion_type"] == expected
        assert conn.read_table_metadata(
            table, {"calls_deletes": "true"}
        )["ingestion_type"] == "cdc_with_deletes"
        stream.options.update({IS_DELETE_FLOW: "true", "max_records_per_batch": "1"})
        if table == "calls":
            stream.options["calls_deletes"] = "true"
        rows, end = stream.read(dict(START))
        rows = list(rows)
        # "3" was archived after the connector started (UPPER); it is
        # returned as on master, while the offset stays capped at UPPER.
        assert {row.id for row in rows} == {"1", "2", "3"}
        assert all(row.archived is True for row in rows)
        assert {row.updatedAt for row in rows} == {
            "2026-03-03T00:00:00.000Z", "2026-03-01T00:00:00.000Z",
            "2026-03-05T00:00:00.000Z"}
        for row in rows:
            _make_type_verifier(schema)(row)
        assert end == {"updatedAt": UPPER}
        calls = api.archive_calls
        rows, repeat = stream.read(end)
        assert list(rows) == [] and repeat == end and api.archive_calls == calls


@pytest.mark.parametrize("generated", [False, True])
def test_archive_failure_after_first_page_raises_in_streaming_consumer(generated):
    api = ArchiveAPI("calls")
    api.fail_page = 1
    with patch("requests.get", side_effect=api.get), patch("time.sleep", return_value=None):
        conn, _, stream = consumer("calls", generated)
        conn._init_ts = UPPER
        start = dict(START)
        stream.options.update({IS_DELETE_FLOW: "true", "calls_deletes": "true"})
        with pytest.raises(Exception, match="HubSpot"):
            rows, _ = stream.read(start)
            list(rows)
    assert start == START


@pytest.mark.parametrize("generated", [False, True])
def test_archive_cursor_cycle_fails_closed(generated):
    api = ArchiveAPI("calls")
    api.cycle = True
    with patch("requests.get", side_effect=api.get), patch("time.sleep", return_value=None):
        conn, _, _ = consumer("calls", generated, numeric_value_mode="decimal")
        conn._init_ts = UPPER
        with pytest.raises(RuntimeError, match="cursor|pagination"):
            list(conn.read_table_deletes(
                "calls", dict(START), {
                    "calls_deletes": "true", "numeric_value_mode": "decimal",
                }
            )[0])


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("field,value", [("archived", False), ("archivedAt", None),
                                        ("archivedAt", "2026-03-01T00:00:00"),
                                        ("id", True), ("id", " ")])
def test_malformed_archive_raises_during_iteration(generated, field, value):
    api = ArchiveAPI("calls")
    api.pages[1][field] = value
    with patch("requests.get", side_effect=api.get), patch("time.sleep", return_value=None):
        conn, _, _ = consumer("calls", generated)
        conn._init_ts = UPPER
        start = dict(START)
        with pytest.raises((RuntimeError, ValueError)):
            list(conn.read_table_deletes(
                "calls", start, {"calls_deletes": "true"}
            )[0])
    assert start == START


@pytest.mark.parametrize("generated", [False, True])
def test_conflicting_duplicate_archive_raises_during_iteration(generated):
    api = ArchiveAPI("calls")
    api.pages[1]["id"] = "1"
    with patch("requests.get", side_effect=api.get), patch("time.sleep", return_value=None):
        conn, _, _ = consumer("calls", generated, numeric_value_mode="decimal")
        conn._init_ts = UPPER
        with pytest.raises(RuntimeError, match="Conflicting duplicate"):
            list(conn.read_table_deletes(
                "calls", dict(START), {
                    "calls_deletes": "true", "numeric_value_mode": "decimal",
                }
            )[0])


@pytest.mark.parametrize("generated", [False, True])
def test_identical_duplicate_archive_rows_are_deduplicated(generated):
    api = ArchiveAPI("calls")
    api.pages[1] = copy.deepcopy(api.pages[0])
    with patch("requests.get", side_effect=api.get), patch("time.sleep", return_value=None):
        conn, _, _ = consumer("calls", generated)
        conn._init_ts = UPPER
        rows, _ = conn.read_table_deletes(
            "calls", dict(START), {"calls_deletes": "true"}
        )
        assert [row["id"] for row in rows] == ["1", "3"]


@pytest.mark.parametrize("generated", [False, True])
def test_archive_rows_stream_before_later_pages(generated):
    api = ArchiveAPI("calls")
    with patch("requests.get", side_effect=api.get), patch("time.sleep", return_value=None):
        conn, _, _ = consumer("calls", generated)
        conn._init_ts = UPPER
        rows, offset = conn.read_table_deletes(
            "calls", dict(START), {"calls_deletes": "true"}
        )
        assert not isinstance(rows, list)
        assert api.archive_calls == 0
        assert next(rows)["id"] == "1"
        assert api.archive_calls == 1
        assert next(rows)["id"] == "2"
        assert api.archive_calls == 2
        assert next(rows)["id"] == "3"
        assert api.archive_calls == 3
        assert list(rows) == []
        assert offset == {"updatedAt": UPPER}


@pytest.mark.parametrize("generated", [False, True])
def test_archive_fresh_cursors_have_a_total_page_bound(generated):
    api = ArchiveAPI("calls")

    def get(url, **kwargs):
        if urlparse(url).path != "/crm/objects/2026-09/calls":
            return api.get(url, **kwargs)
        index = api.archive_calls
        api.archive_calls += 1
        return Mock(status_code=200, json=lambda: {
            "results": [api.archived(str(index), "2026-03-03T00:00:00Z")],
            "paging": {"next": {"after": f"fresh-{index}"}},
        })

    with patch("requests.get", side_effect=get), patch("time.sleep", return_value=None):
        conn, _, _ = consumer("calls", generated)
        conn._init_ts = UPPER
        conn._SNAPSHOT_MAX_PAGES = 2
        rows, _ = conn.read_table_deletes(
            "calls", dict(START), {"calls_deletes": "true"}
        )
        assert next(rows)["id"] == "0"
        assert next(rows)["id"] == "1"
        with pytest.raises(RuntimeError, match="archive.*page limit"):
            next(rows)


@pytest.mark.parametrize("generated", [False, True])
def test_post_init_archive_is_returned_with_capped_offset_and_idempotent_reread(generated):
    """An archive made after the connector started is read now and again later.

    The live write-back delete test archives a contact after the connector
    starts and reads deletes on the same instance. The archive must be
    returned; the offset stays at the start watermark; a caught-up read in
    the same instance terminates; and a later instance re-reads only that
    archive, unchanged, which the primary-key merge absorbs.
    """
    api = ArchiveAPI("calls")
    options = {"calls_deletes": "true"}
    with patch("requests.get", side_effect=api.get), patch("time.sleep", return_value=None):
        conn, _, _ = consumer("calls", generated)
        conn._init_ts = UPPER
        rows, offset = conn.read_table_deletes("calls", dict(START), options)
        first = {row["id"]: row for row in rows}
        assert set(first) == {"1", "2", "3"}
        assert first["3"]["updatedAt"] == "2026-03-05T00:00:00.000Z" > UPPER
        assert offset == {"updatedAt": UPPER}

        calls = api.archive_calls
        rows, repeat = conn.read_table_deletes("calls", offset, options)
        assert list(rows) == [] and repeat == offset and api.archive_calls == calls

        later, _, _ = consumer("calls", generated)
        later._init_ts = "2026-03-06T00:00:00.000Z"
        rows, next_offset = later.read_table_deletes("calls", offset, options)
        again = {row["id"]: row for row in rows}
    assert set(again) == {"3"} and again["3"] == first["3"]
    assert next_offset == {"updatedAt": "2026-03-06T00:00:00.000Z"}
