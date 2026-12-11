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
        if urlparse(url).path != f"/crm/v3/objects/{self.table}":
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
def test_activity_archives_drain_pages_and_respect_frozen_window(table, generated):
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
        # max_records_per_batch=1 is honored, earliest archivedAt first (the
        # list is in ID order), and the offset is the latest archivedAt
        # emitted, as on v0.1.0. Like v0.1.0, 3 (archived after init) is
        # returned too and the offset is capped at init time.
        seen = []
        end = dict(START)
        for expected_id, archived_at, expected_end in (
            ("2", "2026-03-01T00:00:00.000Z", "2026-03-01T00:00:00.000Z"),
            ("1", "2026-03-03T00:00:00.000Z", "2026-03-03T00:00:00.000Z"),
            ("3", "2026-03-05T00:00:00.000Z", UPPER),
        ):
            api.archive_calls = 0  # the fake bounds calls per scan
            rows, end = stream.read(end)
            rows = list(rows)
            assert [row.id for row in rows] == [expected_id]
            assert rows[0].archived is True and rows[0].updatedAt == archived_at
            _make_type_verifier(schema)(rows[0])
            assert end == {"updatedAt": expected_end}
            seen.append(expected_id)
        # Caught up at the init-time cap: short-circuit without listing.
        api.archive_calls = 0
        rows, repeat = stream.read(end)
        assert list(rows) == [] and repeat == end == {"updatedAt": UPPER}
        assert api.archive_calls == 0 and seen == ["2", "1", "3"]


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
def test_archive_window_is_validated_before_the_offset_is_returned(generated):
    """Every page is scanned before returning, so the v0.1.0 offset (latest
    archivedAt emitted) never skips an unscanned, unordered page."""
    api = ArchiveAPI("calls")
    with patch("requests.get", side_effect=api.get), patch("time.sleep", return_value=None):
        conn, _, _ = consumer("calls", generated)
        conn._init_ts = UPPER
        rows, offset = conn.read_table_deletes(
            "calls", dict(START), {"calls_deletes": "true"}
        )
        assert api.archive_calls == 3
        # 3 was archived after init: returned as on v0.1.0, offset capped.
        assert [row["id"] for row in rows] == ["2", "1", "3"]
        assert offset == {"updatedAt": UPPER}


@pytest.mark.parametrize("generated", [False, True])
def test_archive_fresh_cursors_have_a_total_page_bound(generated):
    api = ArchiveAPI("calls")

    def get(url, **kwargs):
        if urlparse(url).path != "/crm/v3/objects/calls":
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
        with pytest.raises(RuntimeError, match="archive.*page limit"):
            conn.read_table_deletes("calls", dict(START), {"calls_deletes": "true"})
        assert api.archive_calls == 2
