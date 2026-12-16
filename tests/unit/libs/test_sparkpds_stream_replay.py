"""Unit tests for replaying a micro-batch through LakeflowStreamReader.readBetweenOffsets.

Spark replays a batch whose offsets were logged but not committed by calling
readBetweenOffsets(start, end) after a restart. The replay must cover the whole
logged range even when one read() from ``start`` now stops earlier.
"""

import pytest
from pyspark.sql.types import LongType, StructField, StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sparkpds import lakeflow_datasource
from databricks.labs.community_connector.sparkpds.lakeflow_datasource import (
    IS_DELETE_FLOW,
    TABLE_NAME,
    LakeflowStreamReader,
)

_SCHEMA = StructType([StructField("id", LongType(), False)])


class _PagedConnector(LakeflowConnect):
    """Serves ids 1..total in pages of ``page_size``; the offset is the last id read."""

    def __init__(self, total: int, page_size: int, deleted_total: int = 0):
        super().__init__({})
        self.total = total
        self.page_size = page_size
        self.deleted_total = deleted_total
        self.calls = []

    def list_tables(self):
        return ["items"]

    def get_table_schema(self, table_name, table_options):
        return _SCHEMA

    def read_table_metadata(self, table_name, table_options):
        return {}

    def _page(self, start_offset, total, kind):
        self.calls.append((kind, start_offset))
        last = (start_offset or {}).get("id", 0)
        upto = min(last + self.page_size, total)
        records = [{"id": i} for i in range(last + 1, upto + 1)]
        return iter(records), {"id": upto} if upto else (start_offset or {})

    def read_table(self, table_name, start_offset, table_options):
        return self._page(start_offset, self.total, "upsert")

    def read_table_deletes(self, table_name, start_offset, table_options):
        return self._page(start_offset, self.deleted_total, "delete")


def _reader(connector, delete_flow=False):
    options = {TABLE_NAME: "items"}
    if delete_flow:
        options[IS_DELETE_FLOW] = "true"
    return LakeflowStreamReader(options, _SCHEMA, connector)


def _ids(rows):
    return [row[0] for row in rows]


def test_replay_single_read_reaching_end():
    connector = _PagedConnector(total=10, page_size=5)
    rows = list(_reader(connector).readBetweenOffsets({"id": 0}, {"id": 5}))
    assert _ids(rows) == [1, 2, 3, 4, 5]
    assert connector.calls == [("upsert", {"id": 0})]


def test_replay_chains_reads_when_pages_are_now_smaller():
    # The logged batch covered ids 1..6 with pages of 6; after the restart the
    # source pages by 2. A single read would return 1..2 and lose 3..6.
    connector = _PagedConnector(total=10, page_size=2)
    rows = list(_reader(connector).readBetweenOffsets({"id": 0}, {"id": 6}))
    assert _ids(rows) == [1, 2, 3, 4, 5, 6]
    assert [start for _, start in connector.calls] == [{"id": 0}, {"id": 2}, {"id": 4}]


def test_replay_reads_until_no_progress_when_end_is_never_returned(caplog):
    # Offsets after the restart never land on the logged end (id 5 with pages
    # of 3: 3, 6, 9, 10). Reading on until the source stops covers id 5.
    connector = _PagedConnector(total=10, page_size=3)
    with caplog.at_level("WARNING", logger=lakeflow_datasource.__name__):
        rows = list(_reader(connector).readBetweenOffsets({"id": 0}, {"id": 5}))
    assert _ids(rows) == list(range(1, 11))
    assert "may be read again" in caplog.text


def test_replay_stops_when_source_stalls():
    connector = _PagedConnector(total=4, page_size=3)
    rows = list(_reader(connector).readBetweenOffsets({"id": 0}, {"id": 6}))
    assert _ids(rows) == [1, 2, 3, 4]
    assert connector.calls[-1] == ("upsert", {"id": 4})


def test_replay_is_empty_when_first_read_makes_no_progress(caplog):
    # The source now returns nothing after `start`; the live path would also
    # treat a read that returns its own start offset as "no new data".
    connector = _PagedConnector(total=0, page_size=5)
    with caplog.at_level("WARNING", logger=lakeflow_datasource.__name__):
        rows = list(_reader(connector).readBetweenOffsets({"id": 0}, {"id": 5}))
    assert rows == []
    assert connector.calls == [("upsert", {"id": 0})]
    assert "no new data" in caplog.text


def test_replay_of_empty_range_reads_nothing():
    connector = _PagedConnector(total=10, page_size=5)
    assert list(_reader(connector).readBetweenOffsets({"id": 5}, {"id": 5})) == []
    assert connector.calls == []


def test_replay_stops_at_read_cap_with_a_warning(monkeypatch, caplog):
    # An overshooting replay must not pull the whole backlog or fail every
    # restart: it stops at the cap and keeps what it read.
    monkeypatch.setattr(lakeflow_datasource, "MAX_REPLAY_READS", 3)
    connector = _PagedConnector(total=100, page_size=1)
    with caplog.at_level("WARNING", logger=lakeflow_datasource.__name__):
        rows = list(_reader(connector).readBetweenOffsets({"id": 0}, {"id": 50}))
    assert _ids(rows) == [1, 2, 3]
    assert len(connector.calls) == 3
    assert "3 reads were made" in caplog.text


def test_replay_of_delete_flow_reads_deletes():
    connector = _PagedConnector(total=10, page_size=2, deleted_total=4)
    rows = list(_reader(connector, delete_flow=True).readBetweenOffsets({"id": 0}, {"id": 4}))
    assert _ids(rows) == [1, 2, 3, 4]
    assert {kind for kind, _ in connector.calls} == {"delete"}


def test_replay_matches_offsets_regardless_of_key_order():
    class _TwoKeyConnector(_PagedConnector):
        def read_table(self, table_name, start_offset, table_options):
            records, offset = super().read_table(table_name, start_offset, table_options)
            return records, {"page": 1, "id": offset["id"]}

    connector = _TwoKeyConnector(total=10, page_size=5)
    rows = list(_reader(connector).readBetweenOffsets({"id": 0}, {"id": 5, "page": 1}))
    assert _ids(rows) == [1, 2, 3, 4, 5]
    assert len(connector.calls) == 1


def test_replay_raises_when_a_read_returns_records_without_advancing():
    # The live path rejects this shape (SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE);
    # dropping the records during a replay would lose rows inside the batch.
    class _Stuck(_PagedConnector):
        def read_table(self, table_name, start_offset, table_options):
            return iter([{"id": 1}]), start_offset

    with pytest.raises(RuntimeError, match="without advancing"):
        list(_reader(_Stuck(total=1, page_size=1)).readBetweenOffsets({"id": 0}, {"id": 1}))


def test_replay_matches_end_by_json_form():
    # A tuple and a list are the same offset once stored as JSON; plain == says
    # they differ, which would chain a second read here.
    class _TupleOffsets(_PagedConnector):
        def read_table(self, table_name, start_offset, table_options):
            self.calls.append(("upsert", start_offset))
            return iter([{"id": 1}]), {"k": (1, 2)}

    connector = _TupleOffsets(total=1, page_size=1)
    rows = list(_reader(connector).readBetweenOffsets({"k": [0]}, {"k": [1, 2]}))
    assert _ids(rows) == [1]
    assert len(connector.calls) == 1
