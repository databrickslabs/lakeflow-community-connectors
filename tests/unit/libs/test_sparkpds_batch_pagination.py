"""Unit tests for batch reads following read_table's offset pagination.

A batch read feeds a snapshot apply, which deletes every row the read does
not return, so ``LakeflowBatchReader`` must keep calling ``read_table`` until
the connector signals the end instead of stopping after the first call.
"""

import json
import logging

import pytest
from pyspark.sql.types import LongType, StructField, StructType

from databricks.labs.community_connector.interface import LakeflowConnect, SupportsPartition
from databricks.labs.community_connector.sparkpds import lakeflow_datasource
from databricks.labs.community_connector.sparkpds.lakeflow_datasource import (
    TABLE_NAME,
    LakeflowBatchReader,
)

_SCHEMA = StructType([StructField("id", LongType(), False)])


class _ScriptedConnector(LakeflowConnect):
    """Returns pre-scripted (records, offset) pages keyed by the start offset."""

    def __init__(self, pages):
        super().__init__({})
        # Map json(start_offset) -> (records, end_offset).
        self._pages = {json.dumps(start, sort_keys=True): page for start, page in pages}
        self.calls = []

    def list_tables(self):
        return ["t"]

    def get_table_schema(self, table_name, table_options):
        return _SCHEMA

    def read_table_metadata(self, table_name, table_options):
        return {"primary_keys": ["id"], "ingestion_type": "snapshot"}

    def read_table(self, table_name, start_offset, table_options):
        self.calls.append(start_offset)
        records, end = self._pages[json.dumps(start_offset, sort_keys=True)]
        return iter([{"id": i} for i in records]), end


def _read_ids(connector):
    reader = LakeflowBatchReader({TABLE_NAME: "t"}, _SCHEMA, connector)
    (partition,) = reader.partitions()
    return [row.id for row in reader.read(partition)]


def test_single_call_with_none_offset_reads_once():
    connector = _ScriptedConnector([(None, ([1, 2], None))])
    assert _read_ids(connector) == [1, 2]
    assert connector.calls == [None]


def test_empty_dict_offset_terminates():
    connector = _ScriptedConnector([(None, ([1, 2], {}))])
    assert _read_ids(connector) == [1, 2]
    assert connector.calls == [None]


def test_multi_page_snapshot_reads_every_page():
    connector = _ScriptedConnector(
        [
            (None, ([1, 2], {"page": 2})),
            ({"page": 2}, ([3, 4], {"page": 3})),
            ({"page": 3}, ([5], None)),
        ]
    )
    assert _read_ids(connector) == [1, 2, 3, 4, 5]
    assert connector.calls == [None, {"page": 2}, {"page": 3}]


def test_unchanged_offset_with_no_records_terminates():
    # A {"done": True}-style sentinel echoed back with no rows ends the read.
    connector = _ScriptedConnector(
        [
            (None, ([1, 2], {"done": True})),
            ({"done": True}, ([], {"done": True})),
        ]
    )
    assert _read_ids(connector) == [1, 2]
    assert connector.calls == [None, {"done": True}]


def test_unchanged_offset_with_records_raises():
    # Rows returned without advancing the offset could never be read past;
    # PySpark's streaming wrapper rejects this shape too, so fail loudly
    # instead of silently dropping them from a snapshot.
    connector = _ScriptedConnector(
        [
            (None, ([1, 2], {"cursor": "a"})),
            ({"cursor": "a"}, ([3], {"cursor": "a"})),
        ]
    )
    with pytest.raises(RuntimeError, match="table 't'"):
        _read_ids(connector)


def test_single_call_connector_is_read_once():
    class _SingleCall(_ScriptedConnector):
        batch_read_single_call = True

    # The returned offset is bookkeeping for this connector, not a page.
    connector = _SingleCall([(None, ([1, 2], {"verdict": False}))])
    assert _read_ids(connector) == [1, 2]
    assert connector.calls == [None]


def test_drive_style_page_token_sequence_reads_every_page():
    # Mirrors a Drive-list style connector: {"pageToken": next} while more
    # pages exist, then {"pageToken": None}, which it echoes back with no rows.
    connector = _ScriptedConnector(
        [
            (None, (list(range(0, 100)), {"pageToken": "p2"})),
            ({"pageToken": "p2"}, (list(range(100, 200)), {"pageToken": "p3"})),
            ({"pageToken": "p3"}, (list(range(200, 250)), {"pageToken": None})),
            ({"pageToken": None}, ([], {"pageToken": None})),
        ]
    )
    assert _read_ids(connector) == list(range(250))


def test_records_are_streamed_lazily():
    connector = _ScriptedConnector(
        [
            (None, ([1], {"page": 2})),
            ({"page": 2}, ([2], None)),
        ]
    )
    reader = LakeflowBatchReader({TABLE_NAME: "t"}, _SCHEMA, connector)
    rows = reader.read(reader.partitions()[0])
    assert connector.calls == []
    assert next(rows).id == 1
    assert connector.calls == [None]


def test_call_cap_raises_instead_of_truncating():
    class _Endless(_ScriptedConnector):
        def read_table(self, table_name, start_offset, table_options):
            n = (start_offset or {}).get("n", 0)
            return iter([{"id": n}]), {"n": n + 1}

    records = lakeflow_datasource._read_all_pages(  # pylint: disable=protected-access
        _Endless([]), "t", {}, max_calls=3
    )
    with pytest.raises(RuntimeError, match="table 't'"):
        list(records)


class _BrokenPartitionConnector(_ScriptedConnector, SupportsPartition):
    def get_partitions(self, table_name, table_options, start_offset=None, end_offset=None):
        raise ValueError("partition listing failed")

    def read_partition(self, table_name, partition, table_options):
        raise AssertionError("must not be called after get_partitions failed")


def test_partition_fallback_logs_and_reads_every_page(caplog):
    connector = _BrokenPartitionConnector(
        [
            (None, ([1], {"page": 2})),
            ({"page": 2}, ([2], None)),
        ]
    )
    reader = LakeflowBatchReader({TABLE_NAME: "t"}, _SCHEMA, connector)
    with caplog.at_level(logging.WARNING):
        (partition,) = reader.partitions()
    assert "partition listing failed" in caplog.text
    assert [row.id for row in reader.read(partition)] == [1, 2]


def test_same_offset_compares_json_not_python_equality():
    same = lakeflow_datasource._same_offset  # pylint: disable=protected-access
    # Python == treats these as equal; their JSON forms (what a checkpoint
    # stores and PySpark compares) differ, so they are different offsets.
    assert not same({"n": 1}, {"n": 1.0})
    assert not same({"flag": True}, {"flag": 1})
    # Neither tuple-vs-list nor key order changes the offset: a connector that
    # rebuilds the same offset dict in another order must still stop paging.
    assert same({"k": (1, 2)}, {"k": [1, 2]})
    assert same({"a": 1, "b": 2}, {"b": 2, "a": 1})
    assert same(None, None)
