"""The delete flow of a ``cdc_with_deletes`` table must read deleted records.

A delete stream applies every record it reads as a delete. These tests pin that
the delete flow of a ``SupportsPartitionedStream`` connector goes through
``read_table_deletes`` and never through the partitioned upsert reader.
"""

from typing import Iterator

import pytest
from pyspark.errors import PySparkNotImplementedError
from pyspark.sql.types import LongType, StringType, StructField, StructType

from databricks.labs.community_connector.interface import (
    LakeflowConnect,
    SupportsPartitionedStream,
)
from databricks.labs.community_connector.sparkpds.lakeflow_datasource import (
    IS_DELETE_FLOW,
    TABLE_NAME,
    LakeflowPartitionedStreamReader,
    LakeflowSource,
    LakeflowStreamReader,
)

_SCHEMA = StructType(
    [
        StructField("id", LongType(), False),
        StructField("updated_at", StringType(), True),
        StructField("name", StringType(), True),
    ]
)
_UPSERTS = [{"id": 1, "updated_at": "2026-01-01", "name": "kept"}]
_DELETES = [{"id": 2, "updated_at": "2026-01-02"}]


class _PartitionedCdcWithDeletes(LakeflowConnect, SupportsPartitionedStream):
    """Partitioned connector whose only table is ``cdc_with_deletes``."""

    def list_tables(self) -> list[str]:
        return ["items"]

    def get_table_schema(self, table_name, table_options):
        return _SCHEMA

    def read_table_metadata(self, table_name, table_options):
        return {
            "primary_keys": ["id"],
            "cursor_field": "updated_at",
            "ingestion_type": "cdc_with_deletes",
        }

    def read_table(self, table_name, start_offset, table_options):
        return iter(_UPSERTS), {"cursor": "2026-01-01"}

    def read_table_deletes(self, table_name, start_offset, table_options):
        assert IS_DELETE_FLOW not in table_options
        return iter(_DELETES), {"cursor": "2026-01-02"}

    def latest_offset(self, table_name, table_options, start_offset=None):
        return {"cursor": "2026-01-01"}

    def get_partitions(self, table_name, table_options, start_offset=None, end_offset=None):
        return [{"part": 0}]

    def read_partition(self, table_name, partition, table_options) -> Iterator[dict]:
        return iter(_UPSERTS)


class _Source(LakeflowSource):
    _lakeflow_connect_cls = _PartitionedCdcWithDeletes


def _ids(rows) -> list[int]:
    return [row[0] for row in rows]


def test_delete_flow_uses_simple_reader_and_reads_deletes():
    source = _Source({TABLE_NAME: "items", IS_DELETE_FLOW: "true"})
    # Not the partitioned reader: PySpark falls back to simpleStreamReader().
    with pytest.raises(PySparkNotImplementedError):
        source.streamReader(_SCHEMA)
    reader = source.simpleStreamReader(_SCHEMA)
    assert isinstance(reader, LakeflowStreamReader)
    rows, offset = reader.read(reader.initialOffset())
    assert _ids(rows) == [2]
    assert offset == {"cursor": "2026-01-02"}


def test_upsert_flow_still_uses_partitioned_reader():
    source = _Source({TABLE_NAME: "items"})
    reader = source.streamReader(_SCHEMA)
    assert isinstance(reader, LakeflowPartitionedStreamReader)
    (partition,) = reader.partitions({}, reader.latestOffset({}, reader.getDefaultReadLimit()))
    assert _ids(reader.read(partition)) == [1]


def test_upsert_flow_with_delete_flow_false_uses_partitioned_reader():
    source = _Source({TABLE_NAME: "items", IS_DELETE_FLOW: "false"})
    reader = source.streamReader(_SCHEMA)
    assert isinstance(reader, LakeflowPartitionedStreamReader)
    assert IS_DELETE_FLOW not in reader.table_options


def test_partitioned_reader_rejects_delete_flow():
    options = {TABLE_NAME: "items", IS_DELETE_FLOW: "true"}
    with pytest.raises(ValueError, match="read_table_deletes"):
        LakeflowPartitionedStreamReader(options, _SCHEMA, _PartitionedCdcWithDeletes(options))


def test_batch_read_rejects_delete_flow():
    source = _Source({TABLE_NAME: "items", IS_DELETE_FLOW: "true"})
    with pytest.raises(ValueError, match="streaming"):
        source.reader(_SCHEMA)
