"""Backward-compatible AvailableNow lifecycle hook for source connectors."""

from unittest.mock import Mock

import pytest
from pyspark.sql.streaming.datasource import ReadAllAvailable
from pyspark.sql.types import IntegerType, StructField, StructType

from databricks.labs.community_connector.interface.lakeflow_connect import LakeflowConnect
from databricks.labs.community_connector.sources.dicomweb import _generated_dicomweb_python_source
from databricks.labs.community_connector.sources.example import _generated_example_python_source
from databricks.labs.community_connector.sparkpds.lakeflow_datasource import (
    LakeflowBatchReader,
    LakeflowPartitionedStreamReader,
    LakeflowStreamReader,
)

_REQUIRES_AVAILABLE_NOW = r"requires Spark Trigger\.AvailableNow"
_SCHEMA = StructType([StructField("seq", IntegerType())])


class _DefaultConnector(LakeflowConnect):
    def list_tables(self):
        return []

    def get_table_schema(self, table_name, table_options):
        return StructType([])

    def read_table_metadata(self, table_name, table_options):
        return {}

    def read_table(self, table_name, start_offset, table_options):
        first = (start_offset or {}).get("seq", 0) + 1
        return iter([{"seq": first}, {"seq": first + 1}]), {"seq": first + 1}

    def latest_offset(self, table_name, table_options, start_offset):
        return {"seq": 0}


class _AvailableNowConnector(_DefaultConnector):
    def __init__(self):
        super().__init__({})
        self.offset_calls = 0
        self.read_calls = 0

    def requires_trigger_available_now(self, table_name, table_options):
        return table_name == "events" and table_options.get("target", "fixed") == "fixed"

    def latest_offset(self, table_name, table_options, start_offset):
        self.offset_calls += 1
        return {"seq": 1}

    def get_partitions(self, table_name, table_options, start_offset, end_offset):
        return [{"seq": seq} for seq in range(start_offset["seq"] + 1, end_offset["seq"] + 1)]

    def read_partition(self, table_name, partition, table_options):
        yield {"seq": partition["seq"]}

    def read_table(self, table_name, start_offset, table_options):
        self.read_calls += 1
        return super().read_table(table_name, start_offset, table_options)


def test_default_connectors_keep_existing_stream_behavior():
    connector = _DefaultConnector({})
    assert connector.requires_trigger_available_now("events", {}) is False

    reader = LakeflowPartitionedStreamReader({"tableName": "events"}, StructType([]), connector)
    assert reader.latestOffset({}, ReadAllAvailable()) == {"seq": 0}


def test_default_simple_reader_returns_rows_and_offset_without_callback():
    reader = LakeflowStreamReader({"tableName": "events"}, _SCHEMA, _DefaultConnector({}))
    rows, end = reader.read({"seq": 5})
    assert [row.seq for row in rows] == [6, 7]
    assert end == {"seq": 7}


def test_opt_in_partitioned_connector_fails_before_io_until_available_now_callback():
    connector = _AvailableNowConnector()
    reader = LakeflowPartitionedStreamReader({"tableName": "events"}, StructType([]), connector)

    with pytest.raises(
        ValueError,
        match=rf"_AvailableNowConnector table 'events' {_REQUIRES_AVAILABLE_NOW}",
    ):
        reader.latestOffset({}, ReadAllAvailable())
    assert connector.offset_calls == 0

    reader.prepareForTriggerAvailableNow()
    assert reader.latestOffset({}, ReadAllAvailable()) == {"seq": 1}
    assert connector.offset_calls == 1


def test_opt_in_simple_reader_fails_before_io_until_available_now_callback():
    connector = _AvailableNowConnector()
    reader = LakeflowStreamReader({"tableName": "events"}, _SCHEMA, connector)

    with pytest.raises(
        ValueError,
        match=rf"_AvailableNowConnector table 'events' {_REQUIRES_AVAILABLE_NOW}",
    ):
        reader.read({})
    assert connector.read_calls == 0

    reader.prepareForTriggerAvailableNow()
    rows, end = reader.read({})
    assert [row.seq for row in rows] == [1, 2]
    assert end == {"seq": 2}
    assert connector.read_calls == 1


@pytest.mark.parametrize("reader_class", [LakeflowStreamReader, LakeflowPartitionedStreamReader])
def test_trigger_requirement_depends_on_table_options(reader_class, caplog):
    connector = _AvailableNowConnector()

    def plan(target):
        options = {"tableName": "events", "target": target, "token": "private-value"}
        reader = reader_class(options, _SCHEMA, connector)
        if reader_class is LakeflowStreamReader:
            return reader.read({})[1]
        return reader.latestOffset({}, ReadAllAvailable())

    with pytest.raises(ValueError, match=_REQUIRES_AVAILABLE_NOW) as exc:
        plan("fixed")
    assert connector.read_calls == connector.offset_calls == 0
    message = str(exc.value)
    assert ".trigger(availableNow=True)" in message
    assert "triggered mode" in message
    assert "private-value" not in message
    assert caplog.messages == [message]

    assert plan("rolling") == {"seq": 2 if reader_class is LakeflowStreamReader else 1}
    assert caplog.messages == [message]


def test_other_table_on_same_connector_can_stream_without_callback():
    connector = _AvailableNowConnector()
    options = {"tableName": "other"}
    simple = LakeflowStreamReader(options, _SCHEMA, connector)
    rows, end = simple.read({})
    assert [row.seq for row in rows] == [1, 2]
    assert end == {"seq": 2}
    partitioned = LakeflowPartitionedStreamReader(options, _SCHEMA, connector)
    assert partitioned.latestOffset({}, ReadAllAvailable()) == {"seq": 1}


def test_batch_read_of_opt_in_table_returns_rows_without_trigger_callback():
    connector = _AvailableNowConnector()
    reader = LakeflowBatchReader({"tableName": "events"}, _SCHEMA, connector)

    (partition,) = reader.partitions()
    assert [row.seq for row in reader.read(partition)] == [1, 2]
    assert connector.read_calls == 1


def test_fresh_partitioned_reader_reads_planned_range_without_trigger_callback():
    connector = _AvailableNowConnector()
    worker = LakeflowPartitionedStreamReader({"tableName": "events"}, _SCHEMA, connector)

    partitions = worker.partitions({"seq": 5}, {"seq": 7})
    assert [row.seq for part in partitions for row in worker.read(part)] == [6, 7]
    assert connector.offset_calls == 0


def test_fresh_simple_reader_replays_planned_rows_without_trigger_callback():
    options = {"tableName": "events"}
    start = {"seq": 5}
    planner = LakeflowStreamReader(options, _SCHEMA, _AvailableNowConnector())
    planner.prepareForTriggerAvailableNow()
    rows, end = planner.read(start)
    assert [row.seq for row in rows] == [6, 7]
    assert end == {"seq": 7}

    connector = _AvailableNowConnector()
    worker = LakeflowStreamReader(options, _SCHEMA, connector)
    assert [row.seq for row in worker.readBetweenOffsets(start, end)] == [6, 7]
    assert connector.read_calls == 1
    with pytest.raises(ValueError, match=_REQUIRES_AVAILABLE_NOW):
        worker.read(end)
    assert connector.read_calls == 1


def test_fresh_simple_reader_replays_two_reads_without_trigger_callback():
    connector = _AvailableNowConnector()
    worker = LakeflowStreamReader({"tableName": "events"}, _SCHEMA, connector)

    rows = worker.readBetweenOffsets({"seq": 5}, {"seq": 9})

    assert [row.seq for row in rows] == [6, 7, 8, 9]
    assert connector.read_calls == 2


def test_generated_simple_reader_enforces_opt_in_before_source_io(monkeypatch):
    spark = Mock()
    _generated_example_python_source.register_lakeflow_source(spark)
    (source_class,) = spark.dataSource.register.call_args.args
    source = source_class({"tableName": "events"})
    connector = source.lakeflow_connect
    monkeypatch.setattr(
        connector,
        "requires_trigger_available_now",
        lambda table_name, table_options: table_name == "events",
    )
    read_table = Mock(return_value=(iter(()), {"seq": 1}))
    monkeypatch.setattr(connector, "read_table", read_table)
    reader = source.simpleStreamReader(StructType([]))

    with pytest.raises(ValueError, match=_REQUIRES_AVAILABLE_NOW):
        reader.read({})
    read_table.assert_not_called()

    reader.prepareForTriggerAvailableNow()
    assert reader.read({})[1] == {"seq": 1}
    read_table.assert_called_once()


def test_generated_partitioned_reader_enforces_opt_in_before_offset_planning(monkeypatch):
    spark = Mock()
    _generated_dicomweb_python_source.register_lakeflow_source(spark)
    (source_class,) = spark.dataSource.register.call_args.args
    options = {"tableName": "studies", "base_url": "https://example.invalid"}
    source = source_class(options)
    connector = source.lakeflow_connect
    monkeypatch.setattr(
        connector,
        "requires_trigger_available_now",
        lambda table_name, table_options: table_name == "studies",
    )
    latest_offset = Mock(return_value={"seq": 1})
    monkeypatch.setattr(connector, "latest_offset", latest_offset)
    reader = source.streamReader(StructType([]))

    with pytest.raises(ValueError, match=_REQUIRES_AVAILABLE_NOW):
        reader.latestOffset({}, ReadAllAvailable())
    latest_offset.assert_not_called()

    reader.prepareForTriggerAvailableNow()
    assert reader.latestOffset({}, ReadAllAvailable()) == {"seq": 1}
    latest_offset.assert_called_once_with("studies", options, {})
