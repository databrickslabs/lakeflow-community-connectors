from typing import Iterator
import json
import logging
from pyspark.sql.types import StructType, StructField, StringType, ArrayType
from pyspark.sql.datasource import (
    DataSource,
    DataSourceStreamReader,
    InputPartition,
    SimpleDataSourceStreamReader,
    DataSourceReader,
)
from pyspark.sql.streaming.datasource import (
    ReadAllAvailable,
    SupportsTriggerAvailableNow,
)
from databricks.labs.community_connector.interface import (
    LakeflowConnect,
    SupportsNamespaces,
    SupportsPartition,
    SupportsPartitionedStream,
)
from databricks.labs.community_connector.libs.utils import parse_value


# =============================================================================
# TEMPORARY WORKAROUND: Placeholder for merge script replacement
# =============================================================================
# Due to current Spark Declarative Pipeline (SDP) limitations, Python Data Source
# implementations cannot use module imports. The merge script (tools/scripts/
# merge_python_source.py) combines this file with source connector implementations
# into a single deployable file.
#
# The line below is replaced during merge:
#   - The marker `# __LAKEFLOW_CONNECT_IMPL__` is detected by the merge script
#   - `LakeflowConnect` is replaced with the actual implementation class name
#     (e.g., GithubLakeflowConnect, or the source's own LakeflowConnect class)
#
# This workaround will be removed once SDP supports proper module imports.
# =============================================================================
# fmt: off
LakeflowConnectImpl = LakeflowConnect  # __LAKEFLOW_CONNECT_IMPL__
# fmt: on

# Constant option or column names
METADATA_TABLE = "_community_table_metadata"
NAMESPACES_TABLE = "_community_namespaces"
TABLES_TABLE = "_community_tables"
VIRTUAL_TABLES = (METADATA_TABLE, NAMESPACES_TABLE, TABLES_TABLE)
TABLE_NAME = "tableName"
TABLE_NAME_LIST = "tableNameList"
TABLE_CONFIGS = "tableConfigs"
IS_DELETE_FLOW = "isDeleteFlow"
NAMESPACE_PREFIX = "namespacePrefix"
NAMESPACE = "namespace"

# Upper bound on read_table calls in one batch read. Generous enough for any
# real table; it only stops a connector that never stops returning offsets.
MAX_BATCH_READ_CALLS = 100_000

# Upper bound on read() calls when a micro-batch is replayed after a restart.
# Reaching it raises instead of returning a truncated range.
MAX_REPLAY_READS = 10000

_LOGGER = logging.getLogger(__name__)

_NO_RECORD = object()


def _offset_key(offset) -> str:
    # Offsets round-trip through Spark's offset log as JSON, so compare their
    # serialized form; sort keys so key order doesn't matter.
    return json.dumps(offset, sort_keys=True)


def _decode_list_of_str_option(option_name: str, value: str | None) -> list[str] | None:
    """Decode and validate a JSON-encoded ``list[str]`` Spark option.

    Returns ``None`` if the option is absent; otherwise the parsed list.
    Raises ``ValueError`` with the offending value if the JSON is malformed
    or the decoded value is not a list of strings.
    """
    if value is None:
        return None
    try:
        decoded = json.loads(value)
    except json.JSONDecodeError as e:
        raise ValueError(
            f"option '{option_name}' must be a JSON-encoded list[str]; "
            f"got non-JSON value: {value!r}"
        ) from e
    if not isinstance(decoded, list) or not all(isinstance(s, str) for s in decoded):
        raise ValueError(
            f"option '{option_name}' must be a JSON-encoded list[str]; "
            f"got: {decoded!r}"
        )
    return decoded


def _same_offset(a: dict | None, b: dict | None) -> bool:
    """Compare offsets by their JSON form, ignoring key order."""
    return _offset_key(a) == _offset_key(b)


def _read_all_pages(
    lakeflow_connect: LakeflowConnect,
    table_name: str,
    table_options: dict[str, str],
    max_calls: int = MAX_BATCH_READ_CALLS,
) -> Iterator[dict]:
    """Yield every record of ``table_name`` by following read_table's offsets.

    A batch read must see the whole table: a snapshot apply deletes every row
    the read does not return. read_table may split a table across calls with
    offsets, so keep calling it, passing the previous end offset, until it
    returns ``None``, ``{}`` or its start offset. A call that returns its
    start offset must return no records, as the streaming path requires
    (PySpark raises SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE); rows there
    could never be read past, so raise rather than drop them. Connectors that
    set ``batch_read_single_call`` get exactly one call. Records are yielded
    lazily.
    """
    if getattr(lakeflow_connect, "batch_read_single_call", False):
        records, _ = lakeflow_connect.read_table(table_name, None, table_options)
        yield from records
        return
    start = None
    for _ in range(max_calls):
        records, end = lakeflow_connect.read_table(table_name, start, table_options)
        if start is not None and _same_offset(end, start):
            if next(iter(records), _NO_RECORD) is not _NO_RECORD:
                raise RuntimeError(
                    f"read_table for table '{table_name}' returned records with an "
                    f"end offset equal to its start offset {start!r}; the offset must "
                    f"advance past returned records."
                )
            return
        yield from records
        if end is None or end == {}:
            return
        start = end
    raise RuntimeError(
        f"read_table for table '{table_name}' returned a new offset on each of "
        f"{max_calls} calls without finishing; refusing to return a partial "
        f"batch read. Last offset: {start!r}"
    )


def _decode_dict_option(option_name: str, value: str | None) -> dict:
    """Decode and validate a JSON-encoded ``dict`` Spark option."""
    if value is None:
        return {}
    try:
        decoded = json.loads(value)
    except json.JSONDecodeError as e:
        raise ValueError(
            f"option '{option_name}' must be a JSON-encoded dict; "
            f"got non-JSON value: {value!r}"
        ) from e
    if not isinstance(decoded, dict):
        raise ValueError(
            f"option '{option_name}' must be a JSON-encoded dict; got: {decoded!r}"
        )
    return decoded


def _is_delete_flow(options: dict[str, str]) -> bool:
    """Whether the read asks for a table's deleted records (``cdc_with_deletes``)."""
    return options.get(IS_DELETE_FLOW) == "true"


# PySpark's DataSource API requires camelCase method names and inherits
# semantics from the parent class, so per-method docstrings are redundant.
# pylint: disable=invalid-name,missing-function-docstring
class LakeflowStreamReader(SimpleDataSourceStreamReader, SupportsTriggerAvailableNow):
    """
    Implements a data source stream reader for Lakeflow Connect.
    Currently, only the simpleStreamReader is implemented, which uses a
    more generic protocol suitable for most data sources that support
    incremental loading.
    """

    def __init__(
        self,
        options: dict[str, str],
        schema: StructType,
        lakeflow_connect: LakeflowConnect,
    ):
        self.options = options
        self.lakeflow_connect = lakeflow_connect
        self.schema = schema

    def initialOffset(self):
        return {}

    def read(self, start: dict) -> (Iterator[tuple], dict):
        is_delete_flow = _is_delete_flow(self.options)
        # Strip delete flow options before passing to connector
        table_options = {
            k: v for k, v in self.options.items() if k != IS_DELETE_FLOW
        }

        if is_delete_flow:
            records, offset = self.lakeflow_connect.read_table_deletes(
                self.options[TABLE_NAME], start, table_options
            )
        else:
            records, offset = self.lakeflow_connect.read_table(
                self.options[TABLE_NAME], start, table_options
            )
        rows = map(lambda x: parse_value(x, self.schema), records)
        return rows, offset

    def readBetweenOffsets(self, start: dict, end: dict) -> Iterator[tuple]:
        # Spark calls this to replay a micro-batch whose offsets were logged but
        # not committed before a restart. One read() from `start` can now end
        # before `end` (smaller pages, a different batch cap), and the next batch
        # starts at `end`, so the records in between would be lost. Chain reads
        # until a read returns exactly `end`. If the source can't land on `end`,
        # read until it makes no progress: that covers `end`, so nothing is lost,
        # though records past `end` may be read again by the next batch.
        end_key = _offset_key(end)
        if _offset_key(start) == end_key:
            return
        current = start
        for _ in range(MAX_REPLAY_READS):
            records, offset = self.read(current)
            if _offset_key(offset) == _offset_key(current):
                # No progress: the live path drops these records too.
                _LOGGER.warning(
                    "Replay of table %r from %s ended at %s without landing on the "
                    "logged end offset %s; records after it may be read again by the "
                    "next batch.",
                    self.options.get(TABLE_NAME), start, current, end,
                )
                return
            yield from records
            if _offset_key(offset) == end_key:
                return
            current = offset
        raise RuntimeError(
            f"Replay of table {self.options.get(TABLE_NAME)!r} from {start} did not "
            f"reach {end} within {MAX_REPLAY_READS} reads (last offset {current}). "
            f"Failing instead of returning a partial batch; every restart replays "
            f"this batch again, so a full refresh of the table is needed to recover."
        )

    def prepareForTriggerAvailableNow(self) -> None:
        # No need to do anything special here. Everything is handled in the __init__ method.
        pass


class LakeflowPartitionedStreamReader(DataSourceStreamReader, SupportsTriggerAvailableNow):
    """Proxy that bridges SupportsPartitionedStream to PySpark's DataSourceStreamReader.

    Used when a connector implements the SupportsPartitionedStream mixin to
    support partitioned streaming reads across Spark executors.
    """

    def __init__(
        self,
        options: dict[str, str],
        schema: StructType,
        lakeflow_connect: LakeflowConnect,
    ):
        # The partitioned protocol has no delete-reading method, so this reader
        # can only return upserted records. A delete stream applies every record
        # it reads as a delete, so reading upserts here would delete them.
        if _is_delete_flow(options):
            raise ValueError(
                f"LakeflowPartitionedStreamReader cannot read the delete flow "
                f"('{IS_DELETE_FLOW}=true') of table '{options.get(TABLE_NAME)}'. "
                f"Deleted records are read through read_table_deletes() on the "
                f"simple stream reader."
            )
        self.options = options
        self.schema = schema
        self.lakeflow_connect = lakeflow_connect
        self.table_name = options[TABLE_NAME]
        self.table_options = {k: v for k, v in options.items() if k != IS_DELETE_FLOW}

    def initialOffset(self):
        return {}

    def getDefaultReadLimit(self):
        # Admission control is the connector's responsibility (e.g. via
        # window_days, max_records_per_batch), not the engine's.  Always
        # ask the engine for ReadAllAvailable.
        return ReadAllAvailable()

    def latestOffset(self, start: dict, limit) -> dict:
        # We declared ReadAllAvailable via getDefaultReadLimit; the engine
        # must respect it.  Anything else means admission-control expectations
        # we do not support — fail loudly rather than silently ignore.
        if not isinstance(limit, ReadAllAvailable):
            raise ValueError(
                f"LakeflowPartitionedStreamReader only supports ReadAllAvailable; "
                f"got {type(limit).__name__}. Micro-batch sizing must be controlled "
                f"by the connector implementation (table_options), not the engine."
            )
        return self.lakeflow_connect.latest_offset(
            self.table_name, self.table_options, start
        )

    def partitions(self, start: dict, end: dict):
        partition_descs = self.lakeflow_connect.get_partitions(
            self.table_name, self.table_options, start, end
        )
        return [InputPartition(json.dumps(p)) for p in partition_descs]

    def read(self, partition: InputPartition):
        partition_desc = json.loads(partition.value)
        records = self.lakeflow_connect.read_partition(
            self.table_name, partition_desc, self.table_options
        )
        return map(lambda x: parse_value(x, self.schema), records)

    def prepareForTriggerAvailableNow(self) -> None:
        # No need to do anything special here. Everything is handled in the __init__ method.
        pass


class LakeflowBatchReader(DataSourceReader):
    def __init__(
        self,
        options: dict[str, str],
        schema: StructType,
        lakeflow_connect: LakeflowConnect,
    ):
        self.options = options
        self.schema = schema
        self.lakeflow_connect = lakeflow_connect
        self.table_name = options[TABLE_NAME]
        self._supports_partition = isinstance(lakeflow_connect, SupportsPartition)

    def partitions(self):
        if self._supports_partition and self.table_name not in VIRTUAL_TABLES:
            try:
                partition_descs = self.lakeflow_connect.get_partitions(
                    self.table_name, self.options
                )
                return [InputPartition(json.dumps(p)) for p in partition_descs]
            except Exception as e:
                # Fall back to the paginated read_table path, which reads the
                # whole table; log so a broken get_partitions is not invisible.
                _LOGGER.warning(
                    "get_partitions failed for table '%s'; falling back to "
                    "read_table pagination: %r",
                    self.table_name,
                    e,
                )
                self._supports_partition = False
        return [InputPartition(None)]

    def read(self, partition):
        if self.table_name == METADATA_TABLE:
            records = self._read_table_metadata()
        elif self.table_name == NAMESPACES_TABLE:
            records = self._read_namespaces()
        elif self.table_name == TABLES_TABLE:
            records = self._read_tables()
        elif self._supports_partition and partition.value is not None:
            partition_desc = json.loads(partition.value)
            records = self.lakeflow_connect.read_partition(
                self.table_name, partition_desc, self.options
            )
        else:
            records = _read_all_pages(self.lakeflow_connect, self.table_name, self.options)
        return map(lambda x: parse_value(x, self.schema), records)

    def _read_table_metadata(self):
        table_names = _decode_list_of_str_option(
            TABLE_NAME_LIST, self.options.get(TABLE_NAME_LIST)
        ) or []
        table_configs = _decode_dict_option(
            TABLE_CONFIGS, self.options.get(TABLE_CONFIGS)
        )
        all_records = []
        # Preserve caller-supplied table order — caller controls it.
        for table in table_names:
            metadata = self.lakeflow_connect.read_table_metadata(
                table, table_configs.get(table, {})
            )
            all_records.append({TABLE_NAME: table, **metadata})
        return all_records

    def _read_namespaces(self):
        # Connectors without SupportsNamespaces are flat — no rows.
        if not isinstance(self.lakeflow_connect, SupportsNamespaces):
            return []
        prefix = _decode_list_of_str_option(
            NAMESPACE_PREFIX, self.options.get(NAMESPACE_PREFIX)
        )
        namespaces = self.lakeflow_connect.list_namespaces(prefix)
        # Sort framework-side for deterministic output regardless of
        # connector iteration order.
        return [{"namespace": ns} for ns in sorted(namespaces)]

    def _read_tables(self):
        namespace_supplied = NAMESPACE in self.options
        if isinstance(self.lakeflow_connect, SupportsNamespaces):
            if not namespace_supplied:
                raise ValueError(
                    f"option '{NAMESPACE}' is required when reading "
                    f"'{TABLES_TABLE}' against a connector that implements "
                    f"SupportsNamespaces. Pass a JSON-encoded list[str] "
                    f"(use '[]' for root-level tables; walk the tree via "
                    f"'{NAMESPACES_TABLE}' to enumerate every namespace)."
                )
            namespace = _decode_list_of_str_option(
                NAMESPACE, self.options[NAMESPACE]
            )
            tables = self.lakeflow_connect.list_tables_in_namespace(namespace)
            return [
                {"namespace": namespace, TABLE_NAME: tn}
                for tn in sorted(tables)
            ]
        # Flat connector path. Reject a stray `namespace` option — the
        # caller probably mistook this connector for namespace-aware and
        # silently ignoring the option would mask the bug.
        if namespace_supplied:
            raise ValueError(
                f"option '{NAMESPACE}' was supplied but the connector does "
                f"not implement SupportsNamespaces. Either omit the option "
                f"or use a namespace-aware connector."
            )
        return [
            {"namespace": [], TABLE_NAME: tn}
            for tn in sorted(self.lakeflow_connect.list_tables())
        ]


class LakeflowSource(DataSource):
    """
    PySpark DataSource base for Lakeflow Connect.

    Two ways the connector implementation is bound:

    - Per-source subclass (wheel / multi-file deployment): subclass and set
      ``_lakeflow_connect_cls``::

          class GmailDataSource(LakeflowSource):
              _lakeflow_connect_cls = GmailLakeflowConnect

          spark.dataSource.register(GmailDataSource)

    - Merged single-file deployment (SDP): ``_lakeflow_connect_cls`` is left
      ``None`` and the connector is taken from the module-level
      ``LakeflowConnectImpl`` placeholder, which the merge script substitutes
      with the actual implementation class.
    """

    # Per-source subclasses set this. Left ``None`` on the base so the merged
    # single-file path falls back to the ``LakeflowConnectImpl`` placeholder.
    _lakeflow_connect_cls = None

    # Spark format name. Defaults to "lakeflow_connect" because Unity Catalog
    # connection-option injection looks for that exact string. A per-source
    # subclass may override this with its source name once it no longer relies
    # on UC injection (see the commented override in each source's __init__.py).
    _format_name = "lakeflow_connect"

    def __init__(self, options):
        self.options = options
        table = options.get(TABLE_NAME)
        # Catch typos against the framework's reserved virtual-table namespace
        # early — falling through to the connector with an unknown
        # `_community_*` name yields a confusing per-connector error.
        if table and table.startswith("_community_") and table not in VIRTUAL_TABLES:
            raise ValueError(
                f"unknown framework virtual table '{table}'. Valid framework "
                f"virtual tables are: {', '.join(VIRTUAL_TABLES)}. "
                f"For a regular source table, use a name that does not start "
                f"with '_community_'."
            )
        # Per-source subclasses bind the implementation via _lakeflow_connect_cls.
        # The merged single-file path leaves it None and relies on the
        # LakeflowConnectImpl placeholder (substituted by the merge script).
        connect_cls = type(self)._lakeflow_connect_cls or LakeflowConnectImpl
        self.lakeflow_connect = connect_cls(options)  # pylint: disable=abstract-class-instantiated

    @classmethod
    def name(cls):
        return cls._format_name

    def schema(self):
        table = self.options[TABLE_NAME]
        if table == METADATA_TABLE:
            return StructType(
                [
                    StructField(TABLE_NAME, StringType(), False),
                    StructField("primary_keys", ArrayType(StringType()), True),
                    StructField("cursor_field", StringType(), True),
                    StructField("ingestion_type", StringType(), True),
                ]
            )
        if table == NAMESPACES_TABLE:
            return StructType(
                [
                    StructField("namespace", ArrayType(StringType()), False),
                ]
            )
        if table == TABLES_TABLE:
            return StructType(
                [
                    StructField("namespace", ArrayType(StringType()), False),
                    StructField(TABLE_NAME, StringType(), False),
                ]
            )
        return self.lakeflow_connect.get_table_schema(table, self.options)

    def reader(self, schema: StructType):
        # Deleted records are only read by the streaming delete flow. A batch
        # read would return upserted records under a delete-flow request.
        if _is_delete_flow(self.options):
            raise ValueError(
                f"'{IS_DELETE_FLOW}=true' is only supported on streaming reads "
                f"(table '{self.options.get(TABLE_NAME)}')."
            )
        return LakeflowBatchReader(self.options, schema, self.lakeflow_connect)

    def streamReader(self, schema: StructType):
        # Use the partitioned DataSourceStreamReader when the connector
        # implements SupportsPartitionedStream and the table opts in.
        # Otherwise, delegate to super() which raises PySparkNotImplementedError,
        # causing Spark to fall back to simpleStreamReader(). The delete flow
        # always takes the simple reader: only it calls read_table_deletes().
        if _is_delete_flow(self.options):
            return super().streamReader(schema)
        if isinstance(self.lakeflow_connect, SupportsPartitionedStream):
            table = self.options[TABLE_NAME]
            if self.lakeflow_connect.is_partitioned(table):
                return LakeflowPartitionedStreamReader(self.options, schema, self.lakeflow_connect)
        return super().streamReader(schema)

    def simpleStreamReader(self, schema: StructType):
        return LakeflowStreamReader(self.options, schema, self.lakeflow_connect)
