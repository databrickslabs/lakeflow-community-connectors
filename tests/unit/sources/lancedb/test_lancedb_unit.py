"""Unit tests for LanceDB connector paths the simulator does not reach:
HTTP errors, retries, Arrow formats, pickling and the pager's guard."""

import datetime
import io
import json
import pickle
import re

import pyarrow as pa
import pytest

from databricks.labs.community_connector.interface import SupportsPartitionedStream
from databricks.labs.community_connector.sources.lancedb import lancedb as lancedb_mod
from databricks.labs.community_connector.sources.lancedb.lancedb import (
    LancedbLakeflowConnect,
)

_OPTIONS = {"api_key": "k", "project_name": "proj", "region": "us-east-1"}
_DESCRIBE = {
    "version": 3,
    "schema": {"fields": [{"name": "id", "type": {"type": "int64"}, "nullable": True}]},
}


class _Resp:
    def __init__(self, status_code=200, body=None, content=b"", headers=None):
        self.status_code = status_code
        self._body = body
        self.content = content
        self.headers = headers or {}
        self.text = json.dumps(body) if body is not None else ""

    def json(self):
        return self._body


def _arrow_file(rows, schema):
    sink = io.BytesIO()
    with pa.ipc.new_file(sink, schema) as writer:
        writer.write_table(pa.Table.from_pylist(rows, schema=schema))
    return sink.getvalue()


def _arrow_stream(rows, schema):
    sink = io.BytesIO()
    with pa.ipc.new_stream(sink, schema) as writer:
        writer.write_table(pa.Table.from_pylist(rows, schema=schema))
    return sink.getvalue()


@pytest.fixture
def connector():
    return LancedbLakeflowConnect(dict(_OPTIONS))


def _route(connector, monkeypatch, handler):
    calls = []

    def fake(method, path, json_data=None, params=None):
        calls.append((method, path, json_data, params))
        return handler(method, path, json_data, params)

    monkeypatch.setattr(connector, "_request_with_retry", fake)
    return calls


# ----- errors are raised, not hidden behind example tables -------------------


@pytest.mark.parametrize("status", [401, 403])
def test_list_tables_auth_error_raises_with_hint(connector, monkeypatch, status):
    _route(connector, monkeypatch, lambda *a: _Resp(status, {"error": "denied"}))
    with pytest.raises(RuntimeError, match=f"HTTP {status}.*api_key"):
        connector.list_tables()


def test_get_table_schema_describe_error_raises(connector, monkeypatch):
    _route(connector, monkeypatch, lambda *a: _Resp(404, {"error": "Table not found"}))
    with pytest.raises(RuntimeError, match="describe table 'documents' failed: HTTP 404"):
        connector.get_table_schema("documents", {})


def test_get_table_schema_without_fields_raises(connector, monkeypatch):
    _route(connector, monkeypatch, lambda *a: _Resp(200, {"schema": {"fields": []}}))
    with pytest.raises(RuntimeError, match="no columns"):
        connector.get_table_schema("documents", {})


def test_failed_describe_is_not_cached(connector, monkeypatch):
    answers = iter([_Resp(500, {"error": "boom"}), _Resp(200, _DESCRIBE)])
    calls = _route(connector, monkeypatch, lambda *a: next(answers))
    with pytest.raises(RuntimeError):
        connector.get_table_schema("documents", {})
    assert connector.get_table_schema("documents", {}).fieldNames() == ["id", "_rowid"]
    # Cached after the first success: no third request.
    connector.get_table_schema("documents", {})
    assert len(calls) == 2


def test_query_error_raises(connector, monkeypatch):
    def handler(method, path, json_data, params):
        if path.endswith("/describe/"):
            return _Resp(200, _DESCRIBE)
        return _Resp(400, {"error": "Invalid filter"})

    _route(connector, monkeypatch, handler)
    iterator, _ = connector.read_table("documents", {}, {})
    with pytest.raises(RuntimeError, match="query table 'documents' failed: HTTP 400"):
        list(iterator)


# ----- HTTP retry / session ----------------------------------------------------


def test_retries_transient_status_then_succeeds(connector, monkeypatch):
    answers = iter([_Resp(503, headers={"Retry-After": "0"}), _Resp(200, {"tables": []})])

    class _Session:
        headers = {}

        def request(self, *args, **kwargs):
            return next(answers)

    monkeypatch.setattr(lancedb_mod.time, "sleep", lambda s: None)
    monkeypatch.setattr(connector, "_get_session", lambda: _Session())
    assert connector._request_with_retry("GET", "/v1/table/").status_code == 200


def test_session_is_reused_and_dropped_on_pickle(connector):
    session = connector._get_session()
    assert connector._get_session() is session
    assert session.headers["x-api-key"] == "k"
    clone = pickle.loads(pickle.dumps(connector))
    assert clone._session is None
    assert clone._get_session() is not session


# ----- Arrow decoding ----------------------------------------------------------


def test_parse_arrow_file_and_stream_formats():
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("ts", pa.timestamp("us", tz="UTC")),
            pa.field("vec", pa.list_(pa.float32(), 3)),
            pa.field("_rowid", pa.uint64()),
        ]
    )
    ts = datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)
    rows = [{"id": 1, "ts": ts, "vec": [0.5, 1.0, 1.5], "_rowid": 4294967296}]
    for encoded in (_arrow_file(rows, schema), _arrow_stream(rows, schema)):
        assert LancedbLakeflowConnect._parse_arrow(encoded) == rows
    assert LancedbLakeflowConnect._parse_arrow(b"") == []


# ----- pager guard / cursor normalization -------------------------------------


def _pager_route(connector, monkeypatch, pages, count=None):
    """Serve describe, then the given Arrow pages in order, then count_rows."""
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("_rowid", pa.uint64())])
    queue = [_arrow_file(rows, schema) for rows in pages]

    def handler(method, path, json_data, params):
        if path.endswith("/describe/"):
            return _Resp(200, _DESCRIBE)
        if path.endswith("/count_rows/"):
            return _Resp(200, count)
        return _Resp(200, content=queue.pop(0))

    return _route(connector, monkeypatch, handler)


@pytest.mark.parametrize(
    "pages",
    [
        [[{"id": 1, "_rowid": 5}, {"id": 2, "_rowid": 5}]],  # repeated id in a page
        [[{"id": 1, "_rowid": 9}, {"id": 2, "_rowid": 3}]],  # descending in a page
        [
            [{"id": 1, "_rowid": 1}, {"id": 2, "_rowid": 8}],
            [{"id": 3, "_rowid": 4}],
        ],  # next page goes backwards
    ],
)
def test_pager_raises_on_rows_out_of_rowid_order(connector, monkeypatch, pages):
    _pager_route(connector, monkeypatch, pages, count=99)
    iterator, _ = connector.read_table("documents", {}, {"batch_size": "2"})
    with pytest.raises(RuntimeError, match="out of '_rowid' order"):
        list(iterator)


def test_pager_raises_when_count_rows_disagrees(connector, monkeypatch):
    pages = [[{"id": 1, "_rowid": 1}, {"id": 2, "_rowid": 2}], [{"id": 3, "_rowid": 7}]]
    calls = _pager_route(connector, monkeypatch, pages, count=4)
    iterator, _ = connector.read_table("documents", {}, {"batch_size": "2"})
    with pytest.raises(RuntimeError, match="returned 3 rows but count_rows reports 4"):
        list(iterator)
    count_call = [c for c in calls if c[1].endswith("/count_rows/")][0]
    assert count_call[2] == {"version": 3}  # same pinned version as the scan


def test_pager_passes_when_count_rows_agrees(connector, monkeypatch):
    pages = [[{"id": 1, "_rowid": 1}, {"id": 2, "_rowid": 2}], [{"id": 3, "_rowid": 7}]]
    _pager_route(connector, monkeypatch, pages, count=3)
    iterator, _ = connector.read_table("documents", {}, {"batch_size": "2"})
    assert [r["id"] for r in iterator] == [1, 2, 3]


# ----- AvailableNow terminates on a table that keeps growing -----------------


def _growing_table_route(connector, monkeypatch):
    """A fake table that gains two rows (a new version) on every request, up to
    200 rows, as if a writer were appending while the stream runs.  Queries and count_rows
    answer from the version they ask for, as LanceDB does."""
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("c", pa.int64()),
            pa.field("_rowid", pa.uint64()),
        ]
    )
    describe = {
        "schema": {
            "fields": [
                {"name": "id", "type": {"type": "int64"}, "nullable": False},
                {"name": "c", "type": {"type": "int64"}, "nullable": True},
            ]
        },
    }
    state = {"version": 3, "rows": [{"id": i, "c": i, "_rowid": i} for i in range(6)]}
    snapshots = {3: list(state["rows"])}
    clause = re.compile(r"(\w+) (>|<=) (\d+)")

    def matches(row, flt):
        for col, op, val in clause.findall(flt or ""):
            if not (row[col] > int(val) if op == ">" else row[col] <= int(val)):
                return False
        return True

    def handler(method, path, json_data, params):
        body = json_data or {}
        if path.endswith("/describe/"):
            resp = _Resp(200, {**describe, "version": state["version"]})
        else:
            flt = body.get("predicate") if path.endswith("/count_rows/") else body.get("filter")
            rows = [r for r in snapshots[body["version"]] if matches(r, flt)]
            if path.endswith("/count_rows/"):
                resp = _Resp(200, len(rows))
            else:
                resp = _Resp(200, content=_arrow_file(rows[: body["k"]], schema))
        n = len(state["rows"])  # the writer appends after every request
        if n < 200:  # finite, so a broken pin fails the asserts instead of hanging
            state["rows"] += [{"id": i, "c": i, "_rowid": i} for i in (n, n + 1)]
            state["version"] += 1
            snapshots[state["version"]] = list(state["rows"])
        return resp

    return _route(connector, monkeypatch, handler)


_GROWING_CDC = {
    "ingestion_type": "cdc",
    "cursor_field": "c",
    "primary_keys": '["id"]',
    "max_records_per_batch": "2",
    "batch_size": "2",
}


def _versions_queried(calls):
    return {c[2]["version"] for c in calls if "version" in (c[2] or {})}


def test_streaming_never_falls_back_to_read_table(connector):
    """The framework streams through the simple reader (read_table) only when
    is_partitioned() is False; it is True for every LanceDB table."""
    assert isinstance(connector, SupportsPartitionedStream)
    assert connector.is_partitioned("any_table") is True


def test_partitioned_stream_terminates_on_growing_table(connector, monkeypatch):
    calls = _growing_table_route(connector, monkeypatch)
    start, ids = {}, []
    for _ in range(50):
        end = connector.latest_offset("t", _GROWING_CDC, start_offset=start)
        if end == start:
            break
        for part in connector.get_partitions("t", _GROWING_CDC, start, end):
            ids += [r["id"] for r in connector.read_partition("t", part, _GROWING_CDC)]
        start = end
    else:
        pytest.fail("latest_offset never repeated: AvailableNow would not terminate")
    assert sorted(ids) == list(range(6))  # exactly the rows of the pinned version
    assert _versions_queried(calls) == {3}


def test_read_table_terminates_on_growing_table(connector, monkeypatch):
    calls = _growing_table_route(connector, monkeypatch)
    start, ids = {}, []
    for _ in range(50):
        rows, end = connector.read_table("t", start, _GROWING_CDC)
        ids += [r["id"] for r in rows]
        if end == start:
            break
        start = end
    else:
        pytest.fail("read_table offset never repeated: AvailableNow would not terminate")
    assert sorted(ids) == list(range(6))
    assert _versions_queried(calls) == {3}


@pytest.mark.parametrize(
    "value, expected",
    [
        (
            datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc),
            "2024-01-02T03:04:05+00:00",
        ),
        (datetime.date(2024, 1, 2), "2024-01-02"),
        (42, 42),
        ("abc", "abc"),
    ],
)
def test_normalize_cursor_is_json_serializable(value, expected):
    normalized = LancedbLakeflowConnect._normalize_cursor(value)
    assert normalized == expected
    json.dumps({"cursor": normalized})


def test_database_alias_is_not_accepted():
    with pytest.raises(ValueError):
        LancedbLakeflowConnect({"api_key": "k", "database": "proj", "region": "us-east-1"})


@pytest.mark.parametrize(
    "value, kind, expected",
    [
        (1005, None, "1005"),
        (1.5, None, "1.5"),
        ("news", None, "'news'"),
        ("it's", None, "'it''s'"),
        ("2024-01-18T14:06:20+00:00", "timestamp", "timestamp '2024-01-18T14:06:20+00:00'"),
        (
            datetime.datetime(2024, 1, 18, 14, 6, 20, tzinfo=datetime.timezone.utc),
            "timestamp",
            "timestamp '2024-01-18T14:06:20+00:00'",
        ),
        (datetime.date(2024, 1, 2), "date", "date '2024-01-02'"),
    ],
)
def test_format_cursor_value_uses_typed_literals(value, kind, expected):
    assert LancedbLakeflowConnect._format_cursor_value(value, kind) == expected


@pytest.mark.parametrize(
    "arrow_type, expected",
    [
        ({"type": "timestamp:us:UTC"}, "timestamp"),
        ({"type": "timestamp", "unit": "us"}, "timestamp"),
        ({"type": "date32:day"}, "date"),
        ({"type": "int64"}, None),
    ],
)
def test_temporal_kind_from_describe(connector, monkeypatch, arrow_type, expected):
    body = {"version": 1, "schema": {"fields": [{"name": "c", "type": arrow_type}]}}
    _route(connector, monkeypatch, lambda *a: _Resp(200, body))
    assert connector._temporal_kind("t", "c") == expected


# ----- deployed (merged) source and per-table options ------------------------


def _closure_lookup(obj, name, seen=None):
    """Find a free variable ``name`` reachable through function closures."""
    seen = seen if seen is not None else set()
    funcs = []
    if isinstance(obj, type):
        funcs = [v for v in vars(obj).values() if callable(v)]
    elif callable(obj):
        funcs = [obj]
    for func in funcs:
        code = getattr(func, "__code__", None)
        if code is None or id(func) in seen:
            continue
        seen.add(id(func))
        for var, cell in zip(code.co_freevars, func.__closure__ or ()):
            value = cell.cell_contents
            if var == name:
                return value
            found = _closure_lookup(value, name, seen)
            if found is not None:
                return found
    return None


def test_merged_source_parses_arrow_timestamps():
    """The pipeline loads the merged single-file source, where every module's
    imports share one scope.  ``import datetime`` there used to shadow utils'
    ``from datetime import datetime`` and broke ``parse_value`` for
    TimestampType (``isinstance() arg 2 must be a type``)."""
    from pyspark.sql.types import StructField, StructType, TimestampType

    from databricks.labs.community_connector.sources.lancedb import (
        _generated_lancedb_python_source as merged,
    )

    registered = []

    class _Spark:
        class dataSource:  # pylint: disable=invalid-name
            @staticmethod
            def register(cls):
                registered.append(cls)

    merged.register_lakeflow_source(_Spark())
    parse_value = _closure_lookup(registered[0], "parse_value")
    assert parse_value is not None

    ts = datetime.datetime(2024, 1, 18, 2, 28, 27, tzinfo=datetime.timezone.utc)
    schema = StructType([StructField("created_at", TimestampType())])
    assert parse_value({"created_at": ts}, schema)["created_at"] == ts


# ----- Arrow → Spark: nested list elements keep their children ---------------


def test_list_of_struct_maps_to_array_of_struct():
    """``describe`` nests a list's element as ``fields[0].type``; a struct
    element must keep its fields instead of collapsing to StringType."""
    from pyspark.sql.types import (  # pylint: disable=import-outside-toplevel
        ArrayType,
        FloatType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    from databricks.labs.community_connector.sources.lancedb.lancedb_schemas import (  # pylint: disable=import-outside-toplevel
        arrow_type_to_spark_type,
    )

    element = {
        "type": "struct",
        "fields": [
            {"name": "label", "type": {"type": "string"}, "nullable": True},
            {"name": "score", "type": {"type": "int64"}, "nullable": False},
        ],
    }
    expected = ArrayType(
        StructType(
            [
                StructField("label", StringType(), True),
                StructField("score", LongType(), False),
            ]
        ),
        True,
    )
    # LanceDB Cloud shape: element wrapped in a field under ``fields``.
    assert (
        arrow_type_to_spark_type({"type": "list", "fields": [{"name": "item", "type": element}]})
        == expected
    )
    # Element given directly as a type dict, and as a field wrapper.
    assert arrow_type_to_spark_type({"type": "list", "value_type": element}) == expected
    assert (
        arrow_type_to_spark_type({"type": "large_list", "field": {"name": "item", "type": element}})
        == expected
    )
    # list<list<float>> keeps both levels.
    assert arrow_type_to_spark_type(
        {
            "type": "list",
            "fields": [
                {
                    "name": "item",
                    "type": {
                        "type": "list",
                        "fields": [{"name": "item", "type": {"type": "float"}}],
                    },
                }
            ],
        }
    ) == ArrayType(ArrayType(FloatType(), True), True)


def test_cursor_pass_pages_at_max_batch_size(connector, monkeypatch):
    """The cursor-only pass reads two narrow columns, so it pages at the API
    maximum; the full-row pass keeps the user's ``batch_size``."""
    from databricks.labs.community_connector.sources.lancedb.lancedb_schemas import (  # pylint: disable=import-outside-toplevel
        MAX_BATCH_SIZE,
    )

    calls = _growing_table_route(connector, monkeypatch)
    options = {**_GROWING_CDC, "batch_size": "3"}
    end = connector.latest_offset("t", options, start_offset={})
    cursor_pass = [c for c in calls if c[1].endswith("/query/")]
    assert cursor_pass and all(c[2]["k"] == MAX_BATCH_SIZE for c in cursor_pass)
    assert all(c[2]["columns"] == {"column_names": ["c"]} for c in cursor_pass)

    calls.clear()
    for partition in connector.get_partitions("t", options, {}, end):
        list(connector.read_partition("t", partition, options))
    full_pass = [c for c in calls if c[1].endswith("/query/")]
    assert full_pass and all(c[2]["k"] == 3 for c in full_pass)


# ----- managed ingestion: table options arrive only as constructor options ---

_PIPELINE_CDC = {
    "ingestion_type": "cdc",
    "cursor_field": "c",
    "primary_keys": '["id"]',
    "max_records_per_batch": "2",
}


def test_metadata_falls_back_to_constructor_table_options(monkeypatch):
    """Managed ingestion's metadata read passes empty table options; the mode
    must come from the options the connector was constructed with."""
    connector = LancedbLakeflowConnect({**_OPTIONS, **_PIPELINE_CDC})
    _growing_table_route(connector, monkeypatch)
    assert connector.read_table_metadata("t", {}) == {
        "primary_keys": ["id"],
        "cursor_field": "c",
        "ingestion_type": "cdc",
    }


def test_call_table_options_override_constructor_options(monkeypatch):
    """Keys set in the call win; keys it leaves out still come from the
    constructor (here ``primary_keys``), one key at a time."""
    connector = LancedbLakeflowConnect({**_OPTIONS, **_PIPELINE_CDC})
    _growing_table_route(connector, monkeypatch)
    assert connector.read_table_metadata("t", {"ingestion_type": "snapshot"}) == {
        "primary_keys": ["id"],
        "cursor_field": None,
        "ingestion_type": "snapshot",
    }
    assert (
        connector.read_table_metadata("t", {"ingestion_type": "append", "cursor_field": "id"})[
            "cursor_field"
        ]
        == "id"
    )


def test_no_table_options_anywhere_is_snapshot(connector, monkeypatch):
    _growing_table_route(connector, monkeypatch)
    assert connector.read_table_metadata("t", {})["ingestion_type"] == "snapshot"


def test_framework_metadata_read_without_table_configs_plans_cdc(monkeypatch):
    """The managed path end to end: the framework's ``_community_table_metadata``
    read with ``tableNameList`` only (no ``tableConfigs``), the table options sent
    as top-level options, as the managed ingestion server does."""
    from databricks.labs.community_connector.sources.lancedb import (  # pylint: disable=import-outside-toplevel
        LancedbDataSource,
    )

    spark_options = {
        **_OPTIONS,
        **_PIPELINE_CDC,
        "tableName": "_community_table_metadata",
        "tableNameList": '["t"]',
    }
    source = LancedbDataSource(spark_options)
    _growing_table_route(source.lakeflow_connect, monkeypatch)
    reader = source.reader(source.schema())
    rows = [
        dict(zip(source.schema().fieldNames(), r))
        for p in reader.partitions()
        for r in reader.read(p)
    ]
    assert rows == [
        {"tableName": "t", "primary_keys": ["id"], "cursor_field": "c", "ingestion_type": "cdc"}
    ]


def test_streaming_with_constructor_options_reads_all_rows_once(monkeypatch):
    """With the mode only in the constructor options, the partitioned stream
    runs in cdc batches of ``max_records_per_batch`` and lands each row once."""
    connector = LancedbLakeflowConnect({**_OPTIONS, **_PIPELINE_CDC})
    calls = _growing_table_route(connector, monkeypatch)
    start, ids, batches = {}, [], 0
    for _ in range(50):
        end = connector.latest_offset("t", {}, start_offset=start)
        if end == start:
            break
        for part in connector.get_partitions("t", {}, start, end):
            ids += [r["id"] for r in connector.read_partition("t", part, {})]
        start, batches = end, batches + 1
    assert sorted(ids) == list(range(6)) and batches == 3  # 6 rows, 2 per batch
    assert _versions_queried(calls) == {3}


# ----- bounded waits, strict options, no silent empty table list -------------


@pytest.mark.parametrize("retry_after, expected", [("86400", 60.0), ("5", 5.0), ("junk", 1.0)])
def test_retry_after_is_capped(connector, monkeypatch, retry_after, expected):
    answers = iter([_Resp(429, headers={"Retry-After": retry_after}), _Resp(200, {"tables": []})])
    sleeps = []

    class _Session:
        headers = {}

        def request(self, *args, **kwargs):
            return next(answers)

    monkeypatch.setattr(lancedb_mod.time, "sleep", sleeps.append)
    monkeypatch.setattr(connector, "_get_session", lambda: _Session())
    assert connector._request_with_retry("GET", "/v1/table/").status_code == 200
    assert sleeps == [expected]


@pytest.mark.parametrize(
    "options, message",
    [
        ({"batch_size": "0"}, "'batch_size' must be between 1 and 10000; got 0"),
        ({"batch_size": "20000"}, "'batch_size' must be between 1 and 10000; got 20000"),
        (
            {
                "ingestion_type": "cdc",
                "cursor_field": "c",
                "primary_keys": '["id"]',
                "max_records_per_batch": "0",
            },
            "'max_records_per_batch' must be at least 1; got 0",
        ),
    ],
)
def test_out_of_range_options_raise(connector, monkeypatch, options, message):
    _growing_table_route(connector, monkeypatch)
    with pytest.raises(ValueError, match=re.escape(message)):
        if options.get("ingestion_type") == "cdc":
            connector.latest_offset("t", options, start_offset={})
        else:
            list(connector.read_table("t", None, options)[0])


@pytest.mark.parametrize("batch_size", ["1", "10000"])
def test_batch_size_bounds_are_accepted(connector, monkeypatch, batch_size):
    _growing_table_route(connector, monkeypatch)
    iterator, _ = connector.read_table("t", None, {"batch_size": batch_size})
    assert sorted(r["id"] for r in iterator) == list(range(6))


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"page_token": None},
        {"tables": "documents"},
        "documents",
        None,
        {"tables": [123]},
        {"tables": [{"id": "x"}]},
    ],
)
def test_list_tables_unexpected_body_raises(connector, monkeypatch, body):
    _route(connector, monkeypatch, lambda *a: _Resp(200, body))
    with pytest.raises(RuntimeError, match="list tables returned"):
        connector.list_tables()


@pytest.mark.parametrize(
    "body, expected",
    [
        ({"tables": []}, []),
        ({"tables": ["a", "b"]}, ["a", "b"]),
        ({"tables": [{"name": "a"}]}, ["a"]),
        (["a"], ["a"]),
    ],
)
def test_list_tables_accepted_shapes(connector, monkeypatch, body, expected):
    _route(connector, monkeypatch, lambda *a: _Resp(200, body))
    assert connector.list_tables() == expected


# ----- _init_time cap for temporal cursors ------------------------------------


def test_init_cap_by_cursor_kind(connector):
    assert connector._init_cap("timestamp") == connector._init_time
    assert connector._init_cap("date") == connector._init_time.date()
    assert connector._init_cap(None) is None  # numeric / string cursors: version pin only


@pytest.mark.parametrize(
    "since, expected",
    [
        ("2000-01-01T00:00:00+00:00", False),
        ("2999-01-01T00:00:00Z", True),
        ("2999-01-01T00:00:00", True),  # naive offsets are read as UTC
        ("not-a-time", False),
    ],
)
def test_at_or_past_timestamp(connector, since, expected):
    assert connector._at_or_past(since, connector._init_time) is expected


def test_at_or_past_date(connector):
    today = connector._init_time.date()
    assert connector._at_or_past(today.isoformat(), today) is True
    assert connector._at_or_past("2000-01-01", today) is False


def test_next_cut_stops_at_init_time_without_a_request(connector, monkeypatch):
    calls = _route(connector, monkeypatch, lambda *a: pytest.fail("no request expected"))
    monkeypatch.setattr(connector, "_temporal_kind", lambda table, column: "timestamp")
    future = "2999-01-01T00:00:00+00:00"
    assert connector._next_cut("t", {}, "updated_at", future) is None
    assert calls == []
