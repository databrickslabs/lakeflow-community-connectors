"""Unit tests for LanceDB connector paths the simulator does not reach:
HTTP errors, retries, Arrow formats, pickling and the pager's guard."""

import datetime
import io
import json
import pickle

import pyarrow as pa
import pytest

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
        [[{"id": 1, "_rowid": 5}, {"id": 2, "_rowid": 5}]],   # repeated id in a page
        [[{"id": 1, "_rowid": 9}, {"id": 2, "_rowid": 3}]],   # descending in a page
        [[{"id": 1, "_rowid": 1}, {"id": 2, "_rowid": 8}],
         [{"id": 3, "_rowid": 4}]],                           # next page goes backwards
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


@pytest.mark.parametrize(
    "value, expected",
    [
        (datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc),
         "2024-01-02T03:04:05+00:00"),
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
        (datetime.datetime(2024, 1, 18, 14, 6, 20, tzinfo=datetime.timezone.utc),
         "timestamp", "timestamp '2024-01-18T14:06:20+00:00'"),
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
