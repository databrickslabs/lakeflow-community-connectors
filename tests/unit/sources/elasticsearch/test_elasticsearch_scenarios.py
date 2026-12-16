"""Scenario tests for the Elasticsearch connector.

The first group runs the connector against the simulator (committed corpus
under ``source_simulator/specs/elasticsearch``) and checks the read
guarantees the generic suite doesn't: every document exactly once across
micro-batches, no batch boundary inside a run of equal cursor values, and
the init-time cap. The second group covers the mapping and ``_source``
normalization helpers directly.
"""

from __future__ import annotations

import base64
import copy
import json
from pathlib import Path
from typing import Iterator

import pytest
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DecimalType,
    DoubleType,
    LongType,
    StringType,
    StructType,
    TimestampType,
)

from databricks.labs.community_connector.libs.utils import parse_value
from databricks.labs.community_connector.source_simulator import MODE_SIMULATE, Simulator
from databricks.labs.community_connector.sources.elasticsearch.elasticsearch import (
    ElasticsearchLakeflowConnect,
)
from databricks.labs.community_connector.sources.elasticsearch.elasticsearch_client import (
    auth_hint,
    build_auth,
)
from databricks.labs.community_connector.sources.elasticsearch.elasticsearch_schema import (
    field_to_spark_type,
    find_field,
    merge_properties,
    normalize_date,
    normalize_document,
    properties_from_mapping_response,
    properties_to_struct,
)

_SPEC_DIR = (
    Path(__file__).resolve().parents[4]
    / "src/databricks/labs/community_connector/source_simulator/specs/elasticsearch"
)
_CORPUS_DIR = _SPEC_DIR / "corpus"
_CONFIG = {"endpoint": "https://simulator.elasticsearch.local:9200", "api_key": "fake"}


def _corpus(index: str) -> list[dict]:
    return json.loads((_CORPUS_DIR / f"{index}.json").read_text())


def _backing_index(stream: str) -> str:
    cluster = json.loads((_CORPUS_DIR / "_cluster.json").read_text())
    return next(s for s in cluster["data_streams"] if s["name"] == stream)["backing_indices"][0]


@pytest.fixture
def connector() -> Iterator[ElasticsearchLakeflowConnect]:
    sim = Simulator(
        mode=MODE_SIMULATE, spec_path=_SPEC_DIR / "endpoints.yaml", corpus_dir=_CORPUS_DIR
    )
    with sim:
        yield ElasticsearchLakeflowConnect(_CONFIG)


def _walk(connector, table: str, options: dict) -> list[list[dict]]:
    """Call read_table like the framework does until the offset stops moving."""
    batches, offset = [], {}
    for _ in range(100):
        records, new_offset = connector.read_table(table, offset, options)
        records = list(records)
        if new_offset == offset:
            assert not records, "a call that returns the same offset must return no records"
            return batches
        batches.append(records)
        offset = new_offset
    raise AssertionError(f"read of {table} did not terminate")


# --------------------------------------------------------------------------- #
# Discovery and metadata
# --------------------------------------------------------------------------- #


def test_list_tables_includes_aliases_and_data_streams_not_hidden_indices(connector):
    tables = connector.list_tables()
    assert {"lcc_orders", "lcc_catalog", "lcc_catalog_alias", "lcc-events"} <= set(tables)
    assert not [t for t in tables if t.startswith(".")]


@pytest.mark.parametrize("name", ["lcc_*", "lcc_orders,lcc_catalog", "missing_index"])
def test_unknown_or_pattern_table_names_are_rejected(connector, name):
    with pytest.raises(ValueError):
        connector.get_table_schema(name, {})


def test_default_metadata(connector):
    assert connector.read_table_metadata("lcc_orders", {}) == {
        "primary_keys": ["_id"],
        "ingestion_type": "cdc",
        "cursor_field": "updated_at",
    }
    assert connector.read_table_metadata("lcc-events", {})["cursor_field"] == "@timestamp"
    assert connector.read_table_metadata("lcc_catalog", {}) == {
        "primary_keys": ["_id"],
        "ingestion_type": "snapshot",
    }


@pytest.mark.parametrize(
    "table, options",
    [
        ("lcc_orders", {"cursor_field": "_seq_no"}),  # metadata field
        ("lcc_orders", {"cursor_field": "title"}),  # text is not sortable
        ("lcc_orders", {"cursor_field": "title.raw"}),  # multi-field: not in _source
        ("lcc_orders", {"cursor_field": "items.qty"}),  # inside a nested field
        ("lcc_orders", {"cursor_field": "does_not_exist"}),
        ("lcc_orders", {"ingestion_type": "cdc_with_deletes"}),
        ("lcc_catalog", {"ingestion_type": "cdc"}),  # no cursor available
    ],
)
def test_invalid_metadata_options_raise(connector, table, options):
    with pytest.raises(ValueError):
        connector.read_table_metadata(table, options)


def test_schema_has_id_and_skips_alias_fields(connector):
    schema = connector.get_table_schema("lcc_orders", {})
    names = schema.fieldNames()
    assert names[-1] == "_id" and not schema["_id"].nullable
    assert "customer_name" not in names  # field alias: never in _source
    assert isinstance(schema["big_counter"].dataType, DecimalType)
    assert isinstance(schema["items"].dataType, ArrayType)


# --------------------------------------------------------------------------- #
# Incremental reads
# --------------------------------------------------------------------------- #


def test_cdc_walk_reads_each_document_once_and_never_splits_equal_cursors(connector):
    batches = _walk(connector, "lcc_orders", {"max_records_per_batch": "10", "page_size": "4"})
    ids = [r["_id"] for b in batches for r in b]
    expected = {d["_id"] for d in _corpus("lcc_orders")}
    assert len(ids) == len(set(ids)) and set(ids) == expected  # future clones excluded
    assert len(batches) > 1
    for prev, nxt in zip(batches, batches[1:]):
        assert prev[-1]["updated_at"] < nxt[0]["updated_at"]


def test_run_of_equal_cursors_longer_than_batch_limit_is_read_in_one_batch(connector):
    batches = _walk(connector, "lcc_orders", {"max_records_per_batch": "1", "page_size": "2"})
    sizes = {len(b) for b in batches}
    assert sizes == {7}  # the corpus groups 7 documents per updated_at value
    assert sum(len(b) for b in batches) == len(_corpus("lcc_orders"))


def test_append_walk_on_data_stream_with_date_nanos_cursor(connector):
    options = {"ingestion_type": "append", "max_records_per_batch": "8", "page_size": "5"}
    batches = _walk(connector, "lcc-events", options)
    ids = [r["_id"] for b in batches for r in b]
    assert len(ids) == len(set(ids)) == len(_corpus(_backing_index("lcc-events")))


def test_numeric_cursor_walk_reads_each_document_once(connector):
    options = {"cursor_field": "seq", "max_records_per_batch": "6"}
    batches = _walk(connector, "lcc_metrics", options)
    ids = [r["_id"] for b in batches for r in b]
    assert len(ids) == len(set(ids)) == len(_corpus("lcc_metrics"))


def test_cdc_lookback_rereads_window_once_per_run(connector):
    options = {"max_records_per_batch": "10"}
    batches = _walk(connector, "lcc_orders", options)
    last = batches[-1][-1]
    _, final_offset = connector.read_table("lcc_orders", {}, {"max_records_per_batch": "1000"})
    assert final_offset["cursor"] > 0

    # A new run (new instance) re-reads the 60 s before the stored cursor once.
    with Simulator(
        mode=MODE_SIMULATE, spec_path=_SPEC_DIR / "endpoints.yaml", corpus_dir=_CORPUS_DIR
    ):
        next_run = ElasticsearchLakeflowConnect(_CONFIG)
        stored = {"cursor": final_offset["cursor"], "run": 1}
        records, offset = next_run.read_table("lcc_orders", stored, {})
        reread = list(records)
        assert reread and all(r["updated_at"] == last["updated_at"] for r in reread)
        assert offset["cursor"] == stored["cursor"] and offset != stored
        records, again = next_run.read_table("lcc_orders", offset, {})
        assert list(records) == [] and again == offset

        records, offset = next_run.read_table("lcc_orders", stored, {"lookback_seconds": "0"})
        assert list(records) == [] and offset == stored


def test_lookback_window_is_paged_and_terminates_with_fresh_instances(connector):
    _, final_offset = connector.read_table("lcc_orders", {}, {"max_records_per_batch": "1000"})
    options = {"lookback_seconds": "180", "max_records_per_batch": "7"}
    offset = {"cursor": final_offset["cursor"], "run": 1}
    batches = []
    for _ in range(20):
        # worst case: a new connector instance for every call
        records, new_offset = ElasticsearchLakeflowConnect(_CONFIG).read_table(
            "lcc_orders", offset, options
        )
        records = list(records)
        if new_offset == offset:
            assert not records
            break
        batches.append(records)
        offset = new_offset
    else:
        raise AssertionError("lookback re-read did not terminate")
    # window (cursor - 180 s, cursor] holds three groups of 7 documents
    assert [len(b) for b in batches] == [7, 7, 7]
    ids = [r["_id"] for b in batches for r in b]
    assert len(set(ids)) == 21
    assert offset["cursor"] == final_offset["cursor"] and "window_pos" not in offset


def test_lookback_is_rejected_for_append(connector):
    with pytest.raises(ValueError):
        connector.read_table_metadata(
            "lcc-events", {"ingestion_type": "append", "lookback_seconds": "30"}
        )


def test_array_field_cannot_be_cursor(connector):
    with pytest.raises(ValueError):
        connector.read_table_metadata(
            "lcc_orders", {"cursor_field": "status", "array_fields": "status"}
        )
    with pytest.raises(ValueError):
        connector.get_table_schema("lcc_orders", {"array_fields": "no_such_field"})


def test_offset_past_init_time_returns_same_offset(connector):
    future = {"cursor": connector._init_time_ms + 1}  # pylint: disable=protected-access
    records, offset = connector.read_table("lcc_orders", future, {})
    assert list(records) == [] and offset == future


def test_snapshot_via_alias_returns_all_documents_and_parses(connector):
    schema = connector.get_table_schema("lcc_catalog_alias", {})
    records, offset = connector.read_table("lcc_catalog_alias", {}, {"page_size": "3"})
    records = list(records)
    assert offset == {}
    assert len(records) == len(_corpus("lcc_catalog"))
    for record in records:
        parse_value(record, schema)


def test_every_record_parses_against_its_schema(connector):
    for table in connector.list_tables():
        schema = connector.get_table_schema(table, {})
        options = {"cursor_field": "seq"} if table == "lcc_metrics" else {}
        records, _ = connector.read_table(table, {}, options)
        for record in records:
            parse_value(record, schema)


# --------------------------------------------------------------------------- #
# Authentication
# --------------------------------------------------------------------------- #


def test_auth_is_inferred_from_credentials():
    assert build_auth({"api_key": "k"}).headers() == {"Authorization": "ApiKey k"}
    assert build_auth({"token": "t"}).headers() == {"Authorization": "Bearer t"}
    basic = build_auth({"username": "u", "password": "p"}).headers()["Authorization"]
    assert basic == "Basic " + base64.b64encode(b"u:p").decode()


@pytest.mark.parametrize(
    "options",
    [{}, {"authentication": "BASIC", "username": "u"}, {"authentication": "KERBEROS"}],
)
def test_auth_errors(options):
    with pytest.raises(ValueError):
        build_auth(options)


@pytest.mark.parametrize("endpoint", ["", "http://es.example.com:9200", "es.example.com:9200"])
def test_endpoint_must_be_https(endpoint):
    with pytest.raises(ValueError):
        ElasticsearchLakeflowConnect({"endpoint": endpoint, "api_key": "k"})


def test_retries_apply_to_every_scheme():
    client = ElasticsearchLakeflowConnect(_CONFIG)._client  # pylint: disable=protected-access
    adapters = client.session.adapters.values()
    assert all(a.max_retries.total == 3 for a in adapters)


# --------------------------------------------------------------------------- #
# Mapping -> schema and _source normalization
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "field, expected",
    [
        ({"type": "keyword"}, StringType()),
        ({"type": "integer"}, LongType()),
        ({"type": "unsigned_long"}, DecimalType(20, 0)),
        ({"type": "half_float"}, DoubleType()),
        ({"type": "boolean"}, BooleanType()),
        ({"type": "binary"}, BinaryType()),
        ({"type": "date_nanos"}, TimestampType()),
        ({"type": "flattened"}, StringType()),
        ({"type": "object", "enabled": False}, StringType()),
        ({"type": "dense_vector", "dims": 3}, ArrayType(DoubleType(), True)),
        ({"type": "something_new"}, StringType()),
    ],
)
def test_field_to_spark_type(field, expected):
    assert field_to_spark_type(field) == expected


def test_custom_cursor_on_object_path(connector):
    metadata = connector.read_table_metadata("lcc_orders", {"cursor_field": "customer.name"})
    assert metadata["cursor_field"] == "customer.name"


def test_object_and_nested_become_struct_and_array_of_struct():
    obj = field_to_spark_type({"properties": {"a": {"type": "long"}}})
    nested = field_to_spark_type({"type": "nested", "properties": {"a": {"type": "long"}}})
    assert isinstance(obj, StructType)
    assert isinstance(nested, ArrayType) and isinstance(nested.elementType, StructType)


@pytest.mark.parametrize(
    "value, field, expected",
    [
        ("2026-11-01T10:00:00Z", {"type": "date"}, "2026-11-01T10:00:00.000000+00:00"),
        ("2026-11-01", {"type": "date"}, "2026-11-01T00:00:00.000000+00:00"),
        ("2026-11-01T10:00:00+0200", {"type": "date"}, "2026-11-01T10:00:00.000000+02:00"),
        (
            "2026-11-01T10:00:00.123456789Z",
            {"type": "date_nanos"},
            "2026-11-01T10:00:00.123456+00:00",
        ),
        (1793527200000, {"type": "date"}, "2026-11-01T10:00:00+00:00"),
        ("1793527200000", {"type": "date"}, "2026-11-01T10:00:00+00:00"),
        (1793527200, {"type": "date", "format": "epoch_second"}, "2026-11-01T10:00:00+00:00"),
        (["2026-11-01T10:00:00Z", "2027-01-01"], {"type": "date"}, "2026-11-01T10:00:00.000000+00:00"),
        ("2026", {"type": "date"}, "2026-01-01T00:00:00.000000+00:00"),
        # default format: digits that are not an ISO year are epoch millis, as in Elasticsearch
        ("20261209", {"type": "date"}, "1970-01-01T05:37:41.209000+00:00"),
        ("1793527200000", {"type": "date", "format": "strict_date_optional_time"}, None),
        (10**20, {"type": "date"}, None),  # outside Python's datetime range
        ("not a date", {"type": "date"}, None),
    ],
)
def test_normalize_date(value, field, expected):
    assert normalize_date(value, field) == expected


def test_normalize_document_reshapes_values_to_the_schema():
    properties = {
        "tags": {"type": "keyword"},
        "single": {"type": "keyword"},
        "flag": {"type": "keyword"},
        "count": {"type": "long"},
        "payload": {"type": "object", "enabled": False},
        "loc": {"type": "geo_point"},
        "loc_wkt": {"type": "geo_point"},
        "loc_str": {"type": "geo_point"},
        "user": {"properties": {"name": {"type": "keyword"}, "age": {"type": "long"}}},
        "items": {"type": "nested", "properties": {"sku": {"type": "keyword"}}},
        "empty": {"properties": {"x": {"type": "long"}}},
    }
    doc = normalize_document(
        {
            "tags": ["a", "b"],
            "single": ["only"],
            "flag": True,
            "count": [3, 4],
            "payload": {"k": [1, 2]},
            "loc": [13.4, 52.5],
            "loc_wkt": "POINT (13.4 52.5)",
            "loc_str": "52.5,13.4",
            "user.name": "ada",
            "user": {"age": 36},
            "items": {"sku": "s1"},
            "empty": {},
            "unmapped": "dropped",
        },
        properties,
    )
    assert doc == {
        "tags": '["a","b"]',
        "single": "only",
        "flag": "true",
        "count": 3,
        "payload": '{"k":[1,2]}',
        "loc": {"lon": 13.4, "lat": 52.5},
        "loc_wkt": {"lon": 13.4, "lat": 52.5},
        "loc_str": {"lat": 52.5, "lon": 13.4},
        "user": {"name": "ada", "age": 36},
        "items": [{"sku": "s1"}],
        "empty": None,
    }


def test_custom_date_format_is_kept_as_raw_string():
    field = {"type": "date", "format": "dd/MM/yyyy||yyyyMMdd"}
    assert field_to_spark_type(field) == StringType()
    assert normalize_document({"d": "09/12/2026"}, {"d": field}) == {"d": "09/12/2026"}


def test_geohash_is_decoded():
    point = normalize_document({"p": "u33dc0"}, {"p": {"type": "geo_point"}})["p"]
    assert point["lat"] == pytest.approx(52.517, abs=0.01)
    assert point["lon"] == pytest.approx(13.409, abs=0.01)


def test_array_fields_keep_every_value():
    properties = {
        "counts": {"type": "long"},
        "tags": {"type": "keyword"},
        "comments": {"properties": {"author": {"type": "keyword"}}},
        "points": {"type": "geo_point"},
        "when": {"type": "date"},
        "items": {"type": "nested", "properties": {"codes": {"type": "keyword"}}},
    }
    arrays = frozenset({"counts", "tags", "comments", "points", "when", "items.codes"})
    schema = properties_to_struct(properties, arrays)
    for name in ("counts", "tags", "comments", "points", "when"):
        assert isinstance(schema[name].dataType, ArrayType), name
    assert isinstance(schema["comments"].dataType.elementType, StructType)
    items_element = schema["items"].dataType.elementType
    assert isinstance(items_element["codes"].dataType, ArrayType)

    doc = normalize_document(
        {
            "counts": [3, [7]],
            "tags": "solo",
            "comments": [{"author": "a"}, {"author": "b"}],
            "points": [[13.4, 52.5], "52.0,13.0"],
            "when": ["2026-11-01", 1793527200000],
            "items": [{"codes": "x"}, {"codes": ["y", "z"]}],
        },
        properties,
        arrays,
    )
    assert doc == {
        "counts": [3, 7],
        "tags": ["solo"],
        "comments": [{"author": "a"}, {"author": "b"}],
        "points": [{"lon": 13.4, "lat": 52.5}, {"lat": 52.0, "lon": 13.0}],
        "when": ["2026-11-01T00:00:00.000000+00:00", "2026-11-01T10:00:00+00:00"],
        "items": [{"codes": ["x"]}, {"codes": ["y", "z"]}],
    }
    parse_value(doc, schema)


def test_alias_mappings_are_merged_and_conflicts_raise():
    response = {
        "a": {"mappings": {"properties": {"x": {"type": "long"}, "o": {"properties": {"p": {"type": "keyword"}}}}}},
        "b": {"mappings": {"properties": {"y": {"type": "keyword"}, "o": {"properties": {"q": {"type": "long"}}}}}},
    }
    merged = properties_from_mapping_response("alias", response)
    assert set(merged) == {"x", "y", "o"} and set(merged["o"]["properties"]) == {"p", "q"}
    with pytest.raises(ValueError):
        merge_properties({"x": {"type": "long"}}, {"x": {"type": "keyword"}})


# --------------------------------------------------------------------------- #
# Review follow-ups
# --------------------------------------------------------------------------- #


def test_records_carry_index_for_alias_primary_key_override(connector):
    schema = connector.get_table_schema("lcc_catalog_alias", {})
    assert schema.fieldNames()[-2:] == ["_index", "_id"]
    assert not schema["_index"].nullable
    records, _ = connector.read_table("lcc_catalog_alias", {}, {})
    assert {r["_index"] for r in records} == {"lcc_catalog"}


def test_keyword_cursor_walk_reads_each_document_once(connector):
    options = {"cursor_field": "customer.name", "max_records_per_batch": "4", "page_size": "3"}
    batches = _walk(connector, "lcc_orders", options)
    ids = [r["_id"] for b in batches for r in b]
    assert len(ids) == len(set(ids)) == len(_corpus("lcc_orders"))
    for prev, nxt in zip(batches, batches[1:]):
        assert prev[-1]["customer"]["name"] < nxt[0]["customer"]["name"]


def test_numeric_cursor_ignores_documents_added_after_first_read():
    sim = Simulator(
        mode=MODE_SIMULATE, spec_path=_SPEC_DIR / "endpoints.yaml", corpus_dir=_CORPUS_DIR
    )
    with sim:
        connector = ElasticsearchLakeflowConnect(_CONFIG)
        options = {"cursor_field": "seq", "max_records_per_batch": "6"}
        records, offset = connector.read_table("lcc_metrics", {}, options)
        first_ids = [r["_id"] for r in records]
        late = {"_id": "late-doc", "_source": {"seq": 10**6, "name": "late", "value": 1.0}}
        sim.corpus.tables["lcc_metrics"] = list(sim.corpus.get("lcc_metrics")) + [late]
        ids = list(first_ids)
        for _ in range(50):
            records, new_offset = connector.read_table("lcc_metrics", offset, options)
            records = list(records)
            if new_offset == offset:
                break
            ids += [r["_id"] for r in records]
            offset = new_offset
        assert "late-doc" not in ids
        assert len(ids) == len(set(ids)) == len(_corpus("lcc_metrics"))
        # a new run (new instance) picks it up
        records, _ = ElasticsearchLakeflowConnect(_CONFIG).read_table("lcc_metrics", offset, options)
        assert [r["_id"] for r in records] == ["late-doc"]


def test_cursor_field_change_since_last_offset_fails(connector):
    _, offset = connector.read_table("lcc_orders", {}, {"max_records_per_batch": "5"})
    assert offset["cursor_field"] == "updated_at"
    with pytest.raises(ValueError, match="full refresh"):
        connector.read_table("lcc_orders", offset, {"cursor_field": "created_at"})


def test_run_of_equal_cursor_values_beyond_cap_fails_clearly(connector):
    # 12 documents share status 'cancelled'; the cap is 10 x max_records_per_batch
    options = {"cursor_field": "status", "max_records_per_batch": "1"}
    with pytest.raises(RuntimeError, match="share status = 'cancelled'"):
        connector.read_table("lcc_orders", {}, options)
    batches = _walk(connector, "lcc_orders", {"cursor_field": "status", "max_records_per_batch": "2"})
    assert sum(len(b) for b in batches) == len(_corpus("lcc_orders"))


@pytest.mark.parametrize(
    "table, options",
    [
        ("lcc_metrics", {"cursor_field": "seq", "lookback_seconds": "30"}),  # numeric cursor
        ("lcc_catalog", {"lookback_seconds": "30"}),  # snapshot
    ],
)
def test_lookback_without_date_cursor_is_rejected(connector, table, options):
    with pytest.raises(ValueError, match="only applies to cdc tables"):
        connector.read_table_metadata(table, options)


def test_missing_default_cursor_message_names_the_reason(connector):
    with pytest.raises(ValueError) as err:
        connector.read_table_metadata("lcc_catalog", {"ingestion_type": "cdc"})
    assert "'@timestamp' is not mapped" in str(err.value)
    assert "cursor_field" in str(err.value)
    with pytest.raises(ValueError, match="listed in array_fields"):
        connector.read_table_metadata(
            "lcc_orders", {"ingestion_type": "cdc", "array_fields": "updated_at"}
        )


@pytest.mark.parametrize("ingestion_type", ["cdc", "snapshot"])
def test_partial_shard_results_fail_the_read(ingestion_type):
    sim = Simulator(
        mode=MODE_SIMULATE, spec_path=_SPEC_DIR / "endpoints.yaml", corpus_dir=_CORPUS_DIR
    )
    with sim:
        cluster = copy.deepcopy(sim.corpus.get("_cluster"))
        entry = next(e for e in cluster["indices"] if e["name"] == "lcc_orders")
        entry["sim_shard_failures"] = [
            {"shard": 1, "index": "lcc_orders", "reason": {"type": "node_left", "reason": "node left"}}
        ]
        sim.corpus.tables["_cluster"] = cluster

        connector = ElasticsearchLakeflowConnect(_CONFIG)
        searches = []
        post = connector._client.post

        def spy(path, body=None, params=None):
            if path.endswith("_search") and body and "pit" in body:
                searches.append(params or {})
            return post(path, body=body, params=params)

        connector._client.post = spy
        with pytest.raises(RuntimeError, match="failed on 1 of 2 shards: node left"):
            records, _ = connector.read_table("lcc_orders", {}, {"ingestion_type": ingestion_type})
            list(records)  # snapshots read lazily
        assert searches and all(
            p.get("allow_partial_search_results") == "false" for p in searches
        )


def test_auth_errors_name_the_credential_options():
    assert "'api_key'" in auth_hint(401, build_auth({"api_key": "k"}))
    hint = auth_hint(403, build_auth({"username": "u", "password": "p"}))
    assert "'username' and 'password'" in hint and "view_index_metadata" in hint
    assert auth_hint(404, build_auth({"token": "t"})) == ""


def test_malformed_values_become_null_instead_of_failing():
    properties = {
        "n": {"type": "long"},
        "f": {"type": "double"},
        "u": {"type": "unsigned_long"},
        "b": {"type": "boolean"},
        "bin": {"type": "binary"},
        "g": {"type": "geo_point"},
        "g2": {"type": "geo_point"},
    }
    doc = normalize_document(
        {"n": "n/a", "f": "x", "u": -1, "b": "maybe", "bin": "%%%", "g": {"lat": "x", "lon": 1},
         "g2": "POINT (a b)"},
        properties,
    )
    assert doc == {k: None for k in properties}
    # outside the 64-bit range of a long column
    for big in (1e20, -(2**63) - 1, 2**63, "100000000000000000000"):
        assert normalize_document({"n": big}, properties) == {"n": None}
    assert normalize_document({"n": 2**63 - 1}, properties) == {"n": 2**63 - 1}
    assert normalize_document({"n": -(2**63)}, properties) == {"n": -(2**63)}
    coerced = normalize_document({"n": " 42 ", "f": "1.5", "u": "18446744073709551615", "b": "false"},
                                 properties)
    assert coerced == {"n": 42, "f": 1.5, "u": 2**64 - 1, "b": False}


def test_literal_dotted_keys_with_subobjects_false():
    properties = {"metrics.cpu": {"type": "double"}, "host": {"properties": {"name": {"type": "keyword"}}}}
    doc = normalize_document({"metrics.cpu": 1.5, "host.name": "a"}, properties)
    assert doc == {"metrics.cpu": 1.5, "host": {"name": "a"}}


def test_find_field_prefers_literal_dotted_names():
    properties = {
        "metrics.cpu": {"type": "double"},
        "host": {"properties": {"name": {"type": "keyword"}}},
        "stats": {"subobjects": False, "properties": {"cpu.user": {"type": "long"}}},
    }
    assert find_field(properties, "metrics.cpu") == {"type": "double"}
    assert find_field(properties, "host.name") == {"type": "keyword"}
    assert find_field(properties, "stats.cpu.user") == {"type": "long"}
    assert find_field(properties, "metrics") is None


def test_literal_dotted_names_as_cursor_and_array_fields(connector):
    connector._properties["lcc_metrics"] = {
        "metrics.cpu": {"type": "double"},
        "tags.list": {"type": "keyword"},
        "items": {"type": "nested", "properties": {"a.b": {"type": "long"}}},
    }
    metadata = connector.read_table_metadata("lcc_metrics", {"cursor_field": "metrics.cpu"})
    assert metadata["cursor_field"] == "metrics.cpu"
    schema = connector.get_table_schema("lcc_metrics", {"array_fields": "tags.list"})
    assert schema["tags.list"].dataType == ArrayType(StringType(), True)
    with pytest.raises(ValueError, match="inside a nested field"):
        connector.read_table_metadata("lcc_metrics", {"cursor_field": "items.a.b"})


@pytest.mark.parametrize(
    "options, message",
    [
        ({"cursor_field": "title"}, "has type 'text'"),
        ({"cursor_field": "items.qty"}, "inside a nested field"),
        ({"cursor_field": "status", "array_fields": "status"}, "listed in array_fields"),
    ],
)
def test_unusable_cursor_field_messages_name_the_cause(connector, options, message):
    with pytest.raises(ValueError, match=message):
        connector.read_table_metadata("lcc_orders", options)
