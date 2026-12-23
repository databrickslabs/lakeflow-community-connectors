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
import logging
import random
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

import pytest
import requests
from urllib3 import HTTPResponse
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
    MAX_RETRY_AFTER_SECONDS,
    auth_hint,
    build_auth,
)
from databricks.labs.community_connector.sparkpds.lakeflow_datasource import (
    TABLE_NAME,
    LakeflowStreamReader,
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


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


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


def _read_until_stable(
    connector, table: str, options: dict, offset: dict | None = None, fresh: bool = False
) -> tuple[list[list[dict]], dict]:
    """Call read_table like the framework does until the offset stops moving.

    Returns the batches and the final offset. With ``fresh``, every call gets
    a new connector instance (the worst case for state kept on the instance).
    """
    batches, offset = [], dict(offset or {})
    for _ in range(100):
        reader = ElasticsearchLakeflowConnect(_CONFIG) if fresh else connector
        records, new_offset = reader.read_table(table, offset, options)
        records = list(records)
        if new_offset == offset:
            assert not records, "a call that returns the same offset must return no records"
            return batches, offset
        batches.append(records)
        offset = new_offset
    raise AssertionError(f"read of {table} did not terminate")


def _walk(connector, table: str, options: dict) -> list[list[dict]]:
    return _read_until_stable(connector, table, options)[0]


def _ids(batches: list[list[dict]]) -> list[str]:
    return [r["_id"] for b in batches for r in b]


def _iso(epoch_millis: int) -> str:
    return datetime.fromtimestamp(epoch_millis / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _spy_searches(connector) -> list[tuple[str, dict, dict]]:
    """Record ``(path, params, body)`` of every search the connector sends."""
    searches: list[tuple[str, dict, dict]] = []
    post = connector._client.post  # pylint: disable=protected-access

    def spy(path, body=None, params=None):
        if path.endswith("_search"):
            searches.append((path, params or {}, body or {}))
        return post(path, body=body, params=params)

    connector._client.post = spy  # pylint: disable=protected-access
    return searches


def _read_batches(connector, table: str, options: dict, count: int) -> tuple[list, list]:
    """``count`` micro-batches from the start: their ``_id`` lists and the offsets between them."""
    offsets, batches = [{}], []
    for _ in range(count):
        records, end = connector.read_table(table, offsets[-1], options)
        batches.append([r["_id"] for r in records])
        offsets.append(end)
    return batches, offsets


def _stream_reader(table: str, options: dict) -> LakeflowStreamReader:
    fresh = ElasticsearchLakeflowConnect(_CONFIG)
    return LakeflowStreamReader(
        {TABLE_NAME: table, **options}, fresh.get_table_schema(table, options), fresh
    )


def _epoch_nanos(text: str) -> int:
    whole, _, frac = text.rstrip("Z").partition(".")
    seconds = int(datetime.fromisoformat(whole).replace(tzinfo=timezone.utc).timestamp())
    return seconds * 10**9 + int(frac.ljust(9, "0"))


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


def test_missing_default_cursor_message_names_the_reason(connector):
    with pytest.raises(ValueError) as err:
        connector.read_table_metadata("lcc_catalog", {"ingestion_type": "cdc"})
    assert "'@timestamp' is not mapped" in str(err.value)
    assert "cursor_field" in str(err.value)
    with pytest.raises(ValueError, match="listed in array_fields"):
        connector.read_table_metadata(
            "lcc_orders", {"ingestion_type": "cdc", "array_fields": "updated_at"}
        )


def test_mapped_field_that_clashes_with_an_added_column_fails_clearly(connector):
    properties = connector._index_properties("lcc_orders")  # pylint: disable=protected-access
    properties["_ID"] = {"type": "keyword"}
    with pytest.raises(ValueError, match="'_ID' and '_id' differ only in case"):
        connector.get_table_schema("lcc_orders", {})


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


def test_offset_past_init_time_returns_same_offset(connector, caplog):
    future = {"cursor": connector._init_time_ms + 1}  # pylint: disable=protected-access
    with caplog.at_level(logging.INFO):
        records, offset = connector.read_table("lcc_orders", future, {})
    assert list(records) == [] and offset == future
    assert "No new documents in 'lcc_orders'" in caplog.text


def test_object_path_cursor_is_copied_to_a_top_level_column(connector):
    options = {"cursor_field": "customer.name", "max_records_per_batch": "10"}
    metadata = connector.read_table_metadata("lcc_orders", options)
    assert metadata["cursor_field"] == "_cursor"
    schema = connector.get_table_schema("lcc_orders", options)
    assert schema.fieldNames()[-3:] == ["_cursor", "_index", "_id"]
    assert schema["_cursor"].dataType == StringType()
    assert "_cursor" not in connector.get_table_schema("lcc_orders", {}).fieldNames()
    records, offset = connector.read_table("lcc_orders", {}, options)
    records = list(records)
    assert records and all(r["_cursor"] == r["customer"]["name"] for r in records)
    assert offset["cursor_field"] == "customer.name"  # the offset keeps the source field
    for record in records:
        parse_value(record, schema)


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
        batches, offset = _read_until_stable(connector, "lcc_metrics", options, offset)
        ids = first_ids + _ids(batches)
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


def test_literal_dotted_names_as_cursor_and_array_fields(connector):
    connector._properties["lcc_metrics"] = {
        "metrics.cpu": {"type": "double"},
        "tags.list": {"type": "keyword"},
        "items": {"type": "nested", "properties": {"a.b": {"type": "long"}}},
    }
    metadata = connector.read_table_metadata("lcc_metrics", {"cursor_field": "metrics.cpu"})
    assert metadata["cursor_field"] == "_cursor"  # col("metrics.cpu") would be a struct path
    schema = connector.get_table_schema("lcc_metrics", {"cursor_field": "metrics.cpu"})
    assert schema["_cursor"].dataType == DoubleType()
    schema = connector.get_table_schema("lcc_metrics", {"array_fields": "tags.list"})
    assert schema["tags.list"].dataType == ArrayType(StringType(), True)
    with pytest.raises(ValueError, match="inside a nested field"):
        connector.read_table_metadata("lcc_metrics", {"cursor_field": "items.a.b"})


def test_documents_without_the_cursor_field_are_skipped_by_incremental_reads():
    sim = Simulator(
        mode=MODE_SIMULATE, spec_path=_SPEC_DIR / "endpoints.yaml", corpus_dir=_CORPUS_DIR
    )
    with sim:
        docs = list(sim.corpus.get("lcc_orders")) + [
            {"_id": "no-cursor", "_source": {"status": "open"}}
        ]
        sim.corpus.tables["lcc_orders"] = docs
        connector = ElasticsearchLakeflowConnect(_CONFIG)
        batches = _walk(connector, "lcc_orders", {"max_records_per_batch": "50"})
        ids = {r["_id"] for b in batches for r in b}
        assert "no-cursor" not in ids and len(ids) == len(docs) - 1
        records, _ = connector.read_table("lcc_orders", {}, {"ingestion_type": "snapshot"})
        assert "no-cursor" in {r["_id"] for r in records}


@pytest.mark.parametrize(
    "table, options, field, numeric_type",
    [
        ("lcc_orders", {}, "updated_at", "date"),
        ("lcc-events", {"ingestion_type": "append"}, "@timestamp", "date_nanos"),
        ("lcc_metrics", {"cursor_field": "seq"}, "seq", "long"),
        ("lcc_orders", {"cursor_field": "status"}, "status", None),
    ],
)
def test_cursor_sorts_tolerate_indices_that_map_the_field_differently(
    connector, table, options, field, numeric_type
):
    searches = _spy_searches(connector)
    records, _ = connector.read_table(table, {}, options)
    list(records)
    clauses = [body["sort"][0][field] for _, _, body in searches if "sort" in body]
    mapped_type = connector._field_type(table, field)  # pylint: disable=protected-access
    assert clauses and all(c["unmapped_type"] == mapped_type for c in clauses)
    assert all(c.get("numeric_type") == numeric_type for c in clauses)


def test_offsets_carry_the_cursor_type(connector):
    _, offset = connector.read_table("lcc_orders", {}, {"max_records_per_batch": "5"})
    assert offset["cursor_type"] == "date"
    _, offset = connector.read_table("lcc-events", {}, {"ingestion_type": "append"})
    assert offset["cursor_type"] == "date_nanos"


def test_millis_cursor_is_rescaled_when_the_cursor_becomes_date_nanos(connector):
    # As after a data stream rollover to a backing index that maps @timestamp
    # as date_nanos: the stored cursor is epoch millis, the sort is now nanos.
    options = {"ingestion_type": "append", "max_records_per_batch": "1000"}
    docs = _corpus(_backing_index("lcc-events"))
    nanos = sorted(_epoch_nanos(d["_source"]["@timestamp"]) for d in docs)
    millis = nanos[len(nanos) // 2] // 10**6
    stored = {"cursor": millis, "cursor_field": "@timestamp", "cursor_type": "date"}
    records, offset = connector.read_table("lcc-events", stored, options)
    expected = {d["_id"] for d in docs if _epoch_nanos(d["_source"]["@timestamp"]) > millis * 10**6}
    assert 0 < len(expected) < len(docs)
    assert {r["_id"] for r in records} == expected
    assert offset["cursor_type"] == "date_nanos" and offset["cursor"] == nanos[-1]


def test_nanos_cursor_on_a_date_field_asks_for_a_full_refresh(connector):
    stored = {"cursor": 10**18, "cursor_field": "updated_at", "cursor_type": "date_nanos"}
    with pytest.raises(ValueError, match="full refresh"):
        connector.read_table("lcc_orders", stored, {})


# --------------------------------------------------------------------------- #
# Lookback window
# --------------------------------------------------------------------------- #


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
        stored = {"cursor": final_offset["cursor"]}
        records, offset = next_run.read_table("lcc_orders", stored, {})
        reread = list(records)
        assert reread and all(r["updated_at"] == last["updated_at"] for r in reread)
        assert offset["cursor"] == stored["cursor"] and offset != stored
        records, again = next_run.read_table("lcc_orders", offset, {})
        assert list(records) == [] and again == offset

        # A new instance, so that only the option can turn the re-read off.
        records, offset = ElasticsearchLakeflowConnect(_CONFIG).read_table(
            "lcc_orders", stored, {"lookback_seconds": "0"}
        )
        assert list(records) == [] and offset == stored

        # The update after that: the cursor didn't move, so the window isn't re-read
        # (an unchanged offset can't carry records).
        after = ElasticsearchLakeflowConnect(_CONFIG)
        records, same = after.read_table("lcc_orders", again, {})
        assert list(records) == [] and same == again


@pytest.mark.parametrize("fresh_instance", [True, False])
def test_lookback_window_is_paged_and_terminates(connector, fresh_instance):
    _, final_offset = connector.read_table("lcc_orders", {}, {"max_records_per_batch": "1000"})
    options = {"lookback_seconds": "180", "max_records_per_batch": "7"}
    batches, offset = _read_until_stable(
        ElasticsearchLakeflowConnect(_CONFIG), "lcc_orders", options,
        {"cursor": final_offset["cursor"]}, fresh=fresh_instance,
    )
    # window (cursor - 180 s, cursor] holds three groups of 7 documents
    assert [len(b) for b in batches] == [7, 7, 7]
    assert len(set(_ids(batches))) == 21
    assert offset["cursor"] == final_offset["cursor"] and "window_pos" not in offset
    # only an instance that read the whole window itself clears window_from
    assert ("window_from" in offset) is fresh_instance


def test_cdc_lookback_on_a_date_nanos_cursor(connector):
    options = {"ingestion_type": "cdc", "max_records_per_batch": "1000"}
    _, final = connector.read_table("lcc-events", {}, options)
    window = 2 * 10**9  # lookback_seconds=2 in date_nanos sort units
    records, offset = ElasticsearchLakeflowConnect(_CONFIG).read_table(
        "lcc-events", final, {**options, "lookback_seconds": "2"}
    )
    docs = _corpus(_backing_index("lcc-events"))
    expected = {
        d["_id"] for d in docs if _epoch_nanos(d["_source"]["@timestamp"]) > final["cursor"] - window
    }
    assert 1 < len(expected) < len(docs)
    assert {r["_id"] for r in records} == expected
    assert offset["lookback_for"] == final["cursor"] == offset["cursor"]


def test_late_document_in_an_already_read_window_is_read_once_the_cursor_moves():
    # Update 2 finds nothing new and ends at {cursor: C, lookback_for: C}. A
    # document X at C - 30 s becomes searchable late; Y arrives at C + 40 s.
    # The update that reads Y must re-read the window of C and pick X up too.
    sim = Simulator(
        mode=MODE_SIMULATE, spec_path=_SPEC_DIR / "endpoints.yaml", corpus_dir=_CORPUS_DIR
    )
    options = {"max_records_per_batch": "1000", "lookback_seconds": "60"}

    def update(offset: dict) -> tuple[set[str], dict]:
        # one pipeline update: a new instance read until the offset stops moving
        batches, offset = _read_until_stable(
            ElasticsearchLakeflowConnect(_CONFIG), "lcc_orders", options, offset
        )
        return set(_ids(batches)), offset

    def add(doc_id: str, updated_at: str) -> None:
        doc = {"_id": doc_id, "_source": {"status": "open", "updated_at": updated_at}}
        sim.corpus.tables["lcc_orders"] = list(sim.corpus.get("lcc_orders")) + [doc]

    with sim:
        _, first = update({})
        reread, second = update(first)
        assert reread and second["lookback_for"] == second["cursor"] == first["cursor"]
        assert update(second) == (set(), second)  # nothing new: nothing read

        add("late-x", "2026-11-01T00:04:30Z")  # C - 30 s
        # X alone can't move the offset, so it waits for the next new document
        assert update(second) == (set(), second)
        add("new-y", "2026-11-01T00:05:40Z")  # C + 40 s
        ids, third = update(second)
        assert {"late-x", "new-y"} <= ids and third["cursor"] > second["cursor"]


def test_window_that_fills_the_batch_exactly_still_moves_the_offset():
    # The window (C - 180 s, C] holds 21 documents plus the late X: with a limit
    # of 22, the batch stops at C right before Y. The offset must still change,
    # or the re-read records (X among them) would be dropped.
    sim = Simulator(
        mode=MODE_SIMULATE, spec_path=_SPEC_DIR / "endpoints.yaml", corpus_dir=_CORPUS_DIR
    )
    with sim:
        _, final = ElasticsearchLakeflowConnect(_CONFIG).read_table(
            "lcc_orders", {}, {"max_records_per_batch": "1000"}
        )
        window_read = {**final, "lookback_for": final["cursor"]}
        late = {"_id": "late-x", "_source": {"updated_at": "2026-11-01T00:04:30Z"}}
        new = {"_id": "new-y", "_source": {"updated_at": "2026-11-01T00:05:40Z"}}
        sim.corpus.tables["lcc_orders"] = list(sim.corpus.get("lcc_orders")) + [late, new]
        connector = ElasticsearchLakeflowConnect(_CONFIG)
        options = {"lookback_seconds": "180", "max_records_per_batch": "22"}
        records, offset = connector.read_table("lcc_orders", window_read, options)
        records = list(records)
        assert len(records) == 22 and "late-x" in {r["_id"] for r in records}
        assert offset["window_pos"] == final["cursor"]
        records, _ = connector.read_table("lcc_orders", offset, options)
        assert [r["_id"] for r in records] == ["new-y"]


def test_update_that_stops_inside_the_window_leaves_the_window_owed():
    # Update 1 stops after the first batch of its window. X then becomes
    # searchable in the part update 1 had read, and Y arrives later. Update 2
    # continues the window from window_pos and moves the cursor to Y; update 3
    # must still re-read from the start of the unfinished window and read X.
    sim = Simulator(
        mode=MODE_SIMULATE, spec_path=_SPEC_DIR / "endpoints.yaml", corpus_dir=_CORPUS_DIR
    )
    options = {"lookback_seconds": "180", "max_records_per_batch": "7"}

    def add(doc_id: str, epoch_millis: int) -> None:
        doc = {"_id": doc_id, "_source": {"updated_at": _iso(epoch_millis)}}
        sim.corpus.tables["lcc_orders"] = list(sim.corpus.get("lcc_orders")) + [doc]

    def update(offset: dict) -> tuple[list[str], dict]:
        batches, offset = _read_until_stable(
            ElasticsearchLakeflowConnect(_CONFIG), "lcc_orders", options, offset
        )
        return _ids(batches), offset

    with sim:
        _, final = ElasticsearchLakeflowConnect(_CONFIG).read_table(
            "lcc_orders", {}, {"max_records_per_batch": "1000"}
        )
        c = final["cursor"]
        records, stopped = ElasticsearchLakeflowConnect(_CONFIG).read_table(
            "lcc_orders", final, options
        )
        assert len(list(records)) == 7
        assert stopped["window_from"] == c - 180_000 < c - 149_000 <= stopped["window_pos"] < c
        add("late-x", c - 149_000)
        add("new-y", c + 600_000)

        ids, second = update(stopped)
        assert "new-y" in ids and "late-x" not in ids
        assert second["cursor"] == c + 600_000 and second["window_from"] == c - 180_000
        ids, third = update(second)
        assert "late-x" in ids and "window_from" not in third


def test_window_owed_by_an_update_that_stopped_twice_is_kept():
    # As above, but the update that re-reads the owed range stops inside it
    # too, and a second late document lands in its already-read part.
    sim = Simulator(
        mode=MODE_SIMULATE, spec_path=_SPEC_DIR / "endpoints.yaml", corpus_dir=_CORPUS_DIR
    )
    options = {"lookback_seconds": "180", "max_records_per_batch": "7"}

    def add(doc_id: str, epoch_millis: int) -> None:
        doc = {"_id": doc_id, "_source": {"updated_at": _iso(epoch_millis)}}
        sim.corpus.tables["lcc_orders"] = list(sim.corpus.get("lcc_orders")) + [doc]

    def stop_after_one_batch(offset: dict) -> dict:
        records, offset = ElasticsearchLakeflowConnect(_CONFIG).read_table(
            "lcc_orders", offset, options
        )
        assert len(list(records)) == 7 and "window_pos" in offset
        return offset

    def update(offset: dict) -> tuple[list[str], dict]:
        batches, offset = _read_until_stable(
            ElasticsearchLakeflowConnect(_CONFIG), "lcc_orders", options, offset
        )
        return _ids(batches), offset

    with sim:
        _, final = ElasticsearchLakeflowConnect(_CONFIG).read_table(
            "lcc_orders", {}, {"max_records_per_batch": "1000"}
        )
        c = final["cursor"]
        first = stop_after_one_batch(final)
        add("new-y", c + 600_000)
        _, second = update(first)
        assert second["window_from"] == c - 180_000

        third = stop_after_one_batch(second)  # re-reads from c - 180 s, stops again
        assert third["window_from"] == c - 180_000 < c - 170_000 <= third["window_pos"]
        add("late-x2", c - 170_000)
        add("new-z", c + 900_000)
        ids, fourth = update(third)
        assert "late-x2" not in ids and fourth["window_from"] == c - 180_000
        ids, fifth = update(fourth)
        assert "late-x2" in ids and "window_from" not in fifth


def test_window_reread_that_cannot_move_the_offset_is_dropped_and_logged(
    connector, monkeypatch, caplog
):
    _, final = connector.read_table("lcc_orders", {}, {"max_records_per_batch": "1000"})
    window_read = {**final, "lookback_for": final["cursor"]}
    reader = ElasticsearchLakeflowConnect(_CONFIG)
    # a newer document that is gone by the time the batch runs
    monkeypatch.setattr(reader, "_has_documents_after", lambda *args: True)
    with caplog.at_level(logging.INFO):
        records, offset = reader.read_table("lcc_orders", window_read, {"lookback_seconds": "180"})
    assert list(records) == [] and offset == window_read
    assert "Dropping 21 re-read documents of 'lcc_orders'" in caplog.text


@pytest.mark.parametrize("seed", range(40))
def test_updates_that_stop_part_way_lose_no_late_document(seed):
    # Random updates on one index. Each step adds new documents and late ones
    # (inside lookback_seconds of the stored cursor), then runs an update that
    # may stop after a few reads. After a final newer document and complete
    # updates, every document must have been read.
    rng = random.Random(seed)
    lookback_ms = 180_000
    options = {"lookback_seconds": "180", "max_records_per_batch": str(rng.randint(2, 9))}
    sim = Simulator(
        mode=MODE_SIMULATE, spec_path=_SPEC_DIR / "endpoints.yaml", corpus_dir=_CORPUS_DIR
    )
    with sim:
        docs: list[dict] = []
        seen: set[str] = set()
        state = {"offset": {}, "newest": 1_793_491_200_000}  # 2026-11-01T00:00:00Z

        def add(epoch_millis: int) -> None:
            docs.append({"_id": f"d{len(docs)}", "_source": {"updated_at": _iso(epoch_millis)}})
            sim.corpus.tables["lcc_orders"] = list(docs)

        def update(max_reads: int | None) -> None:
            connector, offset = ElasticsearchLakeflowConnect(_CONFIG), state["offset"]
            for reads in range(500):
                if max_reads is not None and reads >= max_reads:
                    break  # the update stops here
                records, new_offset = connector.read_table("lcc_orders", offset, options)
                records = list(records)
                if new_offset == offset:
                    assert not records
                    break
                seen.update(r["_id"] for r in records)
                offset = new_offset
            state["offset"] = offset

        add(state["newest"])
        for _ in range(rng.randint(5, 20)):
            for _ in range(rng.randint(0, 5)):
                state["newest"] += rng.choice([0, 1000, 5000, 60_000]) // 1000 * 1000
                add(state["newest"])
            cursor = state["offset"].get("cursor")
            if cursor is not None:
                for _ in range(rng.randint(0, 3)):
                    add(cursor - rng.randint(1, lookback_ms // 1000 - 1) * 1000)
            update(rng.choice([None, None, 1, 2, 3]))
        add(state["newest"] + 3_600_000)
        for _ in range(3):
            update(None)
    assert {d["_id"] for d in docs} == seen


# --------------------------------------------------------------------------- #
# Restarts and replay
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "table, options",
    [
        ("lcc-events", {"ingestion_type": "append", "max_records_per_batch": "2"}),
        ("lcc_metrics", {"cursor_field": "seq", "max_records_per_batch": "6"}),
        ("lcc_orders", {"max_records_per_batch": "10", "lookback_seconds": "0"}),
    ],
)
def test_replayed_batch_with_a_new_instance_lands_on_the_logged_end(connector, table, options):
    batches, offsets = _read_batches(connector, table, options, 3)
    start, end = offsets[1], offsets[2]
    assert batches[1] and "run" not in end
    records, replay_end = ElasticsearchLakeflowConnect(_CONFIG).read_table(table, start, options)
    assert [r["_id"] for r in records] == batches[1] and replay_end == end
    # the framework's replay chains reads until one returns `end`: no extra rows
    rows = list(_stream_reader(table, options).readBetweenOffsets(start, end))
    assert [row["_id"] for row in rows] == batches[1]


def test_replayed_cdc_batch_with_lookback_still_covers_the_logged_batch(connector):
    # A new instance re-reads its lookback window on the first read, so the replay
    # can't land on the logged end; it may read past it (upserts, no duplicates)
    # but must not leave a gap.
    options = {"max_records_per_batch": "10"}
    batches, offsets = _read_batches(connector, "lcc_orders", options, 2)
    rows = list(_stream_reader("lcc_orders", options).readBetweenOffsets(offsets[1], offsets[2]))
    assert set(batches[1]) <= {row["_id"] for row in rows}


def test_replay_past_the_read_limit_is_logged(caplog):
    # Documents the limit in the README: a batch that ended at the read limit,
    # replayed by a new instance after more documents arrived, reads them too.
    options = {"cursor_field": "seq", "max_records_per_batch": "1000"}
    sim = Simulator(
        mode=MODE_SIMULATE, spec_path=_SPEC_DIR / "endpoints.yaml", corpus_dir=_CORPUS_DIR
    )
    with sim:
        records, end = ElasticsearchLakeflowConnect(_CONFIG).read_table("lcc_metrics", {}, options)
        assert len(list(records)) == len(_corpus("lcc_metrics"))  # ended at the read limit
        late = {"_id": "late-doc", "_source": {"seq": 10**6, "name": "late", "value": 1.0}}
        sim.corpus.tables["lcc_metrics"] = list(sim.corpus.get("lcc_metrics")) + [late]
        with caplog.at_level(logging.WARNING):
            rows = list(_stream_reader("lcc_metrics", options).readBetweenOffsets({}, end))
        assert "late-doc" in {row["_id"] for row in rows}
        assert "without landing on the logged end offset" in caplog.text


# --------------------------------------------------------------------------- #
# Search failures
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "table, options",
    [
        ("lcc_orders", {"ingestion_type": "cdc"}),  # PIT search
        ("lcc_orders", {"ingestion_type": "snapshot"}),  # PIT search, lazy
        ("lcc_metrics", {"cursor_field": "seq"}),  # read-limit search for a numeric cursor
    ],
)
def test_partial_shard_results_fail_the_read(table, options):
    sim = Simulator(
        mode=MODE_SIMULATE, spec_path=_SPEC_DIR / "endpoints.yaml", corpus_dir=_CORPUS_DIR
    )
    with sim:
        cluster = copy.deepcopy(sim.corpus.get("_cluster"))
        entry = next(e for e in cluster["indices"] if e["name"] == table)
        entry["sim_shard_failures"] = [
            {"shard": 1, "index": table, "reason": {"type": "node_left", "reason": "node left"}}
        ]
        sim.corpus.tables["_cluster"] = cluster

        connector = ElasticsearchLakeflowConnect(_CONFIG)
        searches = _spy_searches(connector)
        with pytest.raises(RuntimeError, match="failed on 1 of 2 shards: node left"):
            records, _ = connector.read_table(table, {}, options)
            list(records)  # snapshots read lazily
        assert searches and all(
            params.get("allow_partial_search_results") == "false" for _, params, _ in searches
        )


@pytest.mark.parametrize(
    "table, options",
    [
        ("lcc_orders", {"ingestion_type": "snapshot"}),
        ("lcc_orders", {}),
        ("lcc_metrics", {"cursor_field": "seq"}),  # read-limit search
    ],
)
def test_search_response_without_hits_fails_instead_of_reading_nothing(table, options):
    with Simulator(
        mode=MODE_SIMULATE, spec_path=_SPEC_DIR / "endpoints.yaml", corpus_dir=_CORPUS_DIR
    ):
        connector = ElasticsearchLakeflowConnect(_CONFIG)
        post = connector._client.post  # pylint: disable=protected-access

        def no_hits(path, body=None, params=None):
            resp = post(path, body=body, params=params)
            return {k: v for k, v in resp.items() if k != "hits"} if path.endswith("_search") else resp

        connector._client.post = no_hits  # pylint: disable=protected-access
        with pytest.raises(RuntimeError, match="no 'hits.hits' list"):
            records, _ = connector.read_table(table, {}, options)
            list(records)  # snapshots read lazily


@pytest.mark.parametrize("failure", ["shard_failure", "no_hits"])
def test_newer_document_check_fails_like_every_other_search(failure):
    sim = Simulator(
        mode=MODE_SIMULATE, spec_path=_SPEC_DIR / "endpoints.yaml", corpus_dir=_CORPUS_DIR
    )
    with sim:
        _, final = ElasticsearchLakeflowConnect(_CONFIG).read_table(
            "lcc_orders", {}, {"max_records_per_batch": "1000"}
        )
        window_read = {**final, "lookback_for": final["cursor"]}
        connector = ElasticsearchLakeflowConnect(_CONFIG)
        if failure == "shard_failure":
            cluster = copy.deepcopy(sim.corpus.get("_cluster"))
            entry = next(e for e in cluster["indices"] if e["name"] == "lcc_orders")
            entry["sim_shard_failures"] = [
                {"shard": 1, "index": "lcc_orders", "reason": {"type": "x", "reason": "node left"}}
            ]
            sim.corpus.tables["_cluster"] = cluster
            expected = "failed on 1 of 2 shards"
        else:
            post = connector._client.post  # pylint: disable=protected-access

            def no_hits(path, body=None, params=None):
                resp = post(path, body=body, params=params)
                return {k: v for k, v in resp.items() if k != "hits"} if "search_after" in (
                    body or {}
                ) else resp

            connector._client.post = no_hits  # pylint: disable=protected-access
            expected = "no 'hits.hits' list"
        searches = _spy_searches(connector)
        with pytest.raises(RuntimeError, match=expected):
            connector.read_table("lcc_orders", window_read, {"lookback_seconds": "60"})
        path, params, body = searches[-1]
        assert path == "/lcc_orders/_search" and body["search_after"] == [final["cursor"]]
        assert params == {"allow_partial_search_results": "false"}
        assert body["query"] == {"exists": {"field": "updated_at"}}


# --------------------------------------------------------------------------- #
# Aliases and data streams
# --------------------------------------------------------------------------- #


def test_snapshot_via_alias_returns_all_documents_and_parses(connector):
    schema = connector.get_table_schema("lcc_catalog_alias", {})
    records, offset = connector.read_table("lcc_catalog_alias", {}, {"page_size": "3"})
    records = list(records)
    assert offset == {}
    assert len(records) == len(_corpus("lcc_catalog"))
    for record in records:
        parse_value(record, schema)


def test_alias_mappings_are_merged_and_conflicts_raise():
    response = {
        "a": {"mappings": {"properties": {"x": {"type": "long"}, "o": {"properties": {"p": {"type": "keyword"}}}}}},
        "b": {"mappings": {"properties": {"y": {"type": "keyword"}, "o": {"properties": {"q": {"type": "long"}}}}}},
    }
    merged = properties_from_mapping_response("alias", response)
    assert set(merged) == {"x", "y", "o"} and set(merged["o"]["properties"]) == {"p", "q"}
    with pytest.raises(ValueError):
        merge_properties({"x": {"type": "long"}}, {"x": {"type": "keyword"}})


@pytest.mark.parametrize(
    "left, right, widened",
    [
        ("integer", "long", "long"),
        ("byte", "short", "long"),
        ("long", "float", "double"),
        ("scaled_float", "half_float", "double"),
        ("date", "date_nanos", "date_nanos"),
    ],
)
def test_backing_index_types_widen_within_a_family(left, right, widened):
    merged = merge_properties({"x": {"type": left}}, {"x": {"type": right}})
    assert merged["x"]["type"] == widened
    assert merge_properties({"x": {"type": right}}, {"x": {"type": left}})["x"]["type"] == widened


@pytest.mark.parametrize(
    "left, right", [("long", "unsigned_long"), ("keyword", "text"), ("date", "long")]
)
def test_backing_index_types_outside_a_family_raise(left, right):
    with pytest.raises(ValueError, match="mapped as"):
        merge_properties({"x": {"type": left}}, {"x": {"type": right}})


def test_widened_date_keeps_the_formats_of_both_indices():
    merged = merge_properties(
        {"t": {"type": "date", "format": "epoch_millis"}},
        {"t": {"type": "date_nanos", "format": "strict_date_optional_time_nanos"}},
    )
    assert merged["t"] == {
        "type": "date_nanos",
        "format": "epoch_millis||strict_date_optional_time_nanos",
    }
    assert normalize_date(1700000000000, merged["t"]) == "2023-11-14T22:13:20+00:00"
    assert normalize_date("2023-11-14T22:13:20Z", merged["t"]) == "2023-11-14T22:13:20.000000+00:00"


def test_records_carry_index_for_alias_primary_key_override(connector):
    schema = connector.get_table_schema("lcc_catalog_alias", {})
    assert schema.fieldNames()[-2:] == ["_index", "_id"]
    assert not schema["_index"].nullable
    records, _ = connector.read_table("lcc_catalog_alias", {}, {})
    assert {r["_index"] for r in records} == {"lcc_catalog"}


def test_alias_over_indices_with_shared_ids_and_a_widened_cursor():
    sim = Simulator(
        mode=MODE_SIMULATE, spec_path=_SPEC_DIR / "endpoints.yaml", corpus_dir=_CORPUS_DIR
    )
    with sim:
        cluster = copy.deepcopy(sim.corpus.get("_cluster"))
        metrics = next(e for e in cluster["indices"] if e["name"] == "lcc_metrics")
        older = copy.deepcopy(metrics)
        older["name"] = "lcc_metrics_2025"
        older["mappings"]["properties"]["seq"] = {"type": "integer"}
        older["mappings"]["properties"]["value"] = {"type": "float"}
        cluster["indices"].append(older)
        cluster["aliases"].append(
            {"name": "lcc_metrics_all", "indices": ["lcc_metrics_2025", "lcc_metrics"]}
        )
        sim.corpus.tables["_cluster"] = cluster
        sim.corpus.tables["lcc_metrics_2025"] = copy.deepcopy(list(sim.corpus.get("lcc_metrics")))

        connector = ElasticsearchLakeflowConnect(_CONFIG)
        options = {"cursor_field": "seq", "max_records_per_batch": "5"}
        schema = connector.get_table_schema("lcc_metrics_all", options)
        assert schema["seq"].dataType == LongType() and schema["value"].dataType == DoubleType()

        batches = _walk(connector, "lcc_metrics_all", options)
        rows = [r for b in batches for r in b]
        docs = _corpus("lcc_metrics")
        # every document of both indices exactly once ...
        assert len(rows) == len({(r["_index"], r["_id"]) for r in rows}) == 2 * len(docs)
        # ... while their _id values collide, which the ["_index", "_id"] key override covers
        assert len({r["_id"] for r in rows}) == len(docs)
        for row in rows:
            parse_value(row, schema)


# --------------------------------------------------------------------------- #
# Table option validation
# --------------------------------------------------------------------------- #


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


def test_cursor_inside_an_array_field_is_rejected(connector):
    with pytest.raises(ValueError, match="array_fields"):
        connector.read_table_metadata(
            "lcc_orders", {"cursor_field": "customer.name", "array_fields": "customer"}
        )


@pytest.mark.parametrize("table", ["lcc_catalog", "lcc_orders"])
def test_page_size_above_the_search_window_is_rejected(connector, table):
    with pytest.raises(ValueError, match="'page_size' must be at most 10000"):
        connector.read_table(table, {}, {"page_size": "20000"})


@pytest.mark.parametrize("value", ["soon", "-5m", "0s", "5 m", "1y"])
def test_invalid_pit_keep_alive_is_rejected(connector, value):
    with pytest.raises(ValueError, match="'pit_keep_alive' must be a positive Elasticsearch time"):
        records, _ = connector.read_table("lcc_orders", {}, {"pit_keep_alive": value})
        list(records)


@pytest.mark.parametrize("value", ["30s", "500ms", "2h", "1d", "10micros"])
def test_valid_pit_keep_alive_values_are_accepted(connector, value):
    searches = _spy_searches(connector)
    records, _ = connector.read_table("lcc_catalog", {}, {"pit_keep_alive": value})
    assert list(records)
    assert all(body["pit"]["keep_alive"] == value for _, _, body in searches if "pit" in body)


# --------------------------------------------------------------------------- #
# Mapping to schema
# --------------------------------------------------------------------------- #


def test_every_record_parses_against_its_schema(connector):
    for table in connector.list_tables():
        schema = connector.get_table_schema(table, {})
        options = {"cursor_field": "seq"} if table == "lcc_metrics" else {}
        records, _ = connector.read_table(table, {}, options)
        for record in records:
            parse_value(record, schema)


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
        ({"type": "token_count", "analyzer": "standard"}, StringType()),  # _source is the text
    ],
)
def test_field_to_spark_type(field, expected):
    assert field_to_spark_type(field) == expected


def test_object_and_nested_become_struct_and_array_of_struct():
    obj = field_to_spark_type({"properties": {"a": {"type": "long"}}})
    nested = field_to_spark_type({"type": "nested", "properties": {"a": {"type": "long"}}})
    assert isinstance(obj, StructType)
    assert isinstance(nested, ArrayType) and isinstance(nested.elementType, StructType)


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


def test_field_names_that_differ_only_in_case_fail_clearly():
    with pytest.raises(ValueError, match="'Host' and 'host' differ only in case"):
        properties_to_struct({"Host": {"type": "keyword"}, "host": {"type": "keyword"}})
    with pytest.raises(ValueError, match="'event.ID' and 'event.id'"):
        properties_to_struct(
            {"event": {"properties": {"ID": {"type": "keyword"}, "id": {"type": "long"}}}}
        )


# --------------------------------------------------------------------------- #
# _source normalization
# --------------------------------------------------------------------------- #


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
    # float(10**400) raises OverflowError, not ValueError
    assert normalize_document({"f": 10**400, "n": 10**400}, properties) == {"f": None, "n": None}
    # outside the 64-bit range of a long column
    for big in (1e20, -(2**63) - 1, 2**63, "100000000000000000000"):
        assert normalize_document({"n": big}, properties) == {"n": None}
    assert normalize_document({"n": 2**63 - 1}, properties) == {"n": 2**63 - 1}
    assert normalize_document({"n": -(2**63)}, properties) == {"n": -(2**63)}
    coerced = normalize_document({"n": " 42 ", "f": "1.5", "u": "18446744073709551615", "b": "false"},
                                 properties)
    assert coerced == {"n": 42, "f": 1.5, "u": 2**64 - 1, "b": False}


@pytest.mark.parametrize("value", ["2024-13-45", "2024-02-30T10:00:00Z", "2024-01-01T25:00:00Z"])
def test_out_of_range_iso_dates_become_null(value):
    assert normalize_date(value, {"type": "date"}) is None
    assert normalize_document({"t": value}, {"t": {"type": "date"}}) == {"t": None}


def test_token_count_keeps_the_source_text():
    properties = {"words": {"type": "token_count", "analyzer": "standard"}}
    assert normalize_document({"words": "three short words"}, properties) == {
        "words": "three short words"
    }


def test_arrays_skip_null_and_empty_values_like_elasticsearch():
    date = {"type": "date"}
    properties = {"d": date, "n": {"type": "long"}, "o": {"properties": {"a": {"type": "long"}}}}
    doc = normalize_document(
        {"d": [None, "2024-01-01T00:00:00Z"], "n": [[], 5], "o": [{}, {"a": 1}]}, properties
    )
    assert doc == {"d": normalize_date("2024-01-01T00:00:00Z", date), "n": 5, "o": {"a": 1}}


def test_json_strings_keep_non_ascii_text():
    properties = {"k": {"type": "keyword"}, "f": {"type": "flattened"}}
    doc = normalize_document({"k": ["café", "x"], "f": {"name": "Zürich"}}, properties)
    assert doc == {"k": '["café","x"]', "f": '{"name":"Zürich"}'}


@pytest.mark.parametrize("value", ["9999-12-31T23:59:59-05:00", "0001-01-01T00:30:00+01:00"])
def test_dates_that_leave_years_1_to_9999_in_utc_become_null(value):
    assert normalize_date(value, {"type": "date"}) is None


def test_geo_points_out_of_range_become_null():
    properties = {"g": {"type": "geo_point"}}
    for value in ({"lat": 95, "lon": 10}, [200, 10], "91,0"):
        assert normalize_document({"g": value}, properties) == {"g": None}
    assert normalize_document({"g": [180, -90]}, properties) == {"g": {"lat": -90.0, "lon": 180.0}}


def test_digit_separators_are_not_numbers():
    properties = {"n": {"type": "long"}, "f": {"type": "double"}}
    assert normalize_document({"n": "1_000", "f": "1_0.5"}, properties) == {"n": None, "f": None}


# --------------------------------------------------------------------------- #
# HTTP client and authentication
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
    assert all(a.max_retries.total == a.max_retries.status == 5 for a in adapters)
    assert all(a.max_retries.backoff_factor == 2 for a in adapters)
    long_wait = HTTPResponse(status=429, headers={"Retry-After": "3600"})
    short_wait = HTTPResponse(status=429, headers={"Retry-After": "2"})
    for retry in (a.max_retries for a in adapters):
        assert "POST" in retry.allowed_methods  # searches are POSTs
        assert {429, 503} <= set(retry.status_forcelist)
        assert retry.get_retry_after(long_wait) == MAX_RETRY_AFTER_SECONDS
        assert retry.get_retry_after(short_wait) == 2
        # the cap survives urllib3 copying the Retry object between attempts
        assert retry.increment("POST", "/x").get_retry_after(long_wait) == MAX_RETRY_AFTER_SECONDS


def test_auth_errors_name_the_credential_options():
    assert "'api_key'" in auth_hint(401, build_auth({"api_key": "k"}))
    hint = auth_hint(403, build_auth({"username": "u", "password": "p"}))
    assert "'username' and 'password'" in hint and "view_index_metadata" in hint
    assert auth_hint(404, build_auth({"token": "t"})) == ""


@pytest.mark.parametrize(
    "status, error, reason, hint",
    [
        (401, "security_exception", "unable to authenticate", "check 'api_key'"),
        (404, "index_not_found_exception", "no such index [x]", None),
    ],
)
def test_http_errors_from_request_name_the_cause(monkeypatch, status, error, reason, hint):
    client = ElasticsearchLakeflowConnect(_CONFIG)._client  # pylint: disable=protected-access
    calls = []

    def fake_request(method, url, **kwargs):
        calls.append(kwargs)
        resp = requests.Response()
        resp.status_code = status
        resp.url = url
        resp._content = json.dumps(  # pylint: disable=protected-access
            {"error": {"type": error, "reason": reason}, "status": status}
        ).encode()
        return resp

    monkeypatch.setattr(client.session, "request", fake_request)
    with pytest.raises(requests.HTTPError) as err:
        client.get("/x/_mapping")
    message = str(err.value)
    assert f"HTTP {status}: {error}: {reason}" in message
    if hint:
        assert hint in message
    else:
        assert "credentials" not in message
    assert calls[0]["verify"] is True


@pytest.mark.parametrize(
    "value, expected",
    [(None, True), ("", True), ("true", True), ("false", False), (" FALSE ", False)],
)
def test_verify_ssl_is_on_unless_set_to_false(value, expected):
    options = dict(_CONFIG) if value is None else {**_CONFIG, "verify_ssl": value}
    client = ElasticsearchLakeflowConnect(options)._client  # pylint: disable=protected-access
    assert client._verify_ssl is expected  # pylint: disable=protected-access


@pytest.mark.parametrize("value", ["0", "no", "off", "yes"])
def test_verify_ssl_rejects_values_other_than_true_or_false(value):
    with pytest.raises(ValueError, match="'verify_ssl' must be 'true' or 'false'"):
        ElasticsearchLakeflowConnect({**_CONFIG, "verify_ssl": value})


def test_table_names_are_escaped_in_request_paths(monkeypatch):
    client = ElasticsearchLakeflowConnect(_CONFIG)._client  # pylint: disable=protected-access
    urls = []

    def fake_request(method, url, **kwargs):  # pylint: disable=unused-argument
        urls.append(url)
        resp = requests.Response()
        resp.status_code, resp._content = 200, b"{}"  # pylint: disable=protected-access
        return resp

    monkeypatch.setattr(client.session, "request", fake_request)
    connector = ElasticsearchLakeflowConnect(_CONFIG)
    connector._client = client  # pylint: disable=protected-access
    connector._properties["x%31"] = {"seq": {"type": "long"}}  # pylint: disable=protected-access
    # pylint: disable=protected-access
    # every request path that names the table:
    with pytest.raises(RuntimeError):  # the fake returns no PIT id; only the URL matters
        connector._open_pit("x%31", "1m")
    with pytest.raises(RuntimeError):  # and no hits
        connector._high_watermark("x%31", "seq")
    with pytest.raises(RuntimeError):
        connector._has_documents_after("x%31", "seq", 1, 5)
    connector._properties.clear()
    with pytest.raises(ValueError):  # an empty mapping response
        connector._index_properties("x%31")
    # pylint: enable=protected-access
    assert [u.split("9200")[1] for u in urls] == [
        "/x%2531/_pit", "/x%2531/_search", "/x%2531/_search", "/x%2531/_mapping",
    ]


@pytest.mark.parametrize(
    "status, body, message",
    [
        (200, b"<html>proxy</html>", "returned HTTP 200 with a body that is not JSON"),
        (502, b'["bad gateway"]', "failed with HTTP 502"),
        (500, b'"oops"', "failed with HTTP 500"),
    ],
)
def test_odd_response_bodies_fail_with_the_endpoint(monkeypatch, status, body, message):
    client = ElasticsearchLakeflowConnect(_CONFIG)._client  # pylint: disable=protected-access

    def fake_request(method, url, **kwargs):  # pylint: disable=unused-argument
        resp = requests.Response()
        resp.status_code, resp._content = status, body  # pylint: disable=protected-access
        return resp

    monkeypatch.setattr(client.session, "request", fake_request)
    with pytest.raises((RuntimeError, requests.HTTPError), match=message) as err:
        client.get("/x/_mapping")
    assert "GET /x/_mapping" in str(err.value)


def test_retries_are_logged(caplog):
    client = ElasticsearchLakeflowConnect(_CONFIG)._client  # pylint: disable=protected-access
    retry = next(iter(client.session.adapters.values())).max_retries
    with caplog.at_level(logging.WARNING):
        retry.increment("POST", "/x/_search?keep_alive=1m", response=HTTPResponse(status=429))
    assert "Retrying Elasticsearch POST /x/_search after HTTP 429 (4 retries left)" in caplog.text
