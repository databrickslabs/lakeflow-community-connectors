import json

import pytest
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    FloatType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from databricks.labs.community_connector.source_simulator import MODE_SIMULATE
from databricks.labs.community_connector.sources.lancedb.lancedb import (
    LancedbLakeflowConnect,
)
from tests.unit.sources.test_partition_suite import SupportsPartitionedStreamTests
from tests.unit.sources.test_suite import (
    LakeflowConnectTests,
    _resolve_env_mode_for_simulator,
)

# The simulator corpus (source_simulator/specs/lancedb/corpus/documents.json),
# in _rowid order.  updated_at is deliberately not in _rowid order, and ids 1004
# and 1005 share an updated_at value.
_DOC_IDS_BY_UPDATED_AT = [1001, 1002, 1004, 1005, 1003, 1000]
_DOC_ROWIDS = [0, 1, 2, 3, 4, 4294967296]


@pytest.fixture(autouse=True)
def _corpus_tests_need_simulate(request):
    """Tests below assert the simulator corpus; in live / record mode only the
    shared LakeflowConnectTests suite runs against the real tables."""
    if request.node.name in _SHARED_SUITE_TESTS:
        return
    if _resolve_env_mode_for_simulator("lancedb") != MODE_SIMULATE:
        pytest.skip("asserts the simulator corpus; simulate mode only")


_SHARED_SUITE_TESTS = {
    name
    for suite in (LakeflowConnectTests, SupportsPartitionedStreamTests)
    for name in dir(suite)
    if name.startswith("test_")
}


class TestLancedbConnector(LakeflowConnectTests, SupportsPartitionedStreamTests):
    connector_class = LancedbLakeflowConnect
    simulator_source = "lancedb"
    sample_records = 5
    # LanceDB Cloud auth is an ``x-api-key`` header; the project name and region
    # are interpolated into the host. The simulator never validates these.
    replay_config = {
        "api_key": "simulator-fake-api-key",
        "project_name": "simulator-project",
        "region": "us-east-1",
    }

    _CDC_OPTS = {
        "ingestion_type": "cdc",
        "cursor_field": "updated_at",
        "primary_keys": '["id"]',
        "max_records_per_batch": "2",
    }

    # ------------------------------------------------------------------
    # helpers
    # ------------------------------------------------------------------

    def _spy_queries(self, monkeypatch):
        """Record the JSON body of every query request the connector sends."""
        payloads = []
        original = self.connector._request_with_retry

        def spy(method, path, json_data=None, params=None):
            if path.endswith("/query/"):
                payloads.append(json_data)
            return original(method, path, json_data=json_data, params=params)

        monkeypatch.setattr(self.connector, "_request_with_retry", spy)
        return payloads

    def _read_whole(self, table, opts):
        """Batch read through the partitioned path: get_partitions() with no
        offsets, then read_partition() for each descriptor."""
        return [
            r
            for p in self.connector.get_partitions(table, opts)
            for r in self.connector.read_partition(table, p, opts)
        ]

    # ------------------------------------------------------------------
    # schema
    # ------------------------------------------------------------------

    def test_schema_types_from_describe(self):
        """describe's Arrow types map to Spark types, including list element types."""
        docs = {f.name: f.dataType for f in self.connector.get_table_schema("documents", {})}
        assert docs["id"] == LongType()
        assert docs["embedding"] == ArrayType(FloatType(), True)
        assert docs["updated_at"] == TimestampType()
        assert docs["_rowid"] == LongType()

        emb = {f.name: f.dataType for f in self.connector.get_table_schema("embeddings", {})}
        assert emb["vector"] == ArrayType(DoubleType(), True)

    def test_list_tables_stops_on_short_page(self):
        """The service echoes page_token on the last page; a short page ends listing."""
        assert self.connector.list_tables() == [
            "cdc_demo",
            "documents",
            "embeddings",
            "growing_test",
            "my_table1",
            "my_table2",
            "my_table3",
            "nested_test",
            "volume_test",
        ]

    _GROWING_CDC = {
        "ingestion_type": "cdc",
        "cursor_field": "updated_at",
        "primary_keys": '["id"]',
        "max_records_per_batch": "2",
    }

    def _stream_growing_test(self):
        start, rows = {}, []
        for _ in range(20):
            end = self.connector.latest_offset(
                "growing_test", self._GROWING_CDC, start_offset=start
            )
            if end == start:
                return rows
            for part in self.connector.get_partitions(
                "growing_test", self._GROWING_CDC, start_offset=start, end_offset=end
            ):
                rows += list(self.connector.read_partition("growing_test", part, self._GROWING_CDC))
            start = end
        pytest.fail("the cdc stream on growing_test did not terminate")

    def test_growing_test_stream_skips_future_rows(self):
        """``synthesize_future_records`` stamps three growing_test rows after now.
        The _init_time cap keeps them out of the cdc stream, which still ends;
        a snapshot (no cursor) reads them."""
        cap = self.connector._init_time.isoformat()
        rows = self._stream_growing_test()
        assert len(rows) == 6
        assert all(r["updated_at"].isoformat() <= cap for r in rows)
        snapshot, _ = self.connector.read_table("growing_test", None, {})
        assert len(list(snapshot)) == 9

    def test_growing_test_future_rows_leak_without_cap(self, monkeypatch):
        """Negative control: with the cap removed, the future rows are read, so
        the test above would catch a missing or broken cap."""
        monkeypatch.setattr(self.connector, "_init_cap", lambda kind: None)
        assert len(self._stream_growing_test()) == 9

    def test_list_of_struct_column_schema_and_read(self):
        """``nested_test.tags`` is ``list<struct<label, score>>`` on the live service."""
        schema = {f.name: f.dataType for f in self.connector.get_table_schema("nested_test", {})}
        assert schema["tags"] == ArrayType(
            StructType(
                [
                    StructField("label", StringType(), True),
                    StructField("score", LongType(), True),
                ]
            ),
            True,
        )
        iterator, _ = self.connector.read_table("nested_test", None, {})
        rows = {r["id"]: r for r in iterator}
        assert len(rows) == 7
        assert rows[1]["tags"] == [{"label": "l1", "score": 10}, {"label": "common", "score": 1}]
        assert rows[6]["tags"] == []  # empty list
        assert rows[7]["tags"] is None  # null list

    # ------------------------------------------------------------------
    # snapshot
    # ------------------------------------------------------------------

    def test_snapshot_metadata_and_read(self):
        meta = self.connector.read_table_metadata("documents", {})
        assert meta == {
            "primary_keys": ["_rowid"],
            "cursor_field": None,
            "ingestion_type": "snapshot",
        }
        records = self._read_whole("documents", {})
        assert [r["_rowid"] for r in records] == _DOC_ROWIDS
        assert len(records[0]["embedding"]) == 384

    def test_snapshot_pages_by_rowid_keyset_on_pinned_version(self, monkeypatch):
        """batch_size=2 reads three full pages and one empty one, keyset on _rowid."""
        payloads = self._spy_queries(monkeypatch)
        records = self._read_whole("documents", {"batch_size": "2"})
        assert [r["_rowid"] for r in records] == _DOC_ROWIDS

        assert [p.get("filter") for p in payloads] == [
            None,
            "_rowid > 1",
            "_rowid > 3",
            "_rowid > 4294967296",
        ]
        for p in payloads:
            assert p["vector"] == {}
            assert p["k"] == 2
            assert p["with_row_id"] is True
            assert p["version"] == 7  # describe_documents.json

    def test_scan_is_checked_against_count_rows(self, monkeypatch):
        """After the last page, the scan asks count_rows for the same filter at
        the same pinned version (and raises if the numbers differ)."""
        calls = []
        original = self.connector._request_with_retry

        def spy(method, path, json_data=None, params=None):
            calls.append((path, json_data))
            return original(method, path, json_data=json_data, params=params)

        monkeypatch.setattr(self.connector, "_request_with_retry", spy)
        opts = {"batch_size": "2", "filter_expression": "category = 'golf'"}
        assert len(self._read_whole("documents", opts)) == 2
        counts = [body for path, body in calls if path.endswith("/count_rows/")]
        assert counts == [{"version": 7, "predicate": "category = 'golf'"}]

    def test_snapshot_user_filter_is_combined_with_keyset(self, monkeypatch):
        payloads = self._spy_queries(monkeypatch)
        opts = {"batch_size": "1", "filter_expression": "category = 'golf'"}
        assert [r["id"] for r in self._read_whole("documents", opts)] == [1004, 1005]
        assert payloads[1]["filter"] == "(category = 'golf') AND (_rowid > 4)"

    def test_columns_projection_keeps_rowid(self):
        opts = {"columns": '["id", "text"]'}
        schema = self.connector.get_table_schema("documents", opts)
        assert schema.fieldNames() == ["id", "text", "_rowid"]
        assert set(self._read_whole("documents", opts)[0]) == {"id", "text", "_rowid"}

    def test_projection_keeps_primary_key_and_cursor(self):
        """columns never drops the columns the mode needs (keys, cursor)."""
        cases = [
            # (options, expected schema columns)
            ({"columns": '["text"]', "primary_keys": '["id"]'}, ["id", "text", "_rowid"]),
            ({**self._CDC_OPTS, "columns": '["text"]'}, ["id", "text", "updated_at", "_rowid"]),
            (
                {"ingestion_type": "append", "cursor_field": "updated_at", "columns": '["text"]'},
                ["text", "updated_at", "_rowid"],
            ),
        ]
        for opts, expected in cases:
            assert self.connector.get_table_schema("documents", opts).fieldNames() == expected
            assert set(self._read_whole("documents", opts)[0]) == set(expected), opts

    def test_unknown_primary_key_or_cursor_column_is_rejected(self):
        for opts in (
            {"primary_keys": '["nope"]'},
            {**self._CDC_OPTS, "cursor_field": "nope"},
            {"ingestion_type": "append", "cursor_field": "nope"},
        ):
            with pytest.raises(ValueError, match="nope"):
                self.connector.get_table_schema("documents", opts)

    # ------------------------------------------------------------------
    # cdc
    # ------------------------------------------------------------------

    def test_cdc_metadata(self):
        meta = self.connector.read_table_metadata("documents", self._CDC_OPTS)
        assert meta == {
            "primary_keys": ["id"],
            "cursor_field": "updated_at",
            "ingestion_type": "cdc",
        }

    def test_cdc_requires_cursor_field_and_primary_keys(self):
        no_cursor = {"ingestion_type": "cdc", "primary_keys": '["id"]'}
        no_keys = {"ingestion_type": "cdc", "cursor_field": "updated_at"}
        for opts in (no_cursor, no_keys):
            with pytest.raises(ValueError):
                self.connector.read_table_metadata("documents", opts)
            with pytest.raises(ValueError):
                self.connector.latest_offset("documents", opts)

    def test_cdc_sends_cursor_window_filter(self, monkeypatch):
        """The cursor window goes to the server; the first pass reads only the cursor."""
        start = {"cursor": "2024-01-13T12:16:17+00:00"}
        payloads = self._spy_queries(monkeypatch)
        end = self.connector.latest_offset("documents", self._CDC_OPTS, start_offset=start)
        assert end == {"cursor": "2024-01-18T14:06:20+00:00"}
        parts = self.connector.get_partitions(
            "documents", self._CDC_OPTS, start_offset=start, end_offset=end
        )
        ids = [
            r["id"]
            for p in parts
            for r in self.connector.read_partition("documents", p, self._CDC_OPTS)
        ]
        assert sorted(ids) == [1004, 1005]

        first_pass, second_pass = payloads[0], payloads[1]
        assert first_pass["columns"] == {"column_names": ["updated_at"]}
        # Timestamp columns get a typed literal (the service rejects a bare string),
        # and the cut is capped at the connector's _init_time.
        cap = self.connector._init_time.isoformat()
        assert first_pass["filter"] == (
            "(updated_at > timestamp '2024-01-13T12:16:17+00:00') AND "
            f"(updated_at <= timestamp '{cap}')"
        )
        assert second_pass["filter"] == (
            "(updated_at > timestamp '2024-01-13T12:16:17+00:00') AND "
            "(updated_at <= timestamp '2024-01-18T14:06:20+00:00')"
        )
        assert "columns" not in second_pass

    def test_cdc_integer_cursor_is_sent_bare(self, monkeypatch):
        opts = {**self._CDC_OPTS, "cursor_field": "id", "max_records_per_batch": "10"}
        payloads = self._spy_queries(monkeypatch)
        start = {"cursor": 1003}
        end = self.connector.latest_offset("documents", opts, start_offset=start)
        assert end == {"cursor": 1005}
        assert payloads[0]["filter"] == "id > 1003"
        parts = self.connector.get_partitions("documents", opts, start_offset=start, end_offset=end)
        ids = [r["id"] for p in parts for r in self.connector.read_partition("documents", p, opts)]
        assert sorted(ids) == [1004, 1005]
        assert payloads[-1]["filter"] == "(id > 1003) AND (id <= 1005)"

    # ------------------------------------------------------------------
    # partitioned streaming (SupportsPartitionedStream)
    # ------------------------------------------------------------------

    def _drain_partitioned(self, table, opts, max_iter=20):
        """Drive the partitioned reader like Spark: latest_offset ->
        get_partitions(start, end) -> read_partition, until the offset stops."""
        start, batches, partitions = None, [], []
        for _ in range(max_iter):
            end = self.connector.latest_offset(table, opts, start_offset=start)
            json.dumps(end)
            if start is not None and end == start:
                return batches, partitions
            parts = self.connector.get_partitions(table, opts, start_offset=start, end_offset=end)
            json.dumps(parts)
            partitions.append(parts)
            batches.append(
                [r["id"] for p in parts for r in self.connector.read_partition(table, p, opts)]
            )
            start = end
        raise AssertionError(f"[{table}] did not converge in {max_iter} batches")

    def test_partitioned_cdc_reads_every_row_with_ties_together(self):
        batches, partitions = self._drain_partitioned("documents", self._CDC_OPTS)
        assert [sorted(b) for b in batches] == [[1001, 1002], [1004, 1005], [1000, 1003]]
        assert partitions[0] == [
            {"since": None, "until": "2024-01-13T12:16:17+00:00", "version": 7}
        ]
        assert partitions[1][0]["since"] == "2024-01-13T12:16:17+00:00"
        # Timestamp cursors are stored as ISO 8601 strings.
        assert partitions[-1][0]["until"] == "2024-01-27T01:17:08+00:00"

    def test_partitioned_cdc_tie_on_cut_value_stays_in_one_batch(self):
        """max_records_per_batch=1: the two rows sharing updated_at come together."""
        opts = {**self._CDC_OPTS, "max_records_per_batch": "1"}
        batches, _ = self._drain_partitioned("documents", opts)
        assert [sorted(b) for b in batches] == [[1001], [1002], [1004, 1005], [1003], [1000]]

    def test_replaying_a_multi_batch_range_returns_every_row(self):
        """The Databricks failure: Spark replays (start, final] as one range.
        The generic readBetweenOffsets returned only the first batch; one
        partition over the stored window returns all of it."""
        final = None
        for _ in range(3):
            final = self.connector.latest_offset("documents", self._CDC_OPTS, start_offset=final)
        assert final == {"cursor": "2024-01-27T01:17:08+00:00"}
        parts = self.connector.get_partitions(
            "documents", self._CDC_OPTS, start_offset={}, end_offset=final
        )
        ids = [
            r["id"]
            for p in parts
            for r in self.connector.read_partition("documents", p, self._CDC_OPTS)
        ]
        assert sorted(ids) == sorted(_DOC_IDS_BY_UPDATED_AT)

    def test_partitioned_window_matches_read_table_batch(self, monkeypatch):
        """The one read_table test: the simple reader (still the framework's
        fallback when get_partitions raises or is_partitioned is False) builds
        the same window filter, at the same pinned version, as read_partition."""
        start = {"cursor": "2024-01-13T12:16:17+00:00"}
        payloads = self._spy_queries(monkeypatch)
        iterator, end = self.connector.read_table("documents", start, self._CDC_OPTS)
        assert sorted(r["id"] for r in iterator) == [1004, 1005]  # second pass is lazy
        simple_window = payloads[-1]["filter"]
        parts = self.connector.get_partitions(
            "documents", self._CDC_OPTS, start_offset=start, end_offset=end
        )
        ids = sorted(
            r["id"] for r in self.connector.read_partition("documents", parts[0], self._CDC_OPTS)
        )
        assert ids == [1004, 1005]
        assert payloads[-1]["filter"] == simple_window
        assert payloads[-1]["version"] == 7

    def test_partitioned_append_and_snapshot(self):
        append_opts = {
            "ingestion_type": "append",
            "cursor_field": "created_at",
            "max_records_per_batch": "2",
        }
        batches, _ = self._drain_partitioned("embeddings", append_opts)
        assert [sorted(b) for b in batches] == [[1002, 1003], [1000, 1001], [1004]]

        snap, parts = self._drain_partitioned("documents", {})
        assert parts == [[{"version": 7}]]
        assert sorted(snap[0]) == sorted(_DOC_IDS_BY_UPDATED_AT)
        # Batch read (no offsets): one whole-table partition.
        assert self.connector.get_partitions("documents", {}) == [{"version": 7}]

    # ------------------------------------------------------------------
    # append
    # ------------------------------------------------------------------

    def test_append_metadata(self):
        opts = {"ingestion_type": "append", "cursor_field": "created_at"}
        meta = self.connector.read_table_metadata("embeddings", opts)
        assert meta == {
            "primary_keys": [],
            "cursor_field": "created_at",
            "ingestion_type": "append",
        }

    def test_append_requires_cursor_field(self):
        with pytest.raises(ValueError):
            self.connector.read_table_metadata("embeddings", {"ingestion_type": "append"})

    # ------------------------------------------------------------------
    # options
    # ------------------------------------------------------------------

    def test_invalid_ingestion_type_raises(self):
        with pytest.raises(ValueError):
            self.connector.read_table_metadata("documents", {"ingestion_type": "bogus"})

    def test_primary_keys_option_override(self):
        meta = self.connector.read_table_metadata("documents", {"primary_keys": '["id"]'})
        assert meta["primary_keys"] == ["id"]
