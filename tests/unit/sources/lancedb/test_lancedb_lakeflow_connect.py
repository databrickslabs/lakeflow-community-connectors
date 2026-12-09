import json

import pytest
from pyspark.sql.types import ArrayType, DoubleType, FloatType, LongType, TimestampType

from databricks.labs.community_connector.sources.lancedb.lancedb import (
    LancedbLakeflowConnect,
)
from databricks.labs.community_connector.source_simulator import MODE_SIMULATE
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
    name for name in dir(LakeflowConnectTests) if name.startswith("test_")
}


class TestLancedbConnector(LakeflowConnectTests):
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

    def _drain(self, table, opts, max_iter=20):
        """Feed offsets back until the offset stops moving.

        Returns ``(batches, offsets)``: the records and the end offset of every
        call, including the final empty one.
        """
        offset, batches, offsets = {}, [], []
        for _ in range(max_iter):
            iterator, new_offset = self.connector.read_table(table, offset, opts)
            batches.append(list(iterator))
            offsets.append(new_offset)
            json.dumps(new_offset)  # pyspark stores offsets with json.dumps
            if new_offset == offset:
                return batches, offsets
            offset = new_offset
        raise AssertionError(f"[{table}] did not converge in {max_iter} calls")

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
            "cdc_demo", "documents", "embeddings", "my_table1", "my_table2", "my_table3",
        ]

    # ------------------------------------------------------------------
    # snapshot
    # ------------------------------------------------------------------

    def test_snapshot_mode_metadata_and_read(self):
        meta = self.connector.read_table_metadata("documents", {})
        assert meta == {
            "primary_keys": ["_rowid"],
            "cursor_field": None,
            "ingestion_type": "snapshot",
        }
        iterator, offset = self.connector.read_table("documents", {}, {})
        records = list(iterator)
        assert [r["_rowid"] for r in records] == _DOC_ROWIDS
        assert len(records[0]["embedding"]) == 384
        assert offset == {}

    def test_snapshot_pages_by_rowid_keyset_on_pinned_version(self, monkeypatch):
        """batch_size=2 reads three full pages and one empty one, keyset on _rowid."""
        payloads = self._spy_queries(monkeypatch)
        iterator, _ = self.connector.read_table("documents", {}, {"batch_size": "2"})
        assert [r["_rowid"] for r in iterator] == _DOC_ROWIDS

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

    def test_snapshot_user_filter_is_combined_with_keyset(self, monkeypatch):
        payloads = self._spy_queries(monkeypatch)
        opts = {"batch_size": "1", "filter_expression": "category = 'golf'"}
        iterator, _ = self.connector.read_table("documents", {}, opts)
        assert [r["id"] for r in iterator] == [1004, 1005]
        assert payloads[1]["filter"] == "(category = 'golf') AND (_rowid > 4)"

    def test_columns_projection_keeps_rowid(self):
        opts = {"columns": '["id", "text"]'}
        schema = self.connector.get_table_schema("documents", opts)
        assert schema.fieldNames() == ["id", "text", "_rowid"]
        iterator, _ = self.connector.read_table("documents", {}, opts)
        assert set(next(iterator)) == {"id", "text", "_rowid"}

    def test_projection_keeps_primary_key_and_cursor(self):
        """columns never drops the columns the mode needs (keys, cursor)."""
        cases = [
            # (options, expected schema columns)
            ({"columns": '["text"]', "primary_keys": '["id"]'},
             ["id", "text", "_rowid"]),
            ({**self._CDC_OPTS, "columns": '["text"]'},
             ["id", "text", "updated_at", "_rowid"]),
            ({"ingestion_type": "append", "cursor_field": "updated_at",
              "columns": '["text"]'},
             ["text", "updated_at", "_rowid"]),
        ]
        for opts, expected in cases:
            assert self.connector.get_table_schema("documents", opts).fieldNames() == expected
            iterator, _ = self.connector.read_table("documents", {}, opts)
            assert set(next(iterator)) == set(expected), opts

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
                self.connector.read_table("documents", {}, opts)

    def test_cdc_reads_every_row_in_cursor_order(self):
        """Rows arrive out of cursor order; batches still cover every row once,
        in cursor order, and ties stay in one batch."""
        batches, offsets = self._drain("documents", self._CDC_OPTS)
        ids = [[r["id"] for r in b] for b in batches]
        # Batches follow cursor order; rows inside a batch follow _rowid order.
        assert ids == [[1001, 1002], [1004, 1005], [1000, 1003], []]
        assert sorted(r for b in ids for r in b) == sorted(_DOC_IDS_BY_UPDATED_AT)
        # Timestamp cursors are stored as ISO strings.
        assert offsets[0] == {"cursor": "2024-01-13T12:16:17+00:00"}
        assert offsets[-1] == offsets[-2] == {"cursor": "2024-01-27T01:17:08+00:00"}

    def test_cdc_tie_on_cut_value_stays_in_one_batch(self):
        """max_records_per_batch=1: the two rows sharing updated_at come together."""
        opts = {**self._CDC_OPTS, "max_records_per_batch": "1"}
        batches, _ = self._drain("documents", opts)
        assert [[r["id"] for r in b] for b in batches] == [
            [1001], [1002], [1004, 1005], [1003], [1000], [],
        ]

    def test_cdc_sends_cursor_window_filter(self, monkeypatch):
        """The cursor window goes to the server; the first pass reads only the cursor."""
        start = {"cursor": "2024-01-13T12:16:17+00:00"}
        payloads = self._spy_queries(monkeypatch)
        iterator, offset = self.connector.read_table("documents", start, self._CDC_OPTS)
        assert [r["id"] for r in iterator] == [1004, 1005]
        assert offset == {"cursor": "2024-01-18T14:06:20+00:00"}

        first_pass, second_pass = payloads[0], payloads[1]
        assert first_pass["columns"] == {"column_names": ["updated_at"]}
        # Timestamp columns get a typed literal (the service rejects a bare string).
        assert first_pass["filter"] == (
            "updated_at > timestamp '2024-01-13T12:16:17+00:00'"
        )
        assert second_pass["filter"] == (
            "(updated_at > timestamp '2024-01-13T12:16:17+00:00') AND "
            "(updated_at <= timestamp '2024-01-18T14:06:20+00:00')"
        )
        assert "columns" not in second_pass

    def test_cdc_integer_cursor_is_sent_bare(self, monkeypatch):
        opts = {**self._CDC_OPTS, "cursor_field": "id", "max_records_per_batch": "10"}
        payloads = self._spy_queries(monkeypatch)
        iterator, offset = self.connector.read_table("documents", {"cursor": 1003}, opts)
        assert [r["id"] for r in iterator] == [1004, 1005]
        assert offset == {"cursor": 1005}
        assert payloads[0]["filter"] == "id > 1003"

    # ------------------------------------------------------------------
    # append
    # ------------------------------------------------------------------

    def test_append_metadata_and_read(self):
        opts = {"ingestion_type": "append", "cursor_field": "created_at"}
        meta = self.connector.read_table_metadata("embeddings", opts)
        assert meta == {
            "primary_keys": [],
            "cursor_field": "created_at",
            "ingestion_type": "append",
        }
        # created_at order is 1003, 1002, 1000, 1001, 1004; within a batch rows
        # come back in _rowid order.
        batches, _ = self._drain("embeddings", {**opts, "max_records_per_batch": "2"})
        assert [[r["id"] for r in b] for b in batches] == [
            [1002, 1003], [1000, 1001], [1004], [],
        ]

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
