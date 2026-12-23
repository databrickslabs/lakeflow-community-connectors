"""Tests for KlaviyoLakeflowConnect.

Default mode runs against the in-process source simulator (no creds,
no network) — pulled from
``src/databricks/labs/community_connector/source_simulator/specs/klaviyo/``.

Live-mode runs against the real Klaviyo API via env vars:
``CONNECTOR_TEST_MODE=live CONNECTOR_TEST_CONFIG_JSON='{"api_key":...,
"api_revision":...}' pytest tests/unit/sources/klaviyo/``
"""

import time
from datetime import datetime

from databricks.labs.community_connector.sources.klaviyo.klaviyo import (
    KlaviyoLakeflowConnect,
    _parse_iso,
)
from tests.unit.sources.test_partition_suite import SupportsPartitionedStreamTests
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestKlaviyoConnector(LakeflowConnectTests, SupportsPartitionedStreamTests):
    connector_class = KlaviyoLakeflowConnect
    simulator_source = "klaviyo"
    # Stand-in credentials for simulate / replay mode. The simulator
    # never validates these — it just needs the connector to be
    # constructible without requiring a real Klaviyo private key.
    replay_config = {
        "api_key": "pk_simulator_fake_key",
        "api_revision": "2026-07-15",
    }

    # The cursor-walk tables re-read ``lookback_seconds`` only on a new
    # connector instance (a later run).  The shared suite reads every
    # offset on the same instance, which returns a drained offset at once,
    # so without this test a live run never sends their incremental filter.
    CURSOR_WALK_TABLES = ("profiles", "lists", "flows", "segments", "templates")
    MAX_DRAIN_BATCHES = 50

    def test_cursor_walk_lookback_read_on_a_new_instance(self):
        """A drained offset read by a later run sends the filter and converges."""
        checked = 0
        drained = {}
        for table in self.CURSOR_WALK_TABLES:
            opts = self._opts(table)
            offset = self._drain_on(self.connector, table, offset={}, opts=opts)
            if offset.get("drained"):
                drained[table] = (opts, offset)
        # The init time has whole seconds: a later run must start in a later
        # second, or it returns the drained offset without reading.
        time.sleep(1)
        for table, (opts, offset) in drained.items():
            later = self.connector_class(self.config)
            end = self._drain_on(later, table, offset=offset, opts=opts)
            assert end["until"] == later._init_ts, (  # pylint: disable=protected-access
                f"[{table}] the later run did not read"
            )
            assert _when(end["cursor"]) >= _when(offset["cursor"]), (
                f"[{table}] the lookback moved the cursor back: {offset} -> {end}"
            )
            checked += 1
        # Tables that did not drain (empty in the test account) are skipped.
        assert checked, "no cursor-walk table drained; check the test account or table config"

    def _drain_on(self, connector, table, offset, opts):
        """Read ``table`` on ``connector`` until the offset stops moving."""
        for _ in range(self.MAX_DRAIN_BATCHES):
            records, nxt = connector.read_table(table, offset, opts)
            list(records)
            if nxt == offset:
                return offset
            offset = nxt
        return offset


def _when(value: str) -> datetime:
    return _parse_iso(value)
