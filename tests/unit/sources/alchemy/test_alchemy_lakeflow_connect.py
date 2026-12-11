"""Tests for AlchemyLakeflowConnect.

Default mode runs against the in-process source simulator (no creds,
no network) — pulled from
``src/databricks/labs/community_connector/source_simulator/specs/alchemy/``.

Live-mode runs against the real Alchemy API via env vars (use ``live``,
not ``record``: only ``live`` refreshes the drift report):
``CONNECTOR_TEST_MODE=live CONNECTOR_TEST_CONFIG_PATH=<path to a JSON file
with "api_key" and "network"> pytest tests/unit/sources/alchemy/``

In live mode the fixed ``wallet_transfers`` start time in
``configs/dev_table_config.json`` (which matches the simulator corpus) is
replaced with a rolling 3-day window so the read stays small.
"""

import os
from datetime import datetime, timedelta, timezone
from typing import Any, Dict

from databricks.labs.community_connector.sources.alchemy.alchemy import (
    AlchemyLakeflowConnect,
)
from tests.unit.sources.test_partition_suite import SupportsPartitionedStreamTests
from tests.unit.sources.test_suite import LakeflowConnectTests

_LIVE_MODES = frozenset({"live", "record"})
# A public, moderately active wallet sees ~100 transfers in 3 days.
_LIVE_TRANSFERS_LOOKBACK_DAYS = 3


class TestAlchemyConnector(LakeflowConnectTests, SupportsPartitionedStreamTests):
    connector_class = AlchemyLakeflowConnect
    simulator_source = "alchemy"
    # Stand-in credentials for simulate / replay mode. The simulator
    # never validates these — it just needs the connector to be
    # constructible without requiring a real Alchemy key.
    replay_config = {
        "api_key": "simulator-fake-key",
        "network": "eth-mainnet",
    }
    # ``token_prices_historical`` is queried by EITHER ``symbol`` OR
    # (``network``, ``address``) — mutually exclusive request modes. Simulate
    # mode drives the ``symbol`` path, so ``network`` / ``address`` are
    # legitimately null there (they are only populated on the address path).
    # The column-coverage invariant honors this allow-list.
    allow_null_columns = {
        "token_prices_historical": {"network", "address"},
        # ``error`` is a per-marketplace error field, populated only when a
        # floor-price lookup fails; null on the happy-path corpus.
        "nft_floor_prices": {"error"},
    }

    @classmethod
    def _load_table_configs(cls) -> Dict[str, Dict[str, Any]]:
        configs = super()._load_table_configs()
        if os.environ.get("CONNECTOR_TEST_MODE", "").strip().lower() not in _LIVE_MODES:
            return configs
        start = datetime.now(timezone.utc) - timedelta(days=_LIVE_TRANSFERS_LOOKBACK_DAYS)
        transfers = {
            **configs["wallet_transfers"],
            "start_time": start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        return {**configs, "wallet_transfers": transfers}
