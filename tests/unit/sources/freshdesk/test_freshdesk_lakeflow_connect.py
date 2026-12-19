"""Simulate-mode shared-suite tests for the Freshdesk connector."""

from databricks.labs.community_connector.sources.freshdesk.freshdesk import (
    FreshdeskLakeflowConnect,
)
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestFreshdeskConnector(LakeflowConnectTests):
    connector_class = FreshdeskLakeflowConnect
    simulator_source = "freshdesk"
    sample_records = 5
    # Stand-in credentials; the simulator never validates them.
    replay_config = {
        "domain": "simulator.freshdesk.com",
        "api_key": "simulator-fake-api-key",
    }
