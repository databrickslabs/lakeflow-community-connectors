from databricks.labs.community_connector.sources.launchdarkly.launchdarkly import (
    LaunchdarklyLakeflowConnect,
)
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestLaunchdarklyConnector(LakeflowConnectTests):
    connector_class = LaunchdarklyLakeflowConnect
    simulator_source = "launchdarkly"
    sample_records = 5
    replay_config = {
        "access_token": "simulator-fake-token",
        "base_url": "https://app.launchdarkly.com",
    }
