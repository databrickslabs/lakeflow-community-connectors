from databricks.labs.community_connector.sources.cloudflare.cloudflare import (
    CloudflareLakeflowConnect,
)
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestCloudflareConnector(LakeflowConnectTests):
    connector_class = CloudflareLakeflowConnect
    simulator_source = "cloudflare"
    sample_records = 5
    replay_config = {
        "api_token": "simulator-fake-token",
        "base_url": "https://api.cloudflare.com/client/v4",
    }
