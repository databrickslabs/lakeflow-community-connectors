from databricks.labs.community_connector.sources.digitalocean.digitalocean import (
    DigitaloceanLakeflowConnect,
)
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestDigitaloceanConnector(LakeflowConnectTests):
    connector_class = DigitaloceanLakeflowConnect
    simulator_source = "digitalocean"
    sample_records = 5
    replay_config = {"api_token": "simulator-fake-token"}
