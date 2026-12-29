from databricks.labs.community_connector.sources.netlify.netlify import NetlifyLakeflowConnect
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestNetlifyConnector(LakeflowConnectTests):
    connector_class = NetlifyLakeflowConnect
    simulator_source = "netlify"
    sample_records = 5
    replay_config = {"api_token": "simulator-fake-token"}
