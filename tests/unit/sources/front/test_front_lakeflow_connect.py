from databricks.labs.community_connector.sources.front.front import FrontLakeflowConnect
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestFrontConnector(LakeflowConnectTests):
    connector_class = FrontLakeflowConnect
    simulator_source = "front"
    sample_records = 5
    replay_config = {"api_token": "simulator-fake-token"}
