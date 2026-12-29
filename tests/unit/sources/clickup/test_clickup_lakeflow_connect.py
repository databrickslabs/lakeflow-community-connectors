from databricks.labs.community_connector.sources.clickup.clickup import ClickupLakeflowConnect
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestClickupConnector(LakeflowConnectTests):
    connector_class = ClickupLakeflowConnect
    simulator_source = "clickup"
    sample_records = 5
    replay_config = {"api_token": "pk_simulator_stand_in"}
