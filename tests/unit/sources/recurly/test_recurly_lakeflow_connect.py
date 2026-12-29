from databricks.labs.community_connector.sources.recurly.recurly import RecurlyLakeflowConnect
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestRecurlyConnector(LakeflowConnectTests):
    connector_class = RecurlyLakeflowConnect
    simulator_source = "recurly"
    sample_records = 5
    replay_config = {"api_key": "simulator-fake-api-key", "region": "us"}
