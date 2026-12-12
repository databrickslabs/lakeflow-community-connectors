from databricks.labs.community_connector.sources.brevo.brevo import BrevoLakeflowConnect
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestBrevoConnector(LakeflowConnectTests):
    connector_class = BrevoLakeflowConnect
    simulator_source = "brevo"
    sample_records = 5
    replay_config = {
        "api_key": "simulator-fake-api-key",
        # Corpus events are dated 2024-01-01..05; start the day window there.
        "start_date": "2024-01-01T00:00:00Z",
    }
