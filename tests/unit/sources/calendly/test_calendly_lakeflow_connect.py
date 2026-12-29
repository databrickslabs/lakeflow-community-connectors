from databricks.labs.community_connector.sources.calendly.calendly import CalendlyLakeflowConnect
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestCalendlyConnector(LakeflowConnectTests):
    connector_class = CalendlyLakeflowConnect
    simulator_source = "calendly"
    sample_records = 5
    replay_config = {
        "api_key": "simulator-fake-token",
        "organization": "https://api.calendly.com/organizations/mock-org",
    }
