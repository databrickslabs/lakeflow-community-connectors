from databricks.labs.community_connector.sources.sentry.sentry import SentryLakeflowConnect
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestSentryConnector(LakeflowConnectTests):
    connector_class = SentryLakeflowConnect
    simulator_source = "sentry"
    sample_records = 5
    replay_config = {
        "auth_token": "simulator-fake-token",
        "organization": "sim-org",
        "hostname": "sentry.io",
        # Empty: the connector discovers projects from the simulated projects endpoint.
        "projects": "",
    }
