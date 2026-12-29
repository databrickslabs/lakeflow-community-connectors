from databricks.labs.community_connector.sources.chargebee.chargebee import (
    ChargebeeLakeflowConnect,
)
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestChargebeeConnector(LakeflowConnectTests):
    connector_class = ChargebeeLakeflowConnect
    simulator_source = "chargebee"
    replay_config = {
        "site": "simulator-site",
        "site_api_key": "simulator-fake-key",
        "start_date": "2020-01-01T00:00:00Z",
    }
    sample_records = 5
