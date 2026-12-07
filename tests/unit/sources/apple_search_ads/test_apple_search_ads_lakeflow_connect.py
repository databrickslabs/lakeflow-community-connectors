from databricks.labs.community_connector.sources.apple_search_ads.apple_search_ads import (
    AppleSearchAdsLakeflowConnect,
)
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestAppleSearchAdsConnector(LakeflowConnectTests):
    connector_class = AppleSearchAdsLakeflowConnect
    simulator_source = "apple_search_ads"
    sample_records = 5
    # Stand-in credentials: the simulator never validates them.
    replay_config = {
        "org_id": "1234567",
        "client_id": "SEARCHADS.00000000-0000-0000-0000-000000000000",
        "client_secret": "simulator-fake-secret",
    }
