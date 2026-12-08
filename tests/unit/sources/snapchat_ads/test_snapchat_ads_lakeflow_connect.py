from databricks.labs.community_connector.sources.snapchat_ads.snapchat_ads import (
    SnapchatAdsLakeflowConnect,
)
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestSnapchatAdsConnector(LakeflowConnectTests):
    connector_class = SnapchatAdsLakeflowConnect
    simulator_source = "snapchat_ads"
    replay_config = {
        "client_id": "simulator-client-id",
        "client_secret": "simulator-client-secret",
        "refresh_token": "simulator-refresh-token",
    }
