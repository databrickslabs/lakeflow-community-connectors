from databricks.labs.community_connector.sources.amazon_ads.amazon_ads import (
    AmazonAdsLakeflowConnect,
)
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestAmazonAdsConnector(LakeflowConnectTests):
    connector_class = AmazonAdsLakeflowConnect
    simulator_source = "amazon_ads"
    sample_records = 5
    replay_config = {
        "client_id": "amzn1.application-oa2-client.simulator",
        "client_secret": "simulator-fake-secret",
        "refresh_token": "Atzr|simulator-fake-refresh-token",
        "region": "NA",
    }
