from databricks.labs.community_connector.sources.youtube_analytics.youtube_analytics import (
    YoutubeAnalyticsLakeflowConnect,
)
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestYoutubeAnalyticsConnector(LakeflowConnectTests):
    connector_class = YoutubeAnalyticsLakeflowConnect
    simulator_source = "youtube_analytics"
    replay_config = {
        "client_id": "simulator-client-id",
        "client_secret": "simulator-client-secret",
        "refresh_token": "simulator-refresh-token",
        "channel_id": "UCsimulatorchannel0001",
    }
    sample_records = 5
