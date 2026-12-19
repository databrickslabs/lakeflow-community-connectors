"""YouTube Analytics source connector."""

from databricks.labs.community_connector.sources.youtube_analytics.youtube_analytics import (
    YoutubeAnalyticsLakeflowConnect,
)
from databricks.labs.community_connector.sparkpds import LakeflowSource


class YoutubeAnalyticsDataSource(LakeflowSource):
    """Spark data source binding the YouTube Analytics connector."""

    _lakeflow_connect_cls = YoutubeAnalyticsLakeflowConnect


__all__ = ["YoutubeAnalyticsLakeflowConnect", "YoutubeAnalyticsDataSource"]
