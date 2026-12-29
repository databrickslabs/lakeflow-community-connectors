"""Snapchat Ads source connector."""

from databricks.labs.community_connector.sources.snapchat_ads.snapchat_ads import (
    SnapchatAdsLakeflowConnect,
)
from databricks.labs.community_connector.sparkpds import LakeflowSource


class SnapchatAdsDataSource(LakeflowSource):
    """Spark data source bound to the Snapchat Ads connector."""

    _lakeflow_connect_cls = SnapchatAdsLakeflowConnect


__all__ = ["SnapchatAdsLakeflowConnect", "SnapchatAdsDataSource"]
