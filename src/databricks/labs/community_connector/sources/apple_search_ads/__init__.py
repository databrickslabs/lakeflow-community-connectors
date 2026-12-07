"""Apple Search Ads source connector."""

from databricks.labs.community_connector.sources.apple_search_ads.apple_search_ads import (
    AppleSearchAdsLakeflowConnect,
)
from databricks.labs.community_connector.sparkpds import LakeflowSource


class AppleSearchAdsDataSource(LakeflowSource):
    """Spark data source bound to the Apple Search Ads connector."""

    _lakeflow_connect_cls = AppleSearchAdsLakeflowConnect


__all__ = [
    "AppleSearchAdsLakeflowConnect",
    "AppleSearchAdsDataSource",
]
