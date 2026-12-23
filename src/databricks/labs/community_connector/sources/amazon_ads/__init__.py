"""Amazon Ads source connector."""

from databricks.labs.community_connector.sources.amazon_ads.amazon_ads import (
    AmazonAdsLakeflowConnect,
)
from databricks.labs.community_connector.sparkpds import LakeflowSource


class AmazonAdsDataSource(LakeflowSource):
    _lakeflow_connect_cls = AmazonAdsLakeflowConnect


__all__ = ["AmazonAdsLakeflowConnect", "AmazonAdsDataSource"]
