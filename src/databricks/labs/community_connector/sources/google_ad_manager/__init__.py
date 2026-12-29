"""Google Ad Manager source connector."""

from databricks.labs.community_connector.sources.google_ad_manager.google_ad_manager import (
    GoogleAdManagerLakeflowConnect,
)
from databricks.labs.community_connector.sparkpds import LakeflowSource


class GoogleAdManagerDataSource(LakeflowSource):
    _lakeflow_connect_cls = GoogleAdManagerLakeflowConnect


__all__ = ["GoogleAdManagerLakeflowConnect", "GoogleAdManagerDataSource"]
