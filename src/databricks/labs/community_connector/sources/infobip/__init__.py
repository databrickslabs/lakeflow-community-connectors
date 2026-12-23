"""Infobip source connector."""

from databricks.labs.community_connector.sources.infobip.infobip import InfobipLakeflowConnect
from databricks.labs.community_connector.sparkpds import LakeflowSource


class InfobipDataSource(LakeflowSource):
    _lakeflow_connect_cls = InfobipLakeflowConnect


__all__ = ["InfobipLakeflowConnect", "InfobipDataSource"]
