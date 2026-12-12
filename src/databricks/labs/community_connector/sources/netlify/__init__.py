"""Netlify source connector."""

from databricks.labs.community_connector.sources.netlify.netlify import (
    NetlifyLakeflowConnect,
)

from databricks.labs.community_connector.sparkpds import LakeflowSource


class NetlifyDataSource(LakeflowSource):
    _lakeflow_connect_cls = NetlifyLakeflowConnect


__all__ = [
    "NetlifyLakeflowConnect",
    "NetlifyDataSource",
]
