"""Freshdesk source connector."""

from databricks.labs.community_connector.sources.freshdesk.freshdesk import (
    FreshdeskLakeflowConnect,
)
from databricks.labs.community_connector.sparkpds import LakeflowSource


class FreshdeskDataSource(LakeflowSource):
    _lakeflow_connect_cls = FreshdeskLakeflowConnect


__all__ = [
    "FreshdeskLakeflowConnect",
    "FreshdeskDataSource",
]
