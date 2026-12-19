"""Datadog source connector."""

from databricks.labs.community_connector.sources.datadog.datadog import DatadogLakeflowConnect
from databricks.labs.community_connector.sparkpds import LakeflowSource


class DatadogDataSource(LakeflowSource):
    _lakeflow_connect_cls = DatadogLakeflowConnect


__all__ = [
    "DatadogLakeflowConnect",
    "DatadogDataSource",
]
