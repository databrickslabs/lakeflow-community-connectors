"""Recurly source connector."""

from databricks.labs.community_connector.sources.recurly.recurly import RecurlyLakeflowConnect
from databricks.labs.community_connector.sparkpds import LakeflowSource


class RecurlyDataSource(LakeflowSource):
    _lakeflow_connect_cls = RecurlyLakeflowConnect


__all__ = ["RecurlyLakeflowConnect", "RecurlyDataSource"]
