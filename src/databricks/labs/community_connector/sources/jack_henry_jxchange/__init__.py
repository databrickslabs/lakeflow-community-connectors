"""Jack Henry jXchange source connector."""

from databricks.labs.community_connector.sources.jack_henry_jxchange.jack_henry_jxchange import (
    JackHenryJxchangeLakeflowConnect,
)
from databricks.labs.community_connector.sparkpds import LakeflowSource


class JackHenryJxchangeDataSource(LakeflowSource):
    """Spark data source binding for the jXchange connector."""

    _lakeflow_connect_cls = JackHenryJxchangeLakeflowConnect


__all__ = ["JackHenryJxchangeLakeflowConnect", "JackHenryJxchangeDataSource"]
