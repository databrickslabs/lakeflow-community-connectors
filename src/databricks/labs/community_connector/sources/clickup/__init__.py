"""ClickUp source connector."""

from databricks.labs.community_connector.sources.clickup.clickup import ClickupLakeflowConnect
from databricks.labs.community_connector.sparkpds import LakeflowSource


class ClickupDataSource(LakeflowSource):
    """Spark data source binding for the ClickUp connector."""

    _lakeflow_connect_cls = ClickupLakeflowConnect


__all__ = ["ClickupLakeflowConnect", "ClickupDataSource"]
