"""Front source connector."""

from databricks.labs.community_connector.sources.front.front import FrontLakeflowConnect
from databricks.labs.community_connector.sparkpds import LakeflowSource


class FrontDataSource(LakeflowSource):
    """Spark data source binding for the Front connector."""

    _lakeflow_connect_cls = FrontLakeflowConnect


__all__ = [
    "FrontLakeflowConnect",
    "FrontDataSource",
]
