"""DigitalOcean source connector."""

from databricks.labs.community_connector.sources.digitalocean.digitalocean import (
    DigitaloceanLakeflowConnect,
)
from databricks.labs.community_connector.sparkpds import LakeflowSource


class DigitaloceanDataSource(LakeflowSource):
    _lakeflow_connect_cls = DigitaloceanLakeflowConnect


__all__ = ["DigitaloceanLakeflowConnect", "DigitaloceanDataSource"]
