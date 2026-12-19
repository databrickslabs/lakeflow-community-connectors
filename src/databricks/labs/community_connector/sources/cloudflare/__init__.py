"""Cloudflare source connector."""

from databricks.labs.community_connector.sources.cloudflare.cloudflare import (
    CloudflareLakeflowConnect,
)
from databricks.labs.community_connector.sparkpds import LakeflowSource


class CloudflareDataSource(LakeflowSource):
    """Spark data source binding the Cloudflare connector."""

    _lakeflow_connect_cls = CloudflareLakeflowConnect


__all__ = ["CloudflareLakeflowConnect", "CloudflareDataSource"]
