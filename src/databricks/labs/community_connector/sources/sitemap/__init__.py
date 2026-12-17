"""Sitemap community connector package. Re-exports ``SitemapLakeflowConnect`` so callers can
``from databricks.labs.community_connector.sources.sitemap import SitemapLakeflowConnect``."""

from databricks.labs.community_connector.sources.sitemap.sitemap import (
    SitemapLakeflowConnect,
)
from databricks.labs.community_connector.sparkpds import LakeflowSource


class SitemapDataSource(LakeflowSource):
    _lakeflow_connect_cls = SitemapLakeflowConnect


__all__ = ["SitemapLakeflowConnect", "SitemapDataSource"]
