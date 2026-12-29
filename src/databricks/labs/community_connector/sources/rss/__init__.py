"""RSS, RSS 1.0 (RDF) and Atom feed connector."""

from databricks.labs.community_connector.sources.rss.rss import RssLakeflowConnect

from databricks.labs.community_connector.sparkpds import LakeflowSource


class RssDataSource(LakeflowSource):
    _lakeflow_connect_cls = RssLakeflowConnect
    # Override the Spark format name with the source name once this no
    # longer relies on UC connection-option injection. Kept as the default
    # "lakeflow_connect" for now so existing pipelines keep working.
    # _format_name = "rss"


__all__ = ["RssLakeflowConnect", "RssDataSource"]
