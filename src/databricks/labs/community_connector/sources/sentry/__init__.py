"""Sentry source connector."""

from databricks.labs.community_connector.sources.sentry.sentry import SentryLakeflowConnect
from databricks.labs.community_connector.sparkpds import LakeflowSource


class SentryDataSource(LakeflowSource):
    """Spark data source bound to the Sentry connector."""

    _lakeflow_connect_cls = SentryLakeflowConnect


__all__ = ["SentryLakeflowConnect", "SentryDataSource"]
