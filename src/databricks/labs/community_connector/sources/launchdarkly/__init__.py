"""LaunchDarkly source connector."""

from databricks.labs.community_connector.sources.launchdarkly.launchdarkly import (
    LaunchdarklyLakeflowConnect,
)
from databricks.labs.community_connector.sparkpds import LakeflowSource


class LaunchdarklyDataSource(LakeflowSource):
    """Spark data source binding for the LaunchDarkly connector."""

    _lakeflow_connect_cls = LaunchdarklyLakeflowConnect


__all__ = ["LaunchdarklyLakeflowConnect", "LaunchdarklyDataSource"]
