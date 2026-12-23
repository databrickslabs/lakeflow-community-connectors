"""Git source connector: reads any git repository over the git protocol."""

from databricks.labs.community_connector.sources.git.git import GitLakeflowConnect
from databricks.labs.community_connector.sparkpds import LakeflowSource


class GitDataSource(LakeflowSource):
    _lakeflow_connect_cls = GitLakeflowConnect
    # Override the Spark format name with the source name once this no
    # longer relies on UC connection-option injection. Kept as the default
    # "lakeflow_connect" for now so existing pipelines keep working.
    # _format_name = "git"


__all__ = ["GitLakeflowConnect", "GitDataSource"]
