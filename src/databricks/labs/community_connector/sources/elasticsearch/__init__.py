"""Elasticsearch source connector."""

from databricks.labs.community_connector.sources.elasticsearch.elasticsearch import (
    ElasticsearchLakeflowConnect,
)


from databricks.labs.community_connector.sparkpds import LakeflowSource


class ElasticsearchDataSource(LakeflowSource):
    _lakeflow_connect_cls = ElasticsearchLakeflowConnect
    # Override the Spark format name with the source name once this no
    # longer relies on UC connection-option injection. Kept as the default
    # "lakeflow_connect" for now so existing pipelines keep working.
    # _format_name = "elasticsearch"


__all__ = ["ElasticsearchLakeflowConnect",
    "ElasticsearchDataSource",
]
