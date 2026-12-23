from databricks.labs.community_connector.sources.elasticsearch.elasticsearch import (
    ElasticsearchLakeflowConnect,
)
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestElasticsearchConnector(LakeflowConnectTests):
    connector_class = ElasticsearchLakeflowConnect
    simulator_source = "elasticsearch"
    replay_config = {
        "endpoint": "https://simulator.elasticsearch.local:9200",
        "api_key": "simulator-fake-api-key",
    }
