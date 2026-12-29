from databricks.labs.community_connector.sources.infobip.infobip import InfobipLakeflowConnect
from tests.unit.sources.test_partition_suite import SupportsPartitionedStreamTests
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestInfobipConnector(LakeflowConnectTests, SupportsPartitionedStreamTests):
    connector_class = InfobipLakeflowConnect
    simulator_source = "infobip"
    sample_records = 5
    replay_config = {
        "api_key": "simulator-fake-api-key",
        "base_url": "https://simulator.api.infobip.com",
    }
    # Corpus timestamps are fixed in 2024; one wide window covers them.
    table_configs = {
        t: {"start_timestamp": "2024-01-01T00:00:00Z", "window_seconds": "100000000",
            "windows_per_batch": "1"}
        for t in ("sms_logs", "email_logs")
    }
