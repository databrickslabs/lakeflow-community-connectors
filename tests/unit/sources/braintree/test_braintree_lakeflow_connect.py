from databricks.labs.community_connector.sources.braintree.braintree import (
    BraintreeLakeflowConnect,
)
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestBraintreeConnector(LakeflowConnectTests):
    connector_class = BraintreeLakeflowConnect
    simulator_source = "braintree"
    sample_records = 5
    # Stand-in credentials: the simulator never validates them.
    replay_config = {
        "merchant_id": "simulator-merchant",
        "public_key": "simulator-public-key",
        "private_key": "simulator-private-key",
        "environment": "Sandbox",
        # The synthesized corpus is dated January 2024; read from there.
        "start_date": "2024-01-01T00:00:00Z",
    }
    # One wide window so a read drains the whole corpus and converges quickly.
    table_configs = {
        t: {"window_seconds": "315360000"} for t in ("transactions", "refunds", "disputes")
    }
