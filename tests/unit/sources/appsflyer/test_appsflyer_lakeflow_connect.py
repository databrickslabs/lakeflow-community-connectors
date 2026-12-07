from databricks.labs.community_connector.sources.appsflyer.appsflyer import AppsflyerLakeflowConnect
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestAppsflyerConnector(LakeflowConnectTests):
    connector_class = AppsflyerLakeflowConnect
    simulator_source = "appsflyer"
    replay_config = {
        "api_token": "simulator-fake-token",
        "base_url": "https://simulator.example.com",
    }
    # The report tables walk 7-day windows from a fixed start date up to now,
    # so the calls needed to converge grow by one a week: 50 stopped being
    # enough in late 2026 and test_read_terminates started failing on master.
    # 120 leaves about 16 months of headroom; a start date relative to today
    # in the test config would remove the drift.
    read_termination_max_iterations = 120
    # AppsFlyer connector queries fixed-date windows (e.g. start_date in
    # 2026-01); the simulator corpus does not contain records dated within
    # the connector's first-call window. Fixture limitation, not a bug.
    allow_empty_first_read = frozenset({
        "installs_report",
        "in_app_events_report",
        "uninstall_events_report",
        "organic_installs_report",
        "organic_in_app_events_report",
        "organic_uninstall_events_report",
    })
