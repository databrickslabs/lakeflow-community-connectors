from databricks.labs.community_connector.source_simulator import MODE_SIMULATE
from databricks.labs.community_connector.sources.appsflyer.appsflyer import AppsflyerLakeflowConnect
from tests.unit.sources.test_suite import (
    LakeflowConnectTests,
    _resolve_env_mode_for_simulator,
)


class TestAppsflyerConnector(LakeflowConnectTests):
    connector_class = AppsflyerLakeflowConnect
    simulator_source = "appsflyer"
    replay_config = {
        "api_token": "simulator-fake-token",
        "base_url": "https://simulator.example.com",
    }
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

    # ``dev_table_config.json`` starts every event report at a fixed
    # ``start_date`` (2026-01-08), and reads advance up to ``_init_date`` in
    # ``max_days_per_batch`` steps. In simulate mode, pin the init-time cap
    # so the number of microbatches in ``test_read_terminates`` doesn't grow
    # with wall-clock time.
    _PINNED_INIT_DATE = "2026-03-01"

    @classmethod
    def setup_class(cls):
        super().setup_class()
        if _resolve_env_mode_for_simulator(cls.simulator_source) != MODE_SIMULATE:
            return  # live runs record against the real clock
        cls.connector._init_date = cls._PINNED_INIT_DATE
