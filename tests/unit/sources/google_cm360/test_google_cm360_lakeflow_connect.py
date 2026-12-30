"""Repository-harness tests for the Google CM360 connector."""

import json
import logging
import os
import time
from unittest.mock import Mock

import pytest
from datetime import date, datetime, timezone
from decimal import Decimal
from pyspark.sql.datasource_internal import _SimpleStreamReaderWrapper
from pyspark.sql.streaming.datasource import ReadAllAvailable

from databricks.labs.community_connector.sparkpds.lakeflow_datasource import (
    LakeflowPartitionedStreamReader,
    LakeflowStreamReader,
)
from databricks.labs.community_connector.sources.google_cm360 import (
    GoogleCm360LakeflowConnect,
)
from databricks.labs.community_connector.sources.google_cm360 import (
    google_cm360 as google_cm360_module,
)
from tests.unit.sources.test_partition_suite import SupportsPartitionedStreamTests
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestGoogleCm360Connector(LakeflowConnectTests, SupportsPartitionedStreamTests):
    connector_class = GoogleCm360LakeflowConnect
    simulator_source = "google_cm360"
    sample_records = 6
    read_termination_max_iterations = 45
    # corpus/ad_report_daily.json holds one row for 2026-08-24, the day after
    # the "yesterday" cap that setup_class pins to 2026-08-23. The connector
    # must never read it (test_daily_read_never_returns_a_day_after_the_upper_bound
    # asserts this), so a full drain returns 6 of the 7 corpus rows by design.
    completeness_exempt_tables = frozenset({"ad_report_daily"})
    replay_config = {"access_token": "simulator-token", "profile_id": "123"}

    @staticmethod
    def _live_mode():
        return os.environ.get("CONNECTOR_TEST_MODE", "simulate").strip().lower() in (
            "live",
            "record",
        )

    @classmethod
    def _resolve_mode_and_simulator_args(cls):
        kwargs = super()._resolve_mode_and_simulator_args()
        if kwargs["mode"] == "record":
            kwargs.update(
                spec_path=cls._simulator_spec_path(), corpus_dir=cls._simulator_corpus_dir()
            )
        return kwargs

    # reach_report_period_incremental is the only partitioned table and is
    # streaming-only by design: a batch read has no checkpoint to resume from,
    # so get_partitions without offsets is rejected. The streaming half of the
    # shared partition suite (latest_offset, offset ranges, round trip) runs.
    _STREAMING_ONLY = "reach_report_period_incremental supports partitioned streaming only"

    def test_get_partitions(self):
        pytest.skip(self._STREAMING_ONLY)

    def test_get_partitions_stable(self):
        pytest.skip(self._STREAMING_ONLY)

    def test_partition_descriptors_serializable(self):
        pytest.skip(self._STREAMING_ONLY)

    def test_read_partition(self):
        pytest.skip(self._STREAMING_ONLY)

    def test_batch_read_of_streaming_only_table_is_rejected(self):
        table = "reach_report_period_incremental"
        options = self._load_table_configs()[table]
        with pytest.raises(ValueError):
            self.connector.get_partitions(table, options)
        with pytest.raises(google_cm360_module.Cm360ConfigurationError, match="streaming"):
            self.connector.read_table(table, None, options)

    @classmethod
    def _load_table_configs(cls):
        if cls._live_mode():
            return super()._load_table_configs()
        return {
            "ad_report_daily": {"sync_start_date": "2026-08-20"},
            "reach_report_daily": {
                "sync_start_date": "2026-08-20",
                "sync_end_date": "2026-08-23",
            },
            "ad_report_placement_daily": {"sync_start_date": "2026-08-20"},
            "reach_report_period": {
                "sync_start_date": "2026-08-20",
                "sync_end_date": "2026-08-23",
                "delivery_country_codes": '["US"]',
                "reporting_timezone": "UTC",
            },
            "reach_report_period_incremental": {
                "sync_start_date": "2026-08-20",
                "sync_end_date": "2026-08-23",
                "delivery_country_codes": '["US"]',
                "reporting_timezone": "UTC",
            },
        }

    @classmethod
    def setup_class(cls):
        cls._original_sleep = google_cm360_module.time.sleep
        if not cls._live_mode():
            google_cm360_module.time.sleep = lambda _seconds: None
        try:
            super().setup_class()
        except Exception:
            google_cm360_module.time.sleep = cls._original_sleep
            raise
        if not cls._live_mode():
            cls.connector._upper_bounds = {
                "ad_report_daily": date(2026, 8, 23),
                "reach_report_daily": date(2026, 8, 23),
                "ad_report_placement_daily": date(2026, 8, 23),
            }

    @classmethod
    def teardown_class(cls):
        try:
            super().teardown_class()
        finally:
            google_cm360_module.time.sleep = cls._original_sleep

    def _simulator_state(self):
        if self._live_mode():
            pytest.skip("Synthetic simulator assertion; shared contract tests cover live reads")
        return self._record_replay_patch.corpus.tables.setdefault("_state", {})

    def test_shared_harness_includes_period_snapshot(self):
        assert set(self._tables()) == set(self.connector.list_tables())

    def _period_options(self):
        return {
            "sync_start_date": "2026-08-20",
            "sync_end_date": "2026-08-23",
            "delivery_country_codes": '["US"]',
            "reporting_timezone": "UTC",
            "daily_row_warning_threshold": "1",
        }

    def test_simulator_materializes_complete_period_snapshot(self):
        state = self._simulator_state()
        state.clear()
        rows, offset = self.connector_class(self.config).read_table(
            "reach_report_period", None, self._period_options()
        )
        rows = list(rows)
        assert len(rows) == 6
        assert offset == {}
        assert [r["unique_reach_impression_reach"] for r in rows] == [
            "1500",
            "-",
            "",
            None,
            None,
            "0",
        ]
        assert [r["coverage_status"] for r in rows] == [
            "COMPLETE",
            "COMPLETE",
            "COMPLETE",
            "WINDOW_LIMIT",
            "UNPROVEN_START",
            "COMPLETE",
        ]
        assert all(r["source_cutoff_date"] == "2026-08-23" for r in rows)
        assert all(r["delivery_country"] == "United States" for r in rows)
        assert all(
            r["period_start"] == "2026-08-01" for r in rows if r["coverage_status"] == "COMPLETE"
        )
        assert state["reports"] == {}
        operations = [e["operation"] for e in state["request_log"]]
        # Discovery plus one native REACH export shared by the four campaigns
        # with identical complete periods.
        assert operations.count("download") == 2
        assert operations.count("delete") == 2

    def test_simulator_drains_incremental_period_reach_through_partitioned_reader(self):
        state = self._simulator_state()
        state.clear()
        table = "reach_report_period_incremental"
        options = self._period_options()
        connector = self.connector_class(self.config)
        schema = connector.get_table_schema(table, options)
        reader = LakeflowPartitionedStreamReader({"tableName": table, **options}, schema, connector)
        offset, rows = reader.initialOffset(), []
        for _ in range(10):
            end = reader.latestOffset(offset, ReadAllAvailable())
            if end == offset:
                break
            for partition in reader.partitions(offset, end):
                rows.extend(dict(zip(schema.fieldNames(), row)) for row in reader.read(partition))
            offset = json.loads(json.dumps(end))
        else:
            pytest.fail("reach_report_period_incremental did not terminate")

        by_campaign = {row["campaign_id"]: row for row in rows}
        assert len(rows) == 6 and len(by_campaign) == 6
        assert {k: by_campaign[k]["unique_reach_impression_reach"] for k in by_campaign} == {
            "4001": "1500",
            "4002": "-",
            "4003": "",
            "4004": None,
            "4005": None,
            "4006": "0",
        }
        assert {k: by_campaign[k]["coverage_status"] for k in by_campaign} == {
            "4001": "COMPLETE",
            "4002": "COMPLETE",
            "4003": "COMPLETE",
            "4004": "WINDOW_LIMIT",
            "4005": "UNPROVEN_START",
            "4006": "COMPLETE",
        }
        assert all(row["snapshot_campaign_count"] == 6 for row in rows)
        operations = [entry["operation"] for entry in state["request_log"]]
        # One metadata export for discovery, one native REACH export shared by
        # the four campaigns with identical periods.
        assert operations.count("download") == 2
        assert operations.count("delete") == 2
        assert state["reports"] == {}

    @pytest.mark.parametrize(
        "table", ["ad_report_daily", "reach_report_daily", "ad_report_placement_daily"]
    )
    def test_simulator_daily_report_rejects_other_time_zone(self, table):
        state = self._simulator_state()
        state.clear()
        state["report_time_zone"] = "America/New_York"
        connector = self.connector_class(self.config)
        connector._upper_bounds = {table: date(2026, 8, 23)}
        with pytest.raises(
            google_cm360_module.Cm360ConfigurationError, match="America/New_York.*UTC"
        ):
            connector.read_table(table, None, {"sync_start_date": "2026-08-23"})
        assert state["reports"] == {}  # the temporary report was still deleted

    def test_simulator_daily_report_without_time_zone_row_still_loads_and_warns(self, caplog):
        state = self._simulator_state()
        state.clear()
        state["report_time_zone"] = None  # the simulator then omits the row
        connector = self.connector_class(self.config)
        connector._upper_bounds = {"ad_report_daily": date(2026, 8, 23)}
        with caplog.at_level(logging.WARNING):
            rows, _ = connector.read_table(
                "ad_report_daily", None, {"sync_start_date": "2026-08-23"}
            )
        assert list(rows)
        assert "Report Time Zone" in caplog.text

    def test_simulator_period_snapshot_without_time_zone_row_fails(self):
        state = self._simulator_state()
        state.clear()
        state["report_time_zone"] = None
        with pytest.raises(google_cm360_module.Cm360ConfigurationError, match="missing"):
            self.connector_class(self.config).read_table(
                "reach_report_period", None, self._period_options()
            )

    def test_simulator_period_snapshot_rejects_other_time_zone(self):
        state = self._simulator_state()
        state.clear()
        state["report_time_zone"] = "Europe/Paris"
        with pytest.raises(google_cm360_module.Cm360ConfigurationError, match="Europe/Paris.*UTC"):
            self.connector_class(self.config).read_table(
                "reach_report_period", None, self._period_options()
            )
        assert state["reports"] == {}

    def test_daily_cleanup_failure_logs_the_report_id(self, monkeypatch, caplog):
        self._simulator_state().clear()
        connector = self.connector_class(self.config)
        connector._upper_bounds = {"ad_report_daily": date(2026, 8, 23)}
        monkeypatch.setattr(
            connector._client,
            "delete_report",
            Mock(side_effect=google_cm360_module.Cm360ApiError("boom")),
        )
        with caplog.at_level(logging.WARNING):
            connector.read_table("ad_report_daily", None, {"sync_start_date": "2026-08-23"})
        assert "report_id=" in caplog.text

    def test_daily_read_never_returns_a_day_after_the_upper_bound(self):
        """Covers the termination cap, which is a date, not an `_init_time`.

        CM360 rows have no per-record timestamp to compare with a start time.
        Instead, each connector instance fixes yesterday in the reporting time
        zone once (`_upper_bounds`, google_cm360.py `read_table`) and never
        reads a later day. Once a table reaches that day, the finished offset is
        kept in `_terminal_offsets`; a read with that offset returns no rows and
        the same offset, so the stream stops. This test fixes the upper bound and
        asserts the next day never appears and the offsets converge.
        """
        self._simulator_state().clear()
        connector = self.connector_class(self.config)
        connector._upper_bounds = {"ad_report_daily": date(2026, 8, 23)}
        offset, dates = None, set()
        for _ in range(10):
            rows, end = connector.read_table(
                "ad_report_daily", offset, {"sync_start_date": "2026-08-20"}
            )
            dates.update(str(row["report_date"]) for row in rows)
            if end == offset:
                break
            offset = end
        assert max(dates) == "2026-08-23"
        assert "2026-08-24" not in dates

    def test_simulator_period_snapshot_can_be_empty(self):
        self._simulator_state().clear()
        rows, offset = self.connector_class(self.config).read_table(
            "reach_report_period",
            None,
            {**self._period_options(), "advertiser_ids": '["9999"]'},
        )
        assert list(rows) == []
        assert offset == {}

    def test_simulator_period_late_failure_returns_no_partial_snapshot(self):
        state = self._simulator_state()
        state.clear()
        state["truncate_campaign_id"] = "4002"
        with pytest.raises(google_cm360_module.Cm360DataError, match="incomplete"):
            self.connector_class(self.config).read_table(
                "reach_report_period", None, self._period_options()
            )
        operations = [e["operation"] for e in state["request_log"]]
        assert operations.count("download") == 2  # discovery, then the failed shared export
        assert state["reports"] == {}

    def test_simulator_runs_full_report_sequence(self):
        state = self._simulator_state()
        state.clear()
        connector = self.connector_class(self.config)
        connector._upper_bounds["ad_report_daily"] = date(2026, 8, 20)

        rows, offset = connector.read_table(
            "ad_report_daily", None, {"sync_start_date": "2026-08-20"}
        )

        rows = list(rows)
        assert rows
        assert offset == {"high_watermark": "2026-08-20", "upper_bound": "2026-08-20"}
        assert {row["account_id"] for row in rows} == {"7001"}
        assert {row["delivery_country"] for row in rows} == {
            "Canada",
            "Germany",
            "United States",
        }
        assert {(row["advertiser_id"], row["advertiser_name"]) for row in rows} == {
            ("3001", "Example North America"),
            ("3002", "Example Europe"),
        }
        operations = [entry["operation"] for entry in state["request_log"]]
        assert operations == [
            "list",
            "profile",
            "compatible",
            "insert",
            "run",
            "poll",
            "poll",
            "download",
            "delete",
        ]

    def test_simulator_filters_one_delivery_country(self):
        state = self._simulator_state()
        state.clear()
        connector = self.connector_class(self.config)
        connector._upper_bounds["ad_report_daily"] = date(2026, 8, 20)

        rows, offset = connector.read_table(
            "ad_report_daily",
            None,
            {
                "sync_start_date": "2026-08-20",
                "sync_end_date": "2026-08-20",
                "delivery_country_codes": '["US"]',
            },
        )

        rows = list(rows)
        assert rows
        assert offset == {"high_watermark": "2026-08-20", "upper_bound": "2026-08-20"}
        assert {row["delivery_country"] for row in rows} == {"United States"}
        assert [entry["operation"] for entry in state["request_log"]] == [
            "list",
            "profile",
            "dimension-values",
            "compatible",
            "insert",
            "run",
            "poll",
            "poll",
            "download",
            "delete",
        ]

    def test_simulator_runs_reach_report_sequence(self):
        state = self._simulator_state()
        state.clear()
        connector = self.connector_class(self.config)
        connector._upper_bounds = {"reach_report_daily": date(2026, 8, 20)}

        rows, offset = connector.read_table(
            "reach_report_daily",
            None,
            {
                "sync_start_date": "2026-08-20",
                "sync_end_date": "2026-08-20",
                "delivery_country_codes": '["US"]',
            },
        )

        rows = list(rows)
        assert [row["unique_reach_impression_reach"] for row in rows] == ["1000", "-", None]
        assert offset == {"high_watermark": "2026-08-20", "upper_bound": "2026-08-20"}
        assert [entry["operation"] for entry in state["request_log"]] == [
            "list",
            "profile",
            "dimension-values",
            "compatible",
            "insert",
            "run",
            "poll",
            "poll",
            "download",
            "delete",
        ]

    _DAILY_TABLES = ["ad_report_daily", "reach_report_daily", "ad_report_placement_daily"]

    @staticmethod
    def _spark_wrapper(connector, table_name, options):
        reader = LakeflowStreamReader(
            {**options, "tableName": table_name},
            connector.get_table_schema(table_name, {}),
            connector,
        )
        return _SimpleStreamReaderWrapper(reader)

    @pytest.mark.parametrize("table_name", _DAILY_TABLES)
    @pytest.mark.parametrize("telemetry", ["false", "true"])
    def test_simulator_completed_checkpoint_skips_replay_while_upper_bound_is_unchanged(
        self, table_name, telemetry
    ):
        state = self._simulator_state()
        state.clear()
        options = {
            "sync_start_date": "2026-08-20",
            "sync_end_date": "2026-08-20",
            "emit_request_telemetry": telemetry,
        }
        rows, checkpoint = self.connector_class(self.config).read_table(table_name, None, options)
        assert list(rows)
        assert checkpoint["upper_bound"] == "2026-08-20"
        operations = list(state["request_log"])

        # The next update builds a new connector; the upper bound is still 2026-08-20.
        wrapper = self._spark_wrapper(self.connector_class(self.config), table_name, options)
        assert wrapper.latestOffset(checkpoint, ReadAllAvailable()) == checkpoint
        assert state["request_log"] == operations

    @pytest.mark.parametrize("table_name", _DAILY_TABLES)
    @pytest.mark.parametrize(
        ("lookback", "replayed_days"),
        [(None, ["2026-08-19", "2026-08-20", "2026-08-21"]), ("1", ["2026-08-20", "2026-08-21"])],
    )
    def test_simulator_replays_lookback_window_when_upper_bound_moves(
        self, table_name, lookback, replayed_days
    ):
        state = self._simulator_state()
        state.clear()
        options = {"sync_start_date": "2026-08-19", "sync_end_date": "2026-08-20"}
        if lookback is not None:
            options["lookback_window_days"] = lookback
        first = self.connector_class(self.config)
        checkpoint = None
        while True:
            _, next_offset = first.read_table(table_name, checkpoint, options)
            if next_offset == checkpoint:
                break
            checkpoint = next_offset
        assert checkpoint == {"high_watermark": "2026-08-20", "upper_bound": "2026-08-20"}
        state["request_log"].clear()

        # A new day completed: the next update replays the window and then stops.
        moved = {**options, "sync_end_date": "2026-08-21"}
        wrapper = self._spark_wrapper(self.connector_class(self.config), table_name, moved)
        offset = checkpoint
        while (progress := wrapper.latestOffset(offset, ReadAllAvailable())) != offset:
            list(wrapper.getCache(offset, progress))
            offset = progress
        assert state["report_dates"][-len(replayed_days) :] == replayed_days
        inserts = [entry for entry in state["request_log"] if entry["operation"] == "insert"]
        assert len(inserts) == len(replayed_days)
        assert offset == {"high_watermark": "2026-08-21", "upper_bound": "2026-08-21"}

    @pytest.mark.parametrize(
        ("reporting_timezone", "yesterday"),
        # At 03:00 UTC on 24 Aug it is still 23 Aug, 20:00 in Los Angeles.
        [("UTC", "2026-08-23"), ("America/Los_Angeles", "2026-08-22")],
    )
    def test_default_daily_upper_bound_is_yesterday_in_reporting_timezone(
        self, monkeypatch, reporting_timezone, yesterday
    ):
        class FrozenDatetime(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime(2026, 8, 24, 3, tzinfo=timezone.utc).astimezone(tz)

        monkeypatch.setattr(google_cm360_module, "datetime", FrozenDatetime)
        state = self._simulator_state()
        state.clear()
        state["report_time_zone"] = reporting_timezone
        connector = self.connector_class(self.config)
        assert not connector._upper_bounds
        options = {"sync_start_date": yesterday, "reporting_timezone": reporting_timezone}

        _, offset = connector.read_table("ad_report_daily", None, options)

        assert offset == {"high_watermark": yesterday, "upper_bound": yesterday}
        assert state["report_dates"] == [yesterday]

    @staticmethod
    def _report(name, age_hours):
        modified = (time.time() - age_hours * 3600) * 1000
        return {"name": name, "last_modified_time": str(int(modified))}

    def test_simulator_deletes_old_temporary_reports_before_the_first_report(self):
        state = self._simulator_state()
        state.clear()
        old = {
            f"old-{i:02d}": self._report(f"lakeflow-google-cm360-2026-07-{i:02d}", 25)
            for i in range(1, 12)
        }
        state["reports"] = {
            **old,
            "fresh-period": self._report("lakeflow-google-cm360-period-1001", 1),
            "foreign-old": self._report("Weekly media plan", 24 * 30),
        }
        connector = self.connector_class(self.config)
        options = {"sync_start_date": "2026-08-20", "sync_end_date": "2026-08-21"}

        rows, offset = connector.read_table("ad_report_daily", None, options)
        assert list(rows)
        assert set(state["reports"]) == {"fresh-period", "foreign-old"}
        operations = [entry["operation"] for entry in state["request_log"]]
        # 13 reports in pages of 10: two list calls, then 11 deletes one at a time.
        assert operations[: 2 + len(old)] == ["list", "list"] + ["delete"] * len(old)
        deleted = [
            entry["path"].rsplit("/", 1)[-1] for entry in state["request_log"][2 : 2 + len(old)]
        ]
        assert deleted == sorted(old)

        # The sweep runs once per connector instance.
        state["request_log"].clear()
        connector.read_table("ad_report_daily", offset, options)
        assert "list" not in [entry["operation"] for entry in state["request_log"]]

    def test_simulator_old_report_delete_failure_does_not_fail_the_read(self, monkeypatch, caplog):
        state = self._simulator_state()
        state.clear()
        state["reports"] = {
            "old-1": self._report("lakeflow-google-cm360-2026-07-01", 48),
            "old-2": self._report("lakeflow-google-cm360-2026-07-02", 48),
        }
        connector = self.connector_class(self.config)
        delete = connector._client.delete_report

        def failing_delete(report_id, **kwargs):
            if report_id == "old-1":
                raise google_cm360_module.Cm360ApiError("DELETE failed")
            delete(report_id, **kwargs)

        monkeypatch.setattr(connector._client, "delete_report", failing_delete)
        options = {"sync_start_date": "2026-08-20", "sync_end_date": "2026-08-20"}
        with caplog.at_level(logging.WARNING):
            rows, _ = connector.read_table("ad_report_daily", None, options)
        assert list(rows)
        assert "old temporary report cleanup failed report_id=old-1" in caplog.text
        assert set(state["reports"]) == {"old-1"}

    def test_simulator_report_list_failure_does_not_fail_the_read(self, caplog):
        state = self._simulator_state()
        state.clear()
        state["reports"] = {"old-1": self._report("lakeflow-google-cm360-2026-07-01", 48)}
        state["list_reports_status"] = 403
        options = {"sync_start_date": "2026-08-20", "sync_end_date": "2026-08-20"}

        with caplog.at_level(logging.WARNING):
            rows, offset = self.connector_class(self.config).read_table(
                "ad_report_daily", None, options
            )
        assert list(rows)
        assert offset == {"high_watermark": "2026-08-20", "upper_bound": "2026-08-20"}
        assert "old temporary report cleanup skipped" in caplog.text
        assert set(state["reports"]) == {"old-1"}

    @pytest.mark.parametrize("table", ["reach_report_period", "reach_report_period_incremental"])
    def test_simulator_period_tables_delete_old_temporary_reports_first(self, table):
        state = self._simulator_state()
        state.clear()
        state["reports"] = {
            "old-period": self._report("lakeflow-google-cm360-period-1001", 25),
            "fresh-period": self._report("lakeflow-google-cm360-period-1002", 1),
        }
        connector = self.connector_class(self.config)
        options = self._period_options()

        if table == "reach_report_period":
            rows, _ = connector.read_table(table, None, options)
            assert list(rows)
        else:
            connector.latest_offset(table, options, {})
        assert "old-period" not in state["reports"]
        assert "fresh-period" in state["reports"]
        operations = [entry["operation"] for entry in state["request_log"]]
        assert operations[:2] == ["list", "delete"]

    def test_replay_same_date_keeps_keys_and_advances_file_timestamp(self):
        state = self._simulator_state()
        state.clear()

        first = self.connector_class(self.config)
        first._upper_bounds["ad_report_daily"] = date(2026, 8, 20)
        first_rows, _ = first.read_table("ad_report_daily", None, {"sync_start_date": "2026-08-20"})

        second = self.connector_class(self.config)
        second._upper_bounds["ad_report_daily"] = date(2026, 8, 20)
        second_rows, _ = second.read_table(
            "ad_report_daily", None, {"sync_start_date": "2026-08-20"}
        )

        first_rows = list(first_rows)
        second_rows = list(second_rows)
        assert [
            (
                row["profile_id"],
                row["report_date"],
                row["delivery_country"],
                row["advertiser_id"],
                row["campaign_id"],
            )
            for row in first_rows
        ] == [
            (
                row["profile_id"],
                row["report_date"],
                row["delivery_country"],
                row["advertiser_id"],
                row["campaign_id"],
            )
            for row in second_rows
        ]
        assert [
            {key: value for key, value in row.items() if key != "report_file_last_modified_at"}
            for row in first_rows
        ] == [
            {key: value for key, value in row.items() if key != "report_file_last_modified_at"}
            for row in second_rows
        ]
        assert (
            second_rows[0]["report_file_last_modified_at"]
            > first_rows[0]["report_file_last_modified_at"]
        )

    def test_adjacent_days_keep_same_entity_ids_in_distinct_keys(self):
        self._simulator_state().clear()
        keys = []
        for report_day in (date(2026, 8, 20), date(2026, 8, 21)):
            connector = self.connector_class(self.config)
            connector._upper_bounds["ad_report_daily"] = report_day
            rows, _ = connector.read_table(
                "ad_report_daily",
                None,
                {"sync_start_date": report_day.isoformat()},
            )
            matching = [
                row
                for row in rows
                if row["campaign_id"] == "1001" and row["delivery_country"] == "United States"
            ]
            assert len(matching) == 1
            keys.append(
                tuple(
                    matching[0][name]
                    for name in (
                        "profile_id",
                        "report_date",
                        "delivery_country",
                        "advertiser_id",
                        "campaign_id",
                    )
                )
            )

        assert keys == [
            ("123", "2026-08-20", "United States", "3001", "1001"),
            ("123", "2026-08-21", "United States", "3001", "1001"),
        ]
        assert len(set(keys)) == 2

    @pytest.mark.parametrize("table", ["ad_report_daily", "reach_report_daily"])
    @pytest.mark.parametrize(
        "advertiser_ids, expected",
        [
            ([], {"3001", "3002"}),
            (["3001"], {"3001"}),
            (["3002"], {"3002"}),
            (["3001", "3002"], {"3001", "3002"}),
            (["9999"], set()),
        ],
    )
    def test_simulator_daily_reports_filter_advertisers(self, table, advertiser_ids, expected):
        self._simulator_state().clear()
        connector = self.connector_class(self.config)
        rows, offset = connector.read_table(
            table,
            None,
            {
                "sync_start_date": "2026-08-20",
                "sync_end_date": "2026-08-20",
                "advertiser_ids": json.dumps(advertiser_ids),
            },
        )
        assert {row["advertiser_id"] for row in rows} == expected
        assert offset == {"high_watermark": "2026-08-20", "upper_bound": "2026-08-20"}

    @pytest.mark.parametrize(
        "advertiser_ids, expected",
        [
            (["3001"], {"3001"}),
            (["3002"], {"3002"}),
            (["3001", "3002"], {"3001", "3002"}),
            (["9999"], set()),
        ],
    )
    def test_simulator_placement_report_filters_advertisers(self, advertiser_ids, expected):
        self._simulator_state().clear()
        connector = self.connector_class(self.config)
        connector._upper_bounds["ad_report_placement_daily"] = date(2026, 8, 20)
        rows, offset = connector.read_table(
            "ad_report_placement_daily",
            None,
            {
                "sync_start_date": "2026-08-20",
                "sync_end_date": "2026-08-20",
                "advertiser_ids": json.dumps(advertiser_ids),
                "delivery_country_codes": '["CH"]',
            },
        )
        rows = list(rows)
        assert {row["advertiser_id"] for row in rows} == expected
        assert len(rows) == 2 * len(expected)
        assert offset == {"high_watermark": "2026-08-20", "upper_bound": "2026-08-20"}

    def test_simulator_placement_report_matches_campaign_totals(self):
        state = self._simulator_state()
        state.clear()
        connector = self.connector_class(self.config)
        connector._upper_bounds = {
            "ad_report_daily": date(2026, 8, 20),
            "ad_report_placement_daily": date(2026, 8, 20),
        }
        options = {"sync_start_date": "2026-08-20", "sync_end_date": "2026-08-20"}

        placement_rows, offset = connector.read_table("ad_report_placement_daily", None, options)
        placement_rows = list(placement_rows)
        placement_operations = [entry["operation"] for entry in state["request_log"]]
        campaign_rows, _ = connector.read_table("ad_report_daily", None, options)
        campaign_rows = list(campaign_rows)

        assert offset == {"high_watermark": "2026-08-20", "upper_bound": "2026-08-20"}
        assert placement_operations == [
            "list",
            "profile",
            "compatible",
            "insert",
            "run",
            "poll",
            "poll",
            "download",
            "delete",
        ]
        assert all("delivery_country" not in row for row in placement_rows)
        keys = [
            (
                row["profile_id"],
                row["report_date"],
                row["advertiser_id"],
                row["campaign_id"],
                row["placement_id"],
            )
            for row in placement_rows
        ]
        assert len(keys) == len(set(keys))
        placements_per_campaign = {}
        for row in placement_rows:
            placements_per_campaign.setdefault(row["campaign_id"], set()).add(row["placement_id"])
        assert placements_per_campaign
        assert all(len(ids) >= 2 for ids in placements_per_campaign.values())

        def totals(rows):
            result = {}
            for row in rows:
                key = (row["advertiser_id"], row["campaign_id"])
                bucket = result.setdefault(key, {"media_cost": Decimal("0")})
                bucket["media_cost"] += Decimal(row["media_cost"])
                for name in (
                    "impressions",
                    "clicks",
                    "video_starts",
                    "qualified_video_views",
                    "video_views_50_percent",
                    "video_views_100_percent",
                ):
                    bucket[name] = bucket.get(name, 0) + row[name]
            return result

        assert totals(placement_rows) == totals(campaign_rows)
