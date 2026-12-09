from unittest.mock import patch

import pytest

from databricks.labs.community_connector.sources.economic.economic import (
    EconomicLakeflowConnect,
)
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestEconomicConnector(LakeflowConnectTests):
    connector_class = EconomicLakeflowConnect
    # Simulate mode by default: spec + corpus live at
    # ``source_simulator/specs/economic/``. The custom ``cursor_list``
    # handler evaluates e-conomic ``filter=`` expressions and serves
    # body-cursor pages. The cdc specs declare ``synthesize_future_records``
    # so ``test_read_terminates`` checks the connector's init-time cap.
    simulator_source = "economic"
    # Stand-in credentials; the simulator never validates them. ("demo" /
    # "demo" is also e-conomic's public read-only demo agreement.)
    replay_config = {
        "app_secret_token": "demo",
        "agreement_grant_token": "demo",
    }
    # 16, not 5: the corpus is the live demo rows (up to 11, for
    # customer_contacts) followed by synthetic rows, which are the only ones
    # populating the columns the demo agreement leaves null.
    sample_records = 16
    # The public demo agreement is tiny (5-10 rows per table, one page
    # each), so keep whole live responses in the cassette; the corpus is
    # re-seeded from it via ``tools.cassette_to_corpus``.
    record_replay_sample_size = 1000
    # Small batches on the cdc tables so the read tests exercise the
    # connector's resumable scan (``phase=scanning`` + ``number$gt:<pk>``
    # filter clause). Live, the 10-row demo time-entries table is cut at 7,
    # so the resume call runs against the real API. projects is 8 so its
    # first batch reaches the first synthetic row after the 7 live demo
    # rows (no demo project has a departmentNumber).
    table_configs = {
        "projects": {"max_records_per_batch": "8"},
        "project_time_entries": {"max_records_per_batch": "7"},
    }

    # ------------------------------------------------------------------
    # PR #302 review: the ``number$gt`` resume relies on ascending PK order,
    # so a PK lower than an earlier one must fail the read, not skip rows.
    # (A repeated PK is allowed: it is the same record, and the simulator's
    # ``synthesize_future_records`` clones reuse the template row's PK.)
    # ------------------------------------------------------------------

    @staticmethod
    def _entry(number):
        return {"number": number, "lastUpdated": "2026-10-30T10:32:00"}

    def test_cdc_scan_rejects_out_of_order_pks(self):
        pages = [[self._entry(1), self._entry(3)], [self._entry(2)]]
        with patch.object(self.connector, "_iter_pages", return_value=iter(pages)):
            with pytest.raises(RuntimeError, match="not in ascending 'number' order"):
                self.connector.read_table("project_time_entries", {}, {})

    def test_cdc_resume_rejects_pk_below_after_pk(self):
        offset = {
            "phase": "scanning",
            "cursor": "",
            "scan_since": "",
            "after_pk": 5,
            "scan_max": "",
        }
        pages = [[self._entry(4)]]
        with patch.object(self.connector, "_iter_pages", return_value=iter(pages)):
            with pytest.raises(RuntimeError, match=r"\(4 after 5\)"):
                self.connector.read_table("project_time_entries", offset, {})

    def test_cdc_scan_accepts_ascending_and_repeated_pks(self):
        pages = [[self._entry(1), self._entry(2)], [self._entry(2), self._entry(9)]]
        with patch.object(self.connector, "_iter_pages", return_value=iter(pages)):
            records, _ = self.connector.read_table("project_time_entries", {}, {})
        assert [r["number"] for r in records] == [1, 2, 2, 9]

    @pytest.mark.parametrize(
        "bad_item",
        [
            {"lastUpdated": "2026-10-30T10:32:00"},
            {"number": None, "lastUpdated": "2026-10-30T10:32:00"},
        ],
        ids=["missing", "null"],
    )
    def test_cdc_scan_rejects_item_without_integer_pk(self, bad_item):
        pages = [[self._entry(1), bad_item]]
        with patch.object(self.connector, "_iter_pages", return_value=iter(pages)):
            with pytest.raises(RuntimeError, match="without a valid integer 'number'"):
                self.connector.read_table("project_time_entries", {}, {})
