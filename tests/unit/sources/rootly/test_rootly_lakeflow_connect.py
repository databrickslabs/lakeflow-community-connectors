"""Run the shared connector contract against synthetic Rootly responses."""

import json
import shutil
import tempfile
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import requests

from databricks.labs.community_connector.source_simulator import MODE_LIVE, MODE_SIMULATE
from databricks.labs.community_connector.sources.rootly.rootly import RootlyLakeflowConnect
from tests.unit.sources.test_suite import LakeflowConnectTests, _resolve_env_mode_for_simulator

# Tiny simulator pages exercise pagination. Live accounts can hold thousands of
# incidents, which must drain one page per batch within the termination check's
# iteration cap, so live runs use Rootly's maximum page size.
PAGE_SIZE = "1000" if _resolve_env_mode_for_simulator("rootly") == MODE_LIVE else "2"

# Live validation pairs every live continuation cursor with a simulated one, so
# the simulated incidents corpus must span at least as many pages as the live
# account. The committed corpus has 5 records; live runs generate a larger
# synthetic copy in a temporary directory (never committed), sized from the
# account's incident count plus headroom for incidents created during the run.
LIVE_CORPUS_HEADROOM = 2000


def _live_incident_count(token: str) -> int:
    """One read-only GET for meta.total_count, using the live test credential."""
    response = requests.get(
        "https://api.rootly.com/v1/incidents",
        params={"page[size]": "1"},
        headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.api+json"},
        timeout=60,
    )
    response.raise_for_status()
    return int(response.json()["meta"]["total_count"])


def _write_synthetic_incidents(path: Path, template: dict, count: int) -> None:
    """Synthetic clones of the committed template with unique IDs and past timestamps."""
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    records = []
    for number in range(1, count + 1):
        record = deepcopy(template)
        stamp = (start + timedelta(minutes=number)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
        record["id"] = f"synthetic-incidents-live-{number}"
        record["attributes"]["sequential_id"] = number
        record["attributes"]["created_at"] = stamp
        record["attributes"]["updated_at"] = stamp
        records.append(record)
    path.write_text(json.dumps(records))


class TestRootlyConnector(LakeflowConnectTests):
    connector_class = RootlyLakeflowConnect
    simulator_source = "rootly"
    replay_config = {"api_token": "simulator-fake-token"}
    sample_records = 5
    # The first incident batch only checkpoints its window end and page size,
    # so a replay after a crash requests exactly the planned page. The test
    # below applies the non-empty and column-coverage checks to the next batch.
    allow_empty_first_read = frozenset({"incidents"})
    _live_corpus_dir: Path | None = None

    @classmethod
    def _simulator_corpus_dir(cls):
        corpus = super()._simulator_corpus_dir()
        if _resolve_env_mode_for_simulator(cls.simulator_source) != MODE_LIVE:
            return corpus
        if cls._live_corpus_dir is None:
            target = Path(tempfile.mkdtemp(prefix="rootly-live-corpus-"))
            try:
                shutil.copytree(corpus, target, dirs_exist_ok=True)
                template = json.loads((corpus / "incidents.json").read_text())[0]
                # Same credential resolution as the harness (inline JSON or file path).
                token = cls._load_config()["api_token"]
                count = _live_incident_count(token) + LIVE_CORPUS_HEADROOM
                _write_synthetic_incidents(target / "incidents.json", template, count)
            except Exception:
                shutil.rmtree(target, ignore_errors=True)
                raise
            cls._live_corpus_dir = target
        return cls._live_corpus_dir

    @classmethod
    def _remove_live_corpus(cls):
        if cls._live_corpus_dir is not None:
            shutil.rmtree(cls._live_corpus_dir, ignore_errors=True)
            cls._live_corpus_dir = None

    @classmethod
    def setup_class(cls):
        try:
            super().setup_class()
        except Exception:
            cls._remove_live_corpus()
            raise

    @classmethod
    def teardown_class(cls):
        try:
            super().teardown_class()
        finally:
            cls._remove_live_corpus()

    table_configs = {
        table: {"page_size": PAGE_SIZE}
        for table in (
            "incidents",
            "services",
            "users",
            "teams",
            "severities",
            "escalation_policies",
            "schedules",
        )
    }

    def test_incidents_read_records_after_pinning_window(self):
        """The batch after the empty pinning batch passes the shared read checks."""
        if _resolve_env_mode_for_simulator(self.simulator_source) != MODE_SIMULATE:
            pytest.skip("Non-empty and column-coverage invariants only enforced in simulate mode")
        table = "incidents"
        options = self._opts(table)
        rows, pinned = self.connector.read_table(table, {}, options)
        assert not list(rows)
        assert pinned == {
            "updated_through": None,
            "window_end": self.connector._init_time,  # pylint: disable=protected-access
            "page_size": int(PAGE_SIZE),
        }

        def read_after_pin(name, _start_offset, table_options):
            return self.connector.read_table(name, pinned, table_options)

        error = self._validate_read(table, read_after_pin, "read_table", is_read_table=True)
        assert error is None, error
        rows, _ = read_after_pin(table, {}, options)
        records = list(rows)
        assert records, "the first incident page after the pinning batch must not be empty"
        schema = self.connector.get_table_schema(table, options)
        error = self._check_column_population(table, schema, records)
        assert error is None, error
