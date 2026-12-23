"""Tests for EnergyQuantifiedLakeflowConnect.

Default mode runs against the in-process source simulator (no creds,
no network) — pulled from
``src/databricks/labs/community_connector/source_simulator/specs/energy_quantified/``.

The connector implements both ``LakeflowConnect`` and
``SupportsPartitionedStream`` — three of its six tables (``timeseries``,
``ohlc``, ``srmc``) split a date range across partitions, while
``curves`` (paginated snapshot), ``instances`` (cursor walk backward)
and ``periods`` (snapshot, one request per curve) stay on the
single-driver path.

Live-mode runs against the real Energy Quantified API via env vars::

    CONNECTOR_TEST_MODE=live \
      CONNECTOR_TEST_CONFIG_JSON='{"api_key":"..."}' \
      pytest tests/unit/sources/energy_quantified/

In live mode the fixed dates in ``configs/dev_table_config.json`` (which
match the simulator corpus) are replaced with rolling windows for the
tables whose live history is time-bounded — see ``_load_table_configs``.
"""

import os
from datetime import date, timedelta
from typing import Any, Dict

from databricks.labs.community_connector.sources.energy_quantified.energy_quantified import (
    EnergyQuantifiedLakeflowConnect,
)
from tests.unit.sources.test_partition_suite import SupportsPartitionedStreamTests
from tests.unit.sources.test_suite import LakeflowConnectTests

_LIVE_MODES = frozenset({"live", "record"})

# Rolling look-back (days before today) applied to these tables in live
# mode.  OHLC / SRMC history on the test subscription is a rolling ~30-day
# window: older OHLC windows come back empty and older SRMC windows fail
# with HTTP 400 ("...outside your subscription").  ``instances`` is bounded
# so the one-instance-per-batch walk (312 rows per instance vs.
# ``max_records_per_batch=50``) converges within test_read_terminates'
# 50-iteration limit.
_LIVE_LOOKBACK_DAYS = {"ohlc": 20, "srmc": 20, "instances": 7, "timeseries": 3}

# Extra options in live mode: ``timeseries`` also reads two days past
# today (day-ahead capacity is published for tomorrow), so the live run
# covers ``forward_days``.
_LIVE_EXTRA_OPTIONS = {"timeseries": {"forward_days": "2"}}


def _is_live_mode() -> bool:
    return os.environ.get("CONNECTOR_TEST_MODE", "").strip().lower() in _LIVE_MODES


def _with_rolling_window(opts: Dict[str, Any], lookback_days: int) -> Dict[str, Any]:
    start = (date.today() - timedelta(days=lookback_days)).isoformat()
    return {**{k: v for k, v in opts.items() if k != "end_date"}, "start_date": start}


class TestEnergyQuantifiedConnector(LakeflowConnectTests, SupportsPartitionedStreamTests):
    connector_class = EnergyQuantifiedLakeflowConnect
    simulator_source = "energy_quantified"
    # Stand-in credentials for simulate / replay mode. The simulator
    # never validates these — the connector just needs an api_key
    # value to construct successfully.
    replay_config = {"api_key": "simulator-fake-api-key"}

    @classmethod
    def _load_table_configs(cls) -> Dict[str, Dict[str, Any]]:
        configs = super()._load_table_configs()
        if not _is_live_mode():
            return configs
        return {
            table: {
                **(
                    _with_rolling_window(opts, _LIVE_LOOKBACK_DAYS[table])
                    if table in _LIVE_LOOKBACK_DAYS
                    else opts
                ),
                **_LIVE_EXTRA_OPTIONS.get(table, {}),
            }
            for table, opts in configs.items()
        }
