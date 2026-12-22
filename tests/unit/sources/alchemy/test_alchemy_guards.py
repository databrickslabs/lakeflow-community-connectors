"""Guards against short or mislabelled reads (seventh review).

Portfolio partial results, batch reads past the record cap, replayed
first batches, historical points without a timestamp, and option
combinations that would read the wrong thing.
"""

import logging

import pytest

from databricks.labs.community_connector.sources.alchemy import alchemy as alchemy_module
from databricks.labs.community_connector.sparkpds.lakeflow_datasource import read_whole_table
from tests.unit.sources.alchemy.test_alchemy_paging import (
    API_KEY,
    INIT_TS,
    WALLET,
    FakeTransfersApi,
    _drain,
    _ids,
    _make_connector,
    _patch_inclusive_fetch,
    _transfer,
)
from tests.unit.sources.alchemy.test_alchemy_requests import RecordingApi

TABLE = "token_prices_historical"


# --------------------------------------------------------------------------- #
# Portfolio partial results
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "table, data",
    [
        ("tokens_by_wallet", {"tokens": [], "pageKey": None}),
        ("token_balances_by_wallet", {"tokens": [], "pageKey": None}),
        ("nft_collections_by_wallet", {"contracts": [], "pageKey": None}),
    ],
)
def test_a_portfolio_page_with_a_partial_error_raises_naming_the_table(monkeypatch, table, data):
    error = {"message": f"timeout on https://api.g.alchemy.com/data/v1/{API_KEY}/x"}
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi([{"data": data, "error": error}]))
    connector = _make_connector()
    with pytest.raises(RuntimeError, match=table) as info:
        records, _ = connector.read_table(table, {}, {"wallet_address": WALLET})
        list(records)
    assert API_KEY not in str(info.value)


def test_a_portfolio_page_with_a_null_error_is_read(monkeypatch):
    body = {"data": {"tokens": [], "pageKey": None}, "error": None}
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi([body]))
    records, _ = _make_connector().read_table("tokens_by_wallet", {}, {"wallet_address": WALLET})
    assert not list(records)


# --------------------------------------------------------------------------- #
# Batch reads follow the offsets
# --------------------------------------------------------------------------- #


def test_a_batch_read_of_wallet_transfers_returns_more_than_one_batch(monkeypatch):
    transfers = [_transfer(second) for second in range(25)]
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransfersApi(transfers))
    options = {"wallet_address": WALLET, "max_records_per_batch": "10"}
    rows = list(read_whole_table(_make_connector(), "wallet_transfers", options))
    assert sorted(_ids(rows)) == sorted(_ids(transfers))


@pytest.mark.parametrize("table", ["wallet_transfers", TABLE])
def test_incremental_tables_follow_offsets_on_a_batch_read(table):
    assert _make_connector().batch_read_follows_offsets(table, {}) is True


def test_snapshot_tables_are_read_once_on_a_batch_read():
    assert _make_connector().batch_read_follows_offsets("tokens_by_wallet", {}) is False


# --------------------------------------------------------------------------- #
# token_prices_historical: replayed first batch, timestamps, selectors
# --------------------------------------------------------------------------- #


def _capture_windows(monkeypatch) -> list[tuple[str, str]]:
    windows: list[tuple[str, str]] = []

    def fake_fetch(_self, _options, *, start_time, end_time):
        windows.append((start_time, end_time))
        return []

    monkeypatch.setattr(
        alchemy_module.AlchemyLakeflowConnect, "_fetch_token_prices_historical", fake_fetch
    )
    return windows


def test_a_replayed_first_batch_plans_the_same_range_on_a_later_instance(monkeypatch):
    windows = _capture_windows(monkeypatch)
    options = {"symbol": "ETH", "interval": "1d"}
    first = _make_connector()
    end = first.latest_offset(TABLE, options, {})
    planned = first.get_partitions(TABLE, options, {}, end)

    later = _make_connector()
    later._init_ts = "2026-05-27T00:00:00+00:00"  # pylint: disable=protected-access
    replayed = later.get_partitions(TABLE, options, {}, end)

    assert replayed == planned
    assert planned[0]["start"] == end["start"]
    for part in replayed:
        list(later.read_partition(TABLE, part, options))
    assert windows[0][0] == end["start"]


def test_a_historical_point_without_a_timestamp_raises_naming_the_table(monkeypatch):
    body = {"symbol": "ETH", "currency": "usd", "data": [{"value": "1", "timestamp": None}]}
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi([body]))
    options = {"symbol": "ETH", "interval": "1d", "start_time": "2026-05-10T00:00:00Z"}
    with pytest.raises(RuntimeError, match=TABLE):
        records, _ = _make_connector().read_table(TABLE, {}, options)
        list(records)


@pytest.mark.parametrize("stamp", ["", "yesterday"])
def test_a_historical_point_with_an_unparseable_timestamp_raises(monkeypatch, stamp):
    body = {"symbol": "ETH", "currency": "usd", "data": [{"value": "1", "timestamp": stamp}]}
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi([body]))
    options = {"symbol": "ETH", "interval": "1d", "start_time": "2026-05-10T00:00:00Z"}
    with pytest.raises(RuntimeError, match=TABLE):
        records, _ = _make_connector().read_table(TABLE, {}, options)
        list(records)


def test_both_symbol_and_contract_address_raise():
    options = {"symbol": "ETH", "contract_address": "0x" + "a" * 40}
    with pytest.raises(ValueError, match="symbol.*contract_address"):
        _make_connector().latest_offset(TABLE, options, {})


def test_a_start_time_at_or_after_the_end_time_raises():
    options = {
        "symbol": "ETH",
        "start_time": "2024-06-01T00:00:00Z",
        "end_time": "2024-01-01T00:00:00Z",
    }
    with pytest.raises(ValueError, match="start_time"):
        _make_connector().latest_offset(TABLE, options, {})


# --------------------------------------------------------------------------- #
# nfts_by_wallet page size
# --------------------------------------------------------------------------- #


def test_an_nfts_page_size_above_100_is_capped_with_a_warning(monkeypatch, caplog):
    api = RecordingApi([{"ownedNfts": [], "pageKey": None}])
    monkeypatch.setattr(alchemy_module, "api_call", api)
    options = {"wallet_address": WALLET, "page_size": "500"}
    with caplog.at_level(logging.WARNING):
        records, _ = _make_connector().read_table("nfts_by_wallet", {}, options)
        list(records)
    assert api.calls[0]["params"]["pageSize"] == 100
    assert "page_size" in caplog.text


# --------------------------------------------------------------------------- #
# Eighth review
# --------------------------------------------------------------------------- #


def test_wallet_transfers_asks_for_zero_value_transfers(monkeypatch):
    fake = FakeTransfersApi([])
    monkeypatch.setattr(alchemy_module, "api_call", fake)
    _make_connector().read_table("wallet_transfers", {}, {"wallet_address": WALLET})
    assert fake.calls[0]["excludeZeroValue"] is False


def test_an_nfts_page_size_cap_warns_once_per_read(monkeypatch, caplog):
    pages = [
        {"ownedNfts": [], "pageKey": "p2"},
        {"ownedNfts": [], "pageKey": "p3"},
        {"ownedNfts": [], "pageKey": None},
    ]
    api = RecordingApi(pages)
    monkeypatch.setattr(alchemy_module, "api_call", api)
    options = {"wallet_address": WALLET, "page_size": "500"}
    with caplog.at_level(logging.WARNING):
        records, _ = _make_connector().read_table("nfts_by_wallet", {}, options)
        list(records)
    assert len(api.calls) == 3
    assert all(c["params"]["pageSize"] == 100 for c in api.calls)
    assert caplog.text.count("page_size=500") == 1


def test_an_end_time_after_the_sync_start_caps_the_cursor_there(monkeypatch):
    # Arrange: daily points, inclusive at both ends; end_time is after INIT_TS.
    _patch_inclusive_fetch(monkeypatch)
    options = {
        "symbol": "ETH",
        "interval": "1d",
        "start_time": "2026-05-10T00:00:00+00:00",
        "end_time": "2026-06-30T00:00:00+00:00",
    }

    # Act: a first run at INIT_TS, then a later run three days on.
    first, offset = _drain(_make_connector(), TABLE, options)
    later_connector = _make_connector()
    later_connector._init_ts = "2026-05-23T00:00:00+00:00"  # pylint: disable=protected-access
    later, later_offset = _drain(later_connector, TABLE, options, start_offset=offset)

    # Assert: the first cursor stops at the sync start, not at end_time, and
    # the later run reads each point after it once.
    assert offset["cursor"] == INIT_TS
    assert [r["timestamp"] for r in first][-1] == INIT_TS
    later_stamps = [r["timestamp"] for r in later]
    assert later_stamps == [
        "2026-05-21T00:00:00+00:00",
        "2026-05-22T00:00:00+00:00",
        "2026-05-23T00:00:00+00:00",
    ]
    assert later_offset["cursor"] == "2026-05-23T00:00:00+00:00"
    stamps = [r["timestamp"] for r in first + later]
    assert len(stamps) == len(set(stamps))
