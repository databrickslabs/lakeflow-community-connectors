"""Guards against short or mislabelled reads.

Portfolio partial results, batch reads past the record cap, replayed
first batches, historical points without a timestamp, and option
combinations that would read the wrong thing.
"""

import logging

import pytest
import requests

from databricks.labs.community_connector.sources.alchemy import alchemy as alchemy_module
from databricks.labs.community_connector.sources.alchemy import alchemy_utils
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
# Request flags and the init-time cap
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


def test_get_partitions_in_batch_mode_ends_at_the_sync_start():
    options = {
        "symbol": "ETH",
        "interval": "1d",
        "start_time": "2026-05-10T00:00:00+00:00",
        "end_time": "2026-06-30T00:00:00+00:00",
    }
    partitions = _make_connector().get_partitions(TABLE, options, None, None)
    assert partitions
    assert partitions[-1]["end"] == INIT_TS


# --------------------------------------------------------------------------- #
# Response shapes that would read short
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("error", ["boom", ["boom"], 5])
def test_a_transfers_page_with_a_non_object_error_raises_naming_the_table(monkeypatch, error):
    page = {"transfers": [], "pageKey": None, "error": error}
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi([page]))
    with pytest.raises(RuntimeError, match="wallet_transfers"):
        records, _ = _make_connector().read_table(
            "wallet_transfers", {}, {"wallet_address": WALLET}
        )
        list(records)


def test_a_non_object_transfers_error_is_scrubbed_of_the_key(monkeypatch):
    page = {"transfers": [], "pageKey": None, "error": f"bad key {API_KEY}"}
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi([page]))
    with pytest.raises(RuntimeError) as info:
        records, _ = _make_connector().read_table(
            "wallet_transfers", {}, {"wallet_address": WALLET}
        )
        list(records)
    assert API_KEY not in str(info.value)


FLOOR_OPTIONS = {"contract_address": "0xabc"}


@pytest.mark.parametrize("body", [[], "x", None])
def test_a_non_object_floor_price_body_raises(monkeypatch, body):
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi([body]))
    with pytest.raises(RuntimeError, match="nft_floor_prices"):
        records, _ = _make_connector().read_table("nft_floor_prices", {}, FLOOR_OPTIONS)
        list(records)


@pytest.mark.parametrize("body", [{}, {"openSea": "n/a", "looksRare": None}])
def test_a_floor_price_body_without_marketplace_blocks_raises(monkeypatch, body):
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi([body]))
    with pytest.raises(RuntimeError, match="no marketplace blocks"):
        records, _ = _make_connector().read_table("nft_floor_prices", {}, FLOOR_OPTIONS)
        list(records)


def test_a_floor_price_body_with_one_block_is_read(monkeypatch):
    body = {"openSea": {"floorPrice": 1.5, "priceCurrency": "ETH"}, "note": "x"}
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi([body]))
    records, _ = _make_connector().read_table("nft_floor_prices", {}, FLOOR_OPTIONS)
    assert [r["marketplace"] for r in records] == ["openSea"]


@pytest.mark.parametrize(
    "table, options, body",
    [
        ("token_prices_by_symbol", {"symbols": "ETH"}, {"data": None}),
        ("token_prices_by_address", {"addresses": "eth-mainnet:0xabc"}, {"data": None}),
        ("nfts_by_wallet", {"wallet_address": WALLET}, {"ownedNfts": None, "pageKey": None}),
        ("tokens_by_wallet", {"wallet_address": WALLET}, {"data": None}),
        ("tokens_by_wallet", {"wallet_address": WALLET}, {"data": {"pageKey": None}}),
        ("token_balances_by_wallet", {"wallet_address": WALLET}, {"data": {"pageKey": None}}),
        ("tokens_by_wallet", {"wallet_address": WALLET}, {"data": {"tokens": None}}),
        ("nft_collections_by_wallet", {"wallet_address": WALLET}, {"data": {}}),
        ("nft_collections_by_wallet", {"wallet_address": WALLET}, {"data": {"contracts": None}}),
        ("nft_metadata", {"contract_address": "0xabc", "token_id": "1"}, {}),
        ("nft_metadata", {"contract_address": "0xabc", "token_id": "1"}, {"tokenId": None}),
        ("nft_contract_metadata", {"contract_address": "0xabc"}, {}),
        ("nft_contract_metadata", {"contract_address": "0xabc"}, {"address": None}),
    ],
)
def test_a_null_required_value_raises_naming_the_table(monkeypatch, table, options, body):
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi([body]))
    with pytest.raises(RuntimeError, match=table):
        records, _ = _make_connector().read_table(table, {}, options)
        list(records)


@pytest.mark.parametrize(
    "table, key",
    [
        ("tokens_by_wallet", "tokens"),
        ("token_balances_by_wallet", "tokens"),
        ("nft_collections_by_wallet", "contracts"),
    ],
)
def test_a_second_portfolio_page_with_rows_is_read(monkeypatch, table, key):
    def entry(n):
        if key == "tokens":
            return {"address": WALLET, "network": "eth-mainnet", "tokenAddress": f"0x{n:040x}"}
        return {"contract": {"address": f"0x{n:040x}"}}

    pages = [
        {"data": {key: [entry(1)], "pageKey": "p2"}},
        {"data": {key: [entry(2), entry(3)], "pageKey": None}},
    ]
    api = RecordingApi(pages)
    monkeypatch.setattr(alchemy_module, "api_call", api)
    records, _ = _make_connector().read_table(table, {}, {"wallet_address": WALLET})
    assert len(list(records)) == 3
    assert len(api.calls) == 2


@pytest.mark.parametrize("table", ["tokens_by_wallet", "nft_collections_by_wallet"])
def test_a_portfolio_page_key_used_before_raises(monkeypatch, table):
    key = "tokens" if table == "tokens_by_wallet" else "contracts"
    pages = [{"data": {key: [], "pageKey": "p2"}} for _ in range(5)]
    api = RecordingApi(pages)
    monkeypatch.setattr(alchemy_module, "api_call", api)
    with pytest.raises(RuntimeError, match="pageKey"):
        records, _ = _make_connector().read_table(table, {}, {"wallet_address": WALLET})
        list(records)
    assert len(api.calls) == 2


def test_a_null_historical_page_raises(monkeypatch):
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi([{"data": None}]))
    options = {"symbol": "ETH", "interval": "1d", "start_time": "2026-05-10T00:00:00+00:00"}
    connector = _make_connector()
    partitions = connector.get_partitions(TABLE, options, None, None)
    with pytest.raises(RuntimeError, match=TABLE):
        list(connector.read_partition(TABLE, partitions[0], options))


@pytest.mark.parametrize("contract", [None, {}])
def test_an_nft_metadata_response_without_a_contract_gets_the_requested_one(
    monkeypatch, contract
):
    body = {"tokenId": "1", "contract": contract}
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi([body]))
    records, _ = _make_connector().read_table(
        "nft_metadata", {}, {"contract_address": "0xabc", "token_id": "1"}
    )
    (rec,) = list(records)
    assert rec["contract"]["address"] == "0xabc"
    assert rec["contract_address"] == "0xabc"


# --------------------------------------------------------------------------- #
# Paging, window edges, default start and retry waits
# --------------------------------------------------------------------------- #


def test_an_empty_transfers_page_with_a_page_key_keeps_paging(monkeypatch):
    pages = [
        {"transfers": [], "pageKey": "p2"},
        {"transfers": [_transfer(1)], "pageKey": None},
    ]
    api = RecordingApi(pages)
    monkeypatch.setattr(alchemy_module, "api_call", api)
    records, offset = _make_connector().read_table(
        "wallet_transfers", {}, {"wallet_address": WALLET}
    )
    assert _ids(list(records)) == _ids([_transfer(1)])
    assert len(api.calls) == 2
    assert api.calls[1]["body"]["pageKey"] == "p2"
    assert offset["cursor"]


def test_empty_transfers_pages_that_repeat_one_page_key_raise(monkeypatch):
    monkeypatch.setattr(
        alchemy_module, "api_call", RecordingApi([{"transfers": [], "pageKey": "p2"}])
    )
    with pytest.raises(RuntimeError, match="wallet_transfers"):
        _make_connector().read_table("wallet_transfers", {}, {"wallet_address": WALLET})


def test_a_historical_point_after_the_window_end_is_left_to_the_next_window(monkeypatch):
    stamps = [
        "2026-05-10T00:00:00+00:00",
        "2026-05-11T00:00:00+00:00",
        "2026-05-12T00:00:00+00:00",
        "2026-05-13T00:00:00+00:00",
    ]

    def fake_fetch(_self, _options, *, start_time, end_time):
        del start_time, end_time
        return [{"symbol": "ETH", "timestamp": s, "value": "1"} for s in stamps]

    monkeypatch.setattr(
        alchemy_module.AlchemyLakeflowConnect, "_fetch_token_prices_historical", fake_fetch
    )
    rows = _make_connector()._historical_rows(  # pylint: disable=protected-access
        {"symbol": "ETH"},
        start_time="2026-05-10T00:00:00+00:00",
        end_time="2026-05-12T00:00:00+00:00",
        start_inclusive=True,
    )
    assert [r["timestamp"] for r in rows] == stamps[:3]


def test_a_future_end_time_without_start_time_reads_the_last_window(monkeypatch):
    _capture_windows(monkeypatch)
    options = {"symbol": "ETH", "interval": "1d", "end_time": "2027-12-31T00:00:00+00:00"}
    connector = _make_connector()
    offset = connector.latest_offset(TABLE, options, {})
    assert offset.get("cursor") == INIT_TS
    # The default start is one ``1d`` window (365 days) before the init time.
    assert offset.get("start") == "2025-05-20T00:00:00+00:00"
    partitions = connector.get_partitions(TABLE, options, {}, offset)
    assert partitions
    assert partitions[0]["start"] == "2025-05-20T00:00:00+00:00"
    assert partitions[-1]["end"] == INIT_TS


@pytest.mark.parametrize("header", ["-5", "nan", "inf", "-inf"])
def test_a_bad_retry_after_falls_back_to_the_backoff(header):
    resp = requests.Response()
    resp.headers["Retry-After"] = header
    wait = alchemy_utils._retry_wait(resp, 2.0)  # pylint: disable=protected-access
    assert 2.0 <= wait <= 3.0


def test_a_bad_nfts_page_size_raises_when_read_table_is_called(monkeypatch):
    api = RecordingApi([{"ownedNfts": [], "pageKey": None}])
    monkeypatch.setattr(alchemy_module, "api_call", api)
    with pytest.raises(ValueError, match="page_size"):
        _make_connector().read_table(
            "nfts_by_wallet", {}, {"wallet_address": WALLET, "page_size": "abc"}
        )
    assert not api.calls


@pytest.mark.parametrize(
    "table, data",
    [
        ("tokens_by_wallet", {"tokens": [], "pageKey": None}),
        ("token_balances_by_wallet", {"tokens": [], "pageKey": None}),
        ("nft_collections_by_wallet", {"contracts": [], "pageKey": None}),
    ],
)
def test_a_present_empty_portfolio_list_is_an_empty_wallet(monkeypatch, table, data):
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi([{"data": data}]))
    records, _ = _make_connector().read_table(table, {}, {"wallet_address": WALLET})
    assert not list(records)


def test_a_batch_historical_read_with_start_time_after_end_time_raises():
    options = {
        "symbol": "ETH",
        "interval": "1d",
        "start_time": "2026-05-12T00:00:00+00:00",
        "end_time": "2026-05-10T00:00:00+00:00",
    }
    with pytest.raises(ValueError, match="start_time must be before end_time"):
        _make_connector().get_partitions(TABLE, options, None, None)


def test_a_transfers_page_key_used_before_raises_even_on_a_page_with_rows(monkeypatch):
    pages = [
        {"transfers": [_transfer(1)], "pageKey": "p2"},
        {"transfers": [_transfer(2)], "pageKey": "p3"},
        {"transfers": [_transfer(3)], "pageKey": "p2"},
    ]
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi(pages))
    with pytest.raises(RuntimeError, match="pageKey"):
        _make_connector().read_table("wallet_transfers", {}, {"wallet_address": WALLET})


def test_a_point_past_the_first_window_end_is_read_once_over_two_windows(monkeypatch):
    # Alchemy may return a point past the requested end; it must land in the
    # window that owns it, not in both.
    points = {
        "2026-05-10T00:00:00+00:00": "1",
        "2026-05-11T00:00:00+00:00": "2",
        "2026-05-12T00:00:00+00:00": "3",
        "2026-05-13T00:00:00+00:00": "4",
    }

    def fake_fetch(_self, _options, *, start_time, end_time):
        del end_time
        return [
            {"symbol": "ETH", "timestamp": stamp, "value": value}
            for stamp, value in points.items()
            if stamp >= start_time
        ]

    monkeypatch.setattr(
        alchemy_module.AlchemyLakeflowConnect, "_fetch_token_prices_historical", fake_fetch
    )
    options = {
        "symbol": "ETH",
        "interval": "1d",
        "partition_days": "1",
        "start_time": "2026-05-10T00:00:00+00:00",
        "end_time": "2026-05-12T00:00:00+00:00",
    }
    connector = _make_connector()
    partitions = connector.get_partitions(TABLE, options, None, None)
    assert len(partitions) == 2
    stamps = [
        row["timestamp"]
        for part in partitions
        for row in connector.read_partition(TABLE, part, options)
    ]
    assert sorted(stamps) == sorted(set(stamps))
    assert "2026-05-11T00:00:00+00:00" in stamps
