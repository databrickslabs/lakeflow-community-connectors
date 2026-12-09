"""Focused tests for Alchemy paging, capping, time handling, and errors.

The simulator-backed suite (``test_alchemy_lakeflow_connect.py``) serves
every endpoint as a single page, so the ``wallet_transactions`` cursor
walk, ``max_records_per_batch``, and the historical-prices window walk
are never exercised there.  These tests patch ``api_call`` (or a
fetcher) with deterministic fakes.

Alchemy does not document the page order of
``transactions/history/by-address``, so the transaction tests run with
both oldest-first and newest-first pages.
"""

from datetime import datetime, timedelta, timezone

import pytest
import requests

from databricks.labs.community_connector.sources.alchemy import alchemy as alchemy_module
from databricks.labs.community_connector.sources.alchemy import alchemy_utils
from databricks.labs.community_connector.sources.alchemy.alchemy import AlchemyLakeflowConnect

API_KEY = "test-key-abcdef0123456789"
INIT_TS = "2026-05-20T00:00:00+00:00"
WALLET = "0x0000000000000000000000000000000000000001"
MAX_BATCHES = 100
MAX_API_CALLS = 500
PAGE_ORDERS = ["oldest_first", "newest_first"]


def _make_connector(network: str = "eth-mainnet") -> AlchemyLakeflowConnect:
    connector = AlchemyLakeflowConnect({"api_key": API_KEY, "network": network})
    connector._init_ts = INIT_TS  # pylint: disable=protected-access
    return connector


def _tx(block: int, index: int = 0, network: str = "eth-mainnet") -> dict:
    stamp = datetime(2026, 5, 1, tzinfo=timezone.utc) + timedelta(hours=block)
    return {
        "network": network,
        "hash": f"0x{network[:3]}{block:06d}{index:03d}",
        "timeStamp": stamp.isoformat().replace("+00:00", "Z"),
        "blockNumber": block,
        "transactionIndex": index,
    }


def _position(tx: dict) -> tuple[int, int]:
    return tx["blockNumber"], tx["transactionIndex"]


class FakeTransactionsApi:
    """Mimics ``transactions/history/by-address``: ``limit`` + opaque ``after``."""

    def __init__(self, txs: list[dict], order: str) -> None:
        self.txs = sorted(txs, key=_position, reverse=order == "newest_first")
        self.calls: list[dict] = []

    def __call__(self, _session, method, url, label, *, params=None, json_body=None):
        del method, url, params
        assert label == "wallet_transactions"
        self.calls.append(dict(json_body))
        if len(self.calls) > MAX_API_CALLS:
            raise AssertionError("wallet_transactions walk is not making progress")
        start = int(json_body.get("after") or 0)
        limit = int(json_body.get("limit", 25))
        page = self.txs[start : start + limit]
        more = start + limit < len(self.txs)
        return {"transactions": page, "after": str(start + limit) if more else ""}


def _drain(connector, table_name: str, options: dict, start_offset: dict | None = None):
    rows: list[dict] = []
    offset = start_offset or {}
    for _ in range(MAX_BATCHES):
        records, next_offset = connector.read_table(table_name, offset, options)
        rows.extend(records)
        if next_offset == offset:
            return rows, offset
        offset = next_offset
    pytest.fail(f"read_table({table_name!r}) did not converge in {MAX_BATCHES} batches")
    return rows, offset


def _hashes(rows: list[dict]) -> list[str]:
    return [r["hash"] for r in rows]


# --------------------------------------------------------------------------- #
# wallet_transactions
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("order", PAGE_ORDERS)
def test_wallet_transactions_reads_every_page(monkeypatch, order):
    # Arrange: 12 transactions over 3 pages.
    txs = [_tx(b) for b in range(1, 13)]
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransactionsApi(txs, order))
    options = {"wallet_address": WALLET, "limit": "5"}

    # Act
    rows, _ = _drain(_make_connector(), "wallet_transactions", options)

    # Assert
    assert sorted(_hashes(rows)) == sorted(t["hash"] for t in txs)


@pytest.mark.parametrize("order", PAGE_ORDERS)
@pytest.mark.parametrize("cap", ["3", "7"])  # below and above ``limit``
def test_wallet_transactions_capped_batches_emit_each_once_and_advance(monkeypatch, order, cap):
    # Arrange
    txs = [_tx(b, i) for b in range(1, 6) for i in range(3)]  # 15, ties within blocks
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransactionsApi(txs, order))
    connector = _make_connector()
    options = {"wallet_address": WALLET, "limit": "5", "max_records_per_batch": cap}

    # Act: drive batches by hand to check the offset moves on each call.
    rows: list[dict] = []
    offset: dict = {}
    for _ in range(MAX_BATCHES):
        records, next_offset = connector.read_table("wallet_transactions", offset, options)
        batch = list(records)
        if next_offset == offset:
            assert not batch
            break
        assert len(batch) <= int(cap)
        rows.extend(batch)
        offset = next_offset

    # Assert
    hashes = _hashes(rows)
    assert len(hashes) == len(set(hashes)) == len(txs)


@pytest.mark.parametrize("order", PAGE_ORDERS)
def test_wallet_transactions_capped_batches_are_emitted_oldest_first(monkeypatch, order):
    # Arrange
    txs = [_tx(b) for b in range(1, 11)]
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransactionsApi(txs, order))
    options = {"wallet_address": WALLET, "limit": "4", "max_records_per_batch": "3"}

    # Act
    records, _ = _make_connector().read_table("wallet_transactions", {}, options)

    # Assert
    assert [r["blockNumber"] for r in records] == [1, 2, 3]


@pytest.mark.parametrize("order", PAGE_ORDERS)
def test_wallet_transactions_next_sync_returns_only_new_transactions(monkeypatch, order):
    # Arrange: drain, then new transactions land before the next trigger.
    txs = [_tx(b) for b in range(1, 8)]
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransactionsApi(txs, order))
    options = {"wallet_address": WALLET, "limit": "3"}
    _, offset = _drain(_make_connector(), "wallet_transactions", options)
    newer = [_tx(b) for b in range(8, 11)]
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransactionsApi(txs + newer, order))

    # Act
    rows, _ = _drain(_make_connector(), "wallet_transactions", options, start_offset=offset)

    # Assert
    assert sorted(_hashes(rows)) == sorted(t["hash"] for t in newer)


@pytest.mark.parametrize("order", PAGE_ORDERS)
def test_wallet_transactions_excludes_transactions_after_init_cap(monkeypatch, order):
    # Arrange: block 500 lands after INIT_TS (2026-05-20).
    txs = [_tx(1), _tx(2), _tx(500)]
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransactionsApi(txs, order))

    # Act
    rows, _ = _drain(_make_connector(), "wallet_transactions", {"wallet_address": WALLET})

    # Assert
    assert sorted(r["blockNumber"] for r in rows) == [1, 2]


def test_wallet_transactions_newest_first_stops_at_already_ingested_rows(monkeypatch):
    # Arrange: 30 ingested transactions, then 2 new ones; newest-first pages.
    txs = [_tx(b) for b in range(1, 31)]
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransactionsApi(txs, "newest_first"))
    options = {"wallet_address": WALLET, "limit": "5"}
    _, offset = _drain(_make_connector(), "wallet_transactions", options)
    fake = FakeTransactionsApi(txs + [_tx(31), _tx(32)], "newest_first")
    monkeypatch.setattr(alchemy_module, "api_call", fake)

    # Act
    rows, _ = _make_connector().read_table("wallet_transactions", offset, options)

    # Assert: the first page already reaches ingested rows, so one call.
    assert sorted(r["blockNumber"] for r in rows) == [31, 32]
    assert len(fake.calls) == 1


def _scripted_pages(pages: list[list[dict]]):
    """Fake ``api_call`` serving ``pages`` in order via a numeric ``after``."""
    calls: list[dict] = []

    def fake_api_call(_session, _method, _url, _label, *, params=None, json_body=None):
        del params
        calls.append(dict(json_body))
        index = int(json_body.get("after") or 0)
        more = index + 1 < len(pages)
        return {"transactions": pages[index], "after": str(index + 1) if more else ""}

    return fake_api_call, calls


def test_wallet_transactions_newest_first_early_stop_keeps_same_block_rows(monkeypatch):
    # Arrange: blocks descend but indexes within block 100 are unordered,
    # and (100, 7) is on the page after one that ends at (100, 2).
    pages = [[_tx(101), _tx(100, 5), _tx(100, 2)], [_tx(100, 7), _tx(99)]]
    fake, _ = _scripted_pages(pages)
    monkeypatch.setattr(alchemy_module, "api_call", fake)
    offset = {"positions": {"eth-mainnet": [100, 5]}}

    # Act
    rows, _ = _drain(_make_connector(), "wallet_transactions", {"wallet_address": WALLET}, offset)

    # Assert
    assert sorted((r["blockNumber"], r["transactionIndex"]) for r in rows) == [(100, 7), (101, 0)]


def test_wallet_transactions_oldest_first_cap_keeps_unordered_same_block_rows(monkeypatch):
    # Arrange: blocks ascend but block 50's indexes are unordered across
    # pages; (50, 1) arrives after a page that starts with (50, 4).
    pages = [[_tx(49), _tx(50, 3)], [_tx(50, 4), _tx(51)], [_tx(50, 1), _tx(52)]]
    fake, _ = _scripted_pages(pages)
    monkeypatch.setattr(alchemy_module, "api_call", fake)
    options = {"wallet_address": WALLET, "max_records_per_batch": "2"}

    # Act
    rows, _ = _drain(_make_connector(), "wallet_transactions", options)

    # Assert: every transaction exactly once.
    keys = [(r["blockNumber"], r["transactionIndex"]) for r in rows]
    assert sorted(keys) == [(49, 0), (50, 1), (50, 3), (50, 4), (51, 0), (52, 0)]


def test_wallet_transactions_skips_rows_without_transaction_index(monkeypatch, caplog):
    # Arrange
    no_index = {**_tx(5), "transactionIndex": None}
    fake, _ = _scripted_pages([[_tx(4), no_index, _tx(6)]])
    monkeypatch.setattr(alchemy_module, "api_call", fake)

    # Act
    with caplog.at_level("WARNING", logger=alchemy_module.__name__):
        rows, _ = _drain(_make_connector(), "wallet_transactions", {"wallet_address": WALLET})

    # Assert
    assert sorted(r["blockNumber"] for r in rows) == [4, 6]
    assert any("transactionIndex" in r.getMessage() for r in caplog.records)


def test_wallet_transactions_dedupes_a_row_repeated_across_pages(monkeypatch):
    # Arrange: an offset-style ``after`` shifted by a new tx repeats (2, 0).
    fake, _ = _scripted_pages([[_tx(1), _tx(2)], [_tx(2), _tx(3)]])
    monkeypatch.setattr(alchemy_module, "api_call", fake)

    # Act
    rows, _ = _drain(_make_connector(), "wallet_transactions", {"wallet_address": WALLET})

    # Assert
    assert [r["blockNumber"] for r in rows] == [1, 2, 3]


def test_wallet_transactions_stops_on_empty_page_with_after_token(monkeypatch):
    # Arrange
    fake, calls = _scripted_pages([[_tx(1)], [], [_tx(2)]])
    monkeypatch.setattr(alchemy_module, "api_call", fake)

    # Act
    rows, _ = _drain(_make_connector(), "wallet_transactions", {"wallet_address": WALLET})

    # Assert
    assert [r["blockNumber"] for r in rows] == [1]
    assert len(calls) <= 4


def test_wallet_transactions_newest_first_cap_with_existing_offset(monkeypatch):
    # Arrange
    txs = [_tx(b) for b in range(1, 21)]
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransactionsApi(txs, "newest_first"))
    options = {"wallet_address": WALLET, "limit": "4", "max_records_per_batch": "3"}
    offset = {"positions": {"eth-mainnet": [10, 0]}}

    # Act
    rows, _ = _drain(_make_connector(), "wallet_transactions", options, offset)

    # Assert
    assert sorted(r["blockNumber"] for r in rows) == list(range(11, 21))


def test_wallet_transactions_defaults_to_api_max_limit(monkeypatch):
    # Arrange
    fake = FakeTransactionsApi([], "oldest_first")
    monkeypatch.setattr(alchemy_module, "api_call", fake)

    # Act
    _make_connector().read_table("wallet_transactions", {}, {"wallet_address": WALLET})

    # Assert
    assert fake.calls[0]["limit"] == 50


# --------------------------------------------------------------------------- #
# token_prices_historical
# --------------------------------------------------------------------------- #


def _hourly_points(start: str, end: str) -> list[dict]:
    cursor = datetime.fromisoformat(start)
    stop = datetime.fromisoformat(end)
    points = []
    while cursor < stop:
        points.append({"symbol": "ETH", "timestamp": cursor.isoformat(), "value": "1"})
        cursor += timedelta(days=1)
    return points


def test_historical_cap_does_not_skip_remaining_windows(monkeypatch):
    # Arrange: 1h interval -> 30-day windows; ~90 days of daily points.
    def fake_fetch(_self, _options, *, start_time, end_time):
        return _hourly_points(start_time, end_time)

    monkeypatch.setattr(AlchemyLakeflowConnect, "_fetch_token_prices_historical", fake_fetch)
    options = {
        "symbol": "ETH",
        "interval": "1h",
        "start_time": "2026-02-19T00:00:00+00:00",
        "max_records_per_batch": "10",
    }

    # Act
    rows, final_offset = _drain(_make_connector(), "token_prices_historical", options)

    # Assert
    stamps = [r["timestamp"] for r in rows]
    assert len(stamps) == len(set(stamps)) == 90
    assert final_offset == {"cursor": INIT_TS}


@pytest.mark.parametrize("start_time", ["2026-05-01T00:00:00", "2026-05-01T00:00:00Z"])
def test_historical_accepts_offset_less_and_z_times(monkeypatch, start_time):
    # Arrange
    def fake_fetch(_self, _options, *, start_time, end_time):
        return _hourly_points(start_time, end_time)

    monkeypatch.setattr(AlchemyLakeflowConnect, "_fetch_token_prices_historical", fake_fetch)
    connector = _make_connector()
    options = {"symbol": "ETH", "interval": "1d", "start_time": start_time}

    # Act
    partitions = connector.get_partitions("token_prices_historical", options)
    rows, _ = _drain(connector, "token_prices_historical", options)

    # Assert: offset-less values are read as UTC.
    assert partitions[0]["start"].startswith("2026-05-01T00:00:00+00:00")
    assert len(rows) == 19


def test_historical_compares_times_as_datetimes_not_text(monkeypatch):
    # Arrange: "2026-05-19T23:00:00-05:00" is 04:00Z on the 20th — after
    # INIT_TS — but sorts before it as text.
    def fake_fetch(_self, _options, *, start_time, end_time):
        return [{"symbol": "ETH", "timestamp": "2026-05-19T23:00:00-05:00", "value": "1"}]

    monkeypatch.setattr(AlchemyLakeflowConnect, "_fetch_token_prices_historical", fake_fetch)
    connector = _make_connector()

    # Act
    rows = list(
        connector.read_partition(
            "token_prices_historical",
            {"start": "2026-05-19T00:00:00+00:00", "end": INIT_TS},
            {"symbol": "ETH"},
        )
    )

    # Assert
    assert not rows


# --------------------------------------------------------------------------- #
# nfts_by_wallet streams pages
# --------------------------------------------------------------------------- #


def test_nfts_by_wallet_yields_each_page_before_fetching_the_next(monkeypatch):
    # Arrange
    calls: list[str | None] = []
    pages = {
        None: {"ownedNfts": [{"tokenId": "1", "contract": {"address": "0xa"}}], "pageKey": "p2"},
        "p2": {"ownedNfts": [{"tokenId": "2", "contract": {"address": "0xa"}}], "pageKey": None},
    }

    def fake_api_call(_session, _method, _url, _label, *, params=None, json_body=None):
        del json_body
        calls.append(params.get("pageKey"))
        return pages[params.get("pageKey")]

    monkeypatch.setattr(alchemy_module, "api_call", fake_api_call)

    # Act
    records, _ = _make_connector().read_table("nfts_by_wallet", {}, {"wallet_address": WALLET})
    first = next(records)

    # Assert
    assert first["tokenId"] == "1"
    assert calls == [None]
    assert [r["tokenId"] for r in records] == ["2"]
    assert calls == [None, "p2"]


# --------------------------------------------------------------------------- #
# HTTP errors never leak the API key
# --------------------------------------------------------------------------- #

URL_WITH_KEY = f"https://api.g.alchemy.com/prices/v1/{API_KEY}/tokens/by-symbol"


def test_connection_error_does_not_leak_key(monkeypatch):
    # Arrange
    def raising_get(*_args, **_kwargs):
        raise requests.ConnectionError(f"Max retries exceeded with url: {URL_WITH_KEY}")

    session = requests.Session()
    monkeypatch.setattr(session, "get", raising_get)
    monkeypatch.setattr(alchemy_utils.time, "sleep", lambda _s: None)

    # Act
    with pytest.raises(RuntimeError) as excinfo:
        alchemy_utils.api_call(session, "GET", URL_WITH_KEY, "token_prices_by_symbol")

    # Assert
    message = str(excinfo.value) + repr(excinfo.value.__cause__) + repr(excinfo.value.__context__)
    assert API_KEY not in message
    assert "token_prices_by_symbol" in str(excinfo.value)


def test_error_response_body_does_not_leak_key(monkeypatch):
    # Arrange
    response = requests.Response()
    response.status_code = 400
    response._content = f'{{"error": "bad request to {URL_WITH_KEY}"}}'.encode()  # pylint: disable=protected-access
    monkeypatch.setattr(alchemy_utils, "request_with_retry", lambda *a, **k: response)

    # Act
    with pytest.raises(RuntimeError) as excinfo:
        alchemy_utils.api_call(requests.Session(), "GET", URL_WITH_KEY, "token_prices_by_symbol")

    # Assert
    assert API_KEY not in str(excinfo.value)
    assert "400" in str(excinfo.value)


@pytest.mark.parametrize("status", [502, 504])
def test_gateway_errors_are_retried(monkeypatch, status):
    # Arrange
    responses = []
    for code in (status, 200):
        resp = requests.Response()
        resp.status_code = code
        resp._content = b"{}"  # pylint: disable=protected-access
        responses.append(resp)
    session = requests.Session()
    monkeypatch.setattr(session, "get", lambda *a, **k: responses.pop(0))
    monkeypatch.setattr(alchemy_utils.time, "sleep", lambda _s: None)

    # Act
    body = alchemy_utils.api_call(session, "GET", URL_WITH_KEY, "token_prices_by_symbol")

    # Assert
    assert body == {}
    assert not responses


def test_retries_log_a_warning_without_the_url(monkeypatch, caplog):
    # Arrange
    responses = []
    for code in (503, 200):
        resp = requests.Response()
        resp.status_code = code
        resp._content = b"{}"  # pylint: disable=protected-access
        responses.append(resp)
    session = requests.Session()
    monkeypatch.setattr(session, "get", lambda *a, **k: responses.pop(0))
    monkeypatch.setattr(alchemy_utils.time, "sleep", lambda _s: None)

    # Act
    with caplog.at_level("WARNING", logger=alchemy_utils.__name__):
        alchemy_utils.api_call(session, "GET", URL_WITH_KEY, "token_prices_by_symbol")

    # Assert
    warnings = [r for r in caplog.records if r.levelname == "WARNING"]
    assert warnings
    assert all(API_KEY not in r.getMessage() for r in caplog.records)


# --------------------------------------------------------------------------- #
# NFT contract fields seen live (2026-12-09)
# --------------------------------------------------------------------------- #


def test_contract_struct_types_match_live_responses():
    # Arrange
    schema = _make_connector().get_table_schema("nfts_by_wallet", {})
    contract = schema["contract"].dataType

    # Act / Assert: live returns isSpam as a JSON boolean.
    assert contract["isSpam"].dataType.typeName() == "boolean"
    assert "collectionSlug" in contract["openseaMetadata"].dataType.fieldNames()


def test_nft_contract_metadata_keeps_spam_flags_and_collection_slug(monkeypatch):
    # Arrange: shape of a live getContractMetadata response.
    body = {
        "address": "0xbc4ca0eda7647a8ab7c2061c2e118a18a936f13d",
        "name": "BoredApeYachtClub",
        "isSpam": False,
        "spamClassifications": [],
        "openSeaMetadata": {"collectionName": "Bored Ape", "collectionSlug": "boredapeyachtclub"},
    }
    monkeypatch.setattr(alchemy_module, "api_call", lambda *a, **k: body)
    options = {"contract_address": body["address"]}

    # Act
    records, _ = _make_connector().read_table("nft_contract_metadata", {}, options)
    (row,) = list(records)

    # Assert
    assert row["isSpam"] is False
    assert row["spamClassifications"] == []
    assert row["openseaMetadata"]["collectionSlug"] == "boredapeyachtclub"
    schema = _make_connector().get_table_schema("nft_contract_metadata", {})
    assert {"isSpam", "spamClassifications"} <= set(schema.fieldNames())
