"""Tests for Alchemy request bodies, paging, streaming batches and errors.

The simulator ignores POST bodies and serves one page per endpoint, so
these tests patch ``api_call`` (or the HTTP session) with fakes and
check what the connector sends and how it walks pages, micro-batches
and retries.  Reuses the fakes from ``test_alchemy_paging``.
"""

from datetime import datetime, timedelta

import pytest
import requests

from databricks.labs.community_connector.sources.alchemy import alchemy as alchemy_module
from databricks.labs.community_connector.sources.alchemy import alchemy_utils
from databricks.labs.community_connector.sources.alchemy.alchemy import AlchemyLakeflowConnect
from tests.unit.sources.alchemy.test_alchemy_paging import (
    API_KEY,
    INIT_TS,
    MAX_BATCHES,
    WALLET,
    FakeTransfersApi,
    _drain,
    _ids,
    _make_connector,
    _patch_inclusive_fetch,
    _transfer,
)

TABLE = "token_prices_historical"
URL = f"https://api.g.alchemy.com/prices/v1/{API_KEY}/tokens/by-symbol"


class RecordingApi:
    """Records every ``api_call`` and returns scripted bodies in turn."""

    def __init__(self, bodies: list[dict]) -> None:
        self._bodies = list(bodies)
        self.calls: list[dict] = []

    def __call__(self, _session, method, url, label, *, params=None, json_body=None, headers=None):
        self.calls.append(
            {
                "method": method,
                "url": url,
                "label": label,
                "params": params,
                "body": json_body,
                "headers": headers,
            }
        )
        return self._bodies.pop(0) if len(self._bodies) > 1 else self._bodies[0]


def _response(status: int, headers: dict | None = None) -> requests.Response:
    resp = requests.Response()
    resp.status_code = status
    resp._content = b"{}"  # pylint: disable=protected-access
    resp.headers.update(headers or {})
    return resp


def _stream(connector, options: dict) -> tuple[list[dict], list[dict]]:
    """Drive the partitioned streaming loop until the offset stops moving."""
    rows: list[dict] = []
    offsets: list[dict] = []
    start: dict = {}
    for _ in range(MAX_BATCHES):
        end = connector.latest_offset(TABLE, options, start)
        if end == start:
            return rows, offsets
        for part in connector.get_partitions(TABLE, options, start, end):
            rows.extend(connector.read_partition(TABLE, part, options))
        offsets.append(end)
        start = end
    pytest.fail("streaming did not converge")
    return rows, offsets


# --------------------------------------------------------------------------- #
# Request bodies
# --------------------------------------------------------------------------- #


def test_historical_request_body_by_symbol(monkeypatch):
    # Arrange
    fake = RecordingApi([{"data": []}])
    monkeypatch.setattr(alchemy_module, "api_call", fake)
    options = {"symbol": "ETH", "interval": "1h"}

    # Act
    _make_connector()._fetch_token_prices_historical(  # pylint: disable=protected-access
        options, start_time="2026-05-01T00:00:00+00:00", end_time="2026-05-02T00:00:00+00:00"
    )

    # Assert
    (call,) = fake.calls
    assert call["method"] == "POST"
    assert call["body"] == {
        "startTime": "2026-05-01T00:00:00+00:00",
        "endTime": "2026-05-02T00:00:00+00:00",
        "interval": "1h",
        "withMarketData": False,
        "symbol": "ETH",
    }


def test_historical_request_body_by_address_uses_connection_network(monkeypatch):
    # Arrange
    fake = RecordingApi([{"data": []}])
    monkeypatch.setattr(alchemy_module, "api_call", fake)
    options = {"contract_address": "0xA", "with_market_data": "true"}

    # Act
    _make_connector(network="polygon-mainnet")._fetch_token_prices_historical(  # pylint: disable=protected-access
        options, start_time="2026-05-01T00:00:00+00:00", end_time="2026-05-02T00:00:00+00:00"
    )

    # Assert
    body = fake.calls[0]["body"]
    assert body["network"] == "polygon-mainnet"
    assert body["address"] == "0xA"
    assert body["interval"] == "1d"
    assert body["withMarketData"] is True
    assert "symbol" not in body


def test_token_prices_by_address_parses_network_address_pairs(monkeypatch):
    # Arrange
    fake = RecordingApi([{"data": []}])
    monkeypatch.setattr(alchemy_module, "api_call", fake)
    options = {"addresses": "eth-mainnet:0xA, polygon-mainnet:0xB"}

    # Act
    _make_connector().read_table("token_prices_by_address", {}, options)

    # Assert
    assert fake.calls[0]["body"] == {
        "addresses": [
            {"network": "eth-mainnet", "address": "0xA"},
            {"network": "polygon-mainnet", "address": "0xB"},
        ]
    }


def test_token_prices_by_address_rejects_a_pair_without_network(monkeypatch):
    # Arrange
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi([{"data": []}]))

    # Act / Assert
    with pytest.raises(ValueError, match="network:address"):
        _make_connector().read_table("token_prices_by_address", {}, {"addresses": "0xA"})


def test_tokens_by_wallet_follows_page_key_to_the_second_page(monkeypatch):
    # Arrange
    pages = [
        {"data": {"tokens": [{"tokenAddress": "0x1"}], "pageKey": "page-2"}},
        {"data": {"tokens": [{"tokenAddress": "0x2"}], "pageKey": None}},
    ]
    fake = RecordingApi(pages)
    monkeypatch.setattr(alchemy_module, "api_call", fake)

    # Act
    records, _ = _make_connector().read_table("tokens_by_wallet", {}, {"wallet_address": WALLET})

    # Assert
    assert [r["tokenAddress"] for r in records] == ["0x1", "0x2"]
    assert "pageKey" not in fake.calls[0]["body"]
    assert fake.calls[1]["body"]["pageKey"] == "page-2"


def test_capped_transfers_page_asks_only_for_the_remaining_rows(monkeypatch):
    # Arrange: page size 100, cap 3 -> the request asks for 3.
    fake = FakeTransfersApi([_transfer(s) for s in range(10)])
    monkeypatch.setattr(alchemy_module, "api_call", fake)
    options = {"wallet_address": WALLET, "max_records_per_batch": "3"}

    # Act
    rows, _ = _drain(_make_connector(), "wallet_transfers", options)

    # Assert: every transfer once, and no request asked for more than the cap.
    assert len(_ids(rows)) == len(set(_ids(rows))) == 10
    assert all(call["maxCount"] <= 3 for call in fake.calls)


# --------------------------------------------------------------------------- #
# token_prices_historical: cursors and micro-batches
# --------------------------------------------------------------------------- #


def test_historical_backfill_with_end_time_keeps_end_time_as_cursor(monkeypatch):
    # Arrange
    _patch_inclusive_fetch(monkeypatch)
    backfill = {
        "symbol": "ETH",
        "start_time": "2026-05-01T00:00:00+00:00",
        "end_time": "2026-05-10T00:00:00+00:00",
    }

    # Act: a backfill run, then a later run without end_time.
    first, offset = _drain(_make_connector(), TABLE, backfill)
    later_options = {k: v for k, v in backfill.items() if k != "end_time"}
    later, _ = _drain(_make_connector(), TABLE, later_options, start_offset=offset)

    # Assert: the cursor stopped at end_time, and nothing after it was skipped.
    assert offset["cursor"] == "2026-05-10T00:00:00+00:00"
    stamps = [r["timestamp"] for r in first + later]
    assert len(stamps) == len(set(stamps)) == 20
    assert stamps[-1] == INIT_TS


def test_historical_first_streaming_batch_includes_start_time(monkeypatch):
    # Arrange
    _patch_inclusive_fetch(monkeypatch)
    connector = _make_connector()
    options = {"symbol": "ETH", "start_time": "2026-05-10T00:00:00+00:00"}

    # Act: the first micro-batch has an empty start offset.
    partitions = connector.get_partitions(TABLE, options, {}, {"cursor": INIT_TS})
    stamps = [
        r["timestamp"] for p in partitions for r in connector.read_partition(TABLE, p, options)
    ]

    # Assert
    assert partitions[0]["start"] == "2026-05-10T00:00:00+00:00"
    assert partitions[0]["start_inclusive"] is True
    assert stamps[0] == "2026-05-10T00:00:00+00:00"
    assert len(stamps) == len(set(stamps)) == 11


def test_historical_streaming_spreads_a_long_range_over_capped_batches(monkeypatch):
    # Arrange: 1d interval, 1-day windows (1 point each), cap of 5 records
    # -> 5 windows per micro-batch.
    _patch_inclusive_fetch(monkeypatch)
    options = {
        "symbol": "ETH",
        "start_time": "2026-04-20T00:00:00+00:00",
        "partition_days": "1",
        "max_records_per_batch": "5",
    }

    # Act
    rows, offsets = _stream(_make_connector(), options)

    # Assert: several micro-batches, each point once, ending at the cap.
    stamps = [r["timestamp"] for r in rows]
    assert len(offsets) > 1
    assert offsets[-1] == {"cursor": INIT_TS}
    assert len(stamps) == len(set(stamps)) == 31
    gaps = [
        datetime.fromisoformat(b["cursor"]) - datetime.fromisoformat(a["cursor"])
        for a, b in zip(offsets, offsets[1:])
    ]
    assert all(gap <= timedelta(days=5) for gap in gaps)


def test_historical_default_cap_bounds_a_multi_year_streaming_batch(monkeypatch):
    # Arrange: 5m interval -> 7-day windows of 2,016 points; the default
    # 10,000-record cap allows 4 windows (28 days) per micro-batch.
    _patch_inclusive_fetch(monkeypatch)
    options = {"symbol": "ETH", "interval": "5m", "start_time": "2024-01-01T00:00:00+00:00"}

    # Act
    end = _make_connector().latest_offset(TABLE, options, {})

    # Assert
    assert end == {"cursor": "2024-01-29T00:00:00+00:00", "start": options["start_time"]}


@pytest.mark.parametrize("bad", ["2024/01/01", "yesterday"])
def test_historical_unparseable_start_time_raises_on_the_streaming_path(bad):
    # Arrange
    connector = _make_connector()
    options = {"symbol": "ETH", "start_time": bad}

    # Act / Assert: no silent empty batch that still moves the offset.
    with pytest.raises(ValueError, match="unparseable"):
        connector.get_partitions(TABLE, options, {}, {"cursor": INIT_TS})
    with pytest.raises(ValueError, match="unparseable"):
        connector.latest_offset(TABLE, options, {})


# --------------------------------------------------------------------------- #
# nft_metadata primary key
# --------------------------------------------------------------------------- #


def test_nft_metadata_without_contract_block_keeps_contract_address(monkeypatch):
    # Arrange: a response with no ``contract`` block.
    monkeypatch.setattr(
        alchemy_module, "api_call", RecordingApi([{"tokenId": "7", "name": "Seven"}])
    )
    options = {"contract_address": "0xC", "token_id": "7"}

    # Act
    (row,) = list(_make_connector().read_table("nft_metadata", {}, options)[0])

    # Assert
    assert row["contract_address"] == "0xC"
    assert row["contract"] == {"address": "0xC"}


# --------------------------------------------------------------------------- #
# Credentials: NFT v3 in a header, Prices / Portfolio in the documented path
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    ("table", "options"),
    [
        ("nfts_by_wallet", {"wallet_address": WALLET}),
        ("nft_metadata", {"contract_address": "0xC", "token_id": "1"}),
        ("nft_contract_metadata", {"contract_address": "0xC"}),
        ("nft_floor_prices", {"contract_address": "0xC"}),
    ],
)
def test_nft_v3_calls_send_the_key_in_a_header_not_the_url(monkeypatch, table, options):
    # Arrange
    fake = RecordingApi(
        [
            {
                "ownedNfts": [],
                "pageKey": None,
                "tokenId": "1",
                "address": "0xC",
                "contract": {"address": "0xC"},
            }
        ]
    )
    monkeypatch.setattr(alchemy_module, "api_call", fake)

    # Act
    list(_make_connector().read_table(table, {}, options)[0])

    # Assert
    call = fake.calls[0]
    assert API_KEY not in call["url"]
    assert call["url"].startswith("https://eth-mainnet.g.alchemy.com/nft/v3/")
    assert call["headers"] == {"Authorization": f"Bearer {API_KEY}"}


def test_prices_calls_keep_the_documented_key_in_path_and_no_auth_header(monkeypatch):
    # Arrange
    fake = RecordingApi([{"data": []}])
    monkeypatch.setattr(alchemy_module, "api_call", fake)

    # Act
    _make_connector().read_table("token_prices_by_symbol", {}, {"symbols": "ETH"})

    # Assert
    call = fake.calls[0]
    assert f"/prices/v1/{API_KEY}/" in call["url"]
    assert not call["headers"]


def test_redaction_hides_the_path_key_but_keeps_nft_method_names():
    # Act
    prices = alchemy_utils.redact_url(URL)
    nft = alchemy_utils.redact_url("https://eth-mainnet.g.alchemy.com/nft/v3/getNFTMetadata")

    # Assert
    assert API_KEY not in prices and "<redacted>" in prices
    assert nft.endswith("/nft/v3/getNFTMetadata")


# --------------------------------------------------------------------------- #
# HTTP errors
# --------------------------------------------------------------------------- #


def test_429_with_retry_after_is_retried_after_the_server_wait(monkeypatch):
    # Arrange
    responses = [_response(429, {"Retry-After": "3"}), _response(200)]
    session = requests.Session()
    monkeypatch.setattr(session, "get", lambda *a, **k: responses.pop(0))
    sleeps: list[float] = []
    monkeypatch.setattr(alchemy_utils.time, "sleep", sleeps.append)

    # Act
    body = alchemy_utils.api_call(session, "GET", URL, "token_prices_by_symbol")

    # Assert: Retry-After plus up to 1s of jitter.
    assert body == {}
    assert not responses
    assert len(sleeps) == 1 and 3.0 <= sleeps[0] <= 4.0


@pytest.mark.parametrize("status", [401, 403])
def test_auth_error_names_the_api_key_option(monkeypatch, status):
    # Arrange
    response = _response(status)
    monkeypatch.setattr(alchemy_utils, "request_with_retry", lambda *a, **k: response)

    # Act / Assert
    with pytest.raises(RuntimeError, match="api_key") as excinfo:
        alchemy_utils.api_call(requests.Session(), "GET", URL, "token_prices_by_symbol")
    assert API_KEY not in str(excinfo.value)


# --------------------------------------------------------------------------- #
# Option validation
# --------------------------------------------------------------------------- #


def _read_historical(connector, options):
    """Single-driver historical read (uses interval and max_records_per_batch)."""
    return connector.read_table(TABLE, {}, options)


def _stream_historical(connector, options):
    """Streaming path (uses partition_days and max_records_per_batch)."""
    end = connector.latest_offset(TABLE, options, {})
    return connector.get_partitions(TABLE, options, {}, end)


def _fetch_historical(connector, options):
    """One request (uses with_market_data)."""
    return connector._fetch_token_prices_historical(  # pylint: disable=protected-access
        options, start_time="2026-05-01T00:00:00+00:00", end_time="2026-05-02T00:00:00+00:00"
    )


@pytest.mark.parametrize(
    ("key", "value", "entry"),
    [
        ("max_records_per_batch", "50k", _read_historical),
        ("max_records_per_batch", "0", _stream_historical),
        ("partition_days", "7d", _stream_historical),
        ("partition_days", "-1", _stream_historical),
        ("interval", "15m", _read_historical),
        ("with_market_data", "yes", _fetch_historical),
    ],
)
def test_bad_historical_option_raises_naming_it(monkeypatch, key, value, entry):
    # Arrange
    if entry is not _fetch_historical:
        _patch_inclusive_fetch(monkeypatch)
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi([{"data": []}]))
    options = {"symbol": "ETH", "start_time": "2026-05-01T00:00:00+00:00", key: value}

    # Act / Assert
    with pytest.raises(ValueError, match=key):
        entry(_make_connector(), options)


@pytest.mark.parametrize("value", ["abc", "0"])
def test_bad_page_size_raises_naming_it(monkeypatch, value):
    # Arrange
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransfersApi([]))

    # Act / Assert
    with pytest.raises(ValueError, match="page_size"):
        _make_connector().read_table(
            "wallet_transfers", {}, {"wallet_address": WALLET, "page_size": value}
        )


def test_partition_days_above_the_interval_maximum_is_reduced_with_a_warning(caplog):
    # Arrange: 1h interval allows at most 30 days per request.
    options = {"symbol": "ETH", "interval": "1h", "partition_days": "90"}

    # Act
    with caplog.at_level("WARNING", logger=alchemy_module.__name__):
        days = alchemy_module._historical_partition_days(options)  # pylint: disable=protected-access

    # Assert
    assert days == 30
    assert "partition_days=90" in caplog.text


# --------------------------------------------------------------------------- #
# Offsets never move backward, end_time, NATIVE, redaction and guards
# --------------------------------------------------------------------------- #


def test_historical_offset_never_moves_backward_on_an_earlier_end_time(monkeypatch):
    # Arrange: a stored cursor after the new end_time.
    _patch_inclusive_fetch(monkeypatch)
    options = {"symbol": "ETH", "end_time": "2026-05-01T00:00:00+00:00"}
    start = {"cursor": "2026-05-10T00:00:00+00:00"}
    connector = _make_connector()

    # Act
    stream_end = connector.latest_offset(TABLE, options, start)
    rows, batch_end = connector.read_table(TABLE, start, options)

    # Assert: both paths keep the stored offset and read nothing.
    assert stream_end == start
    assert batch_end == start
    assert not list(rows)


def test_historical_streaming_backfill_with_end_time_then_continues(monkeypatch):
    # Arrange
    _patch_inclusive_fetch(monkeypatch)
    backfill = {
        "symbol": "ETH",
        "start_time": "2026-05-01T00:00:00+00:00",
        "end_time": "2026-05-10T00:00:00+00:00",
    }

    # Act: a streaming backfill, then streaming without end_time.
    first_rows, first_offsets = _stream(_make_connector(), backfill)
    later_options = {k: v for k, v in backfill.items() if k != "end_time"}
    connector = _make_connector()
    start = first_offsets[-1]
    end = connector.latest_offset(TABLE, later_options, start)
    later_rows = [
        r
        for p in connector.get_partitions(TABLE, later_options, start, end)
        for r in connector.read_partition(TABLE, p, later_options)
    ]

    # Assert
    assert first_offsets[-1]["cursor"] == "2026-05-10T00:00:00+00:00"
    stamps = [r["timestamp"] for r in first_rows + later_rows]
    assert len(stamps) == len(set(stamps)) == 20


@pytest.mark.parametrize("bad", ["2025/06/30", "soon"])
def test_unparseable_end_time_raises(bad):
    # Arrange
    options = {"symbol": "ETH", "start_time": "2026-05-01T00:00:00+00:00", "end_time": bad}

    # Act / Assert: on both paths, before the cursor can move to now.
    with pytest.raises(ValueError, match="end_time"):
        _make_connector().latest_offset(TABLE, options, {})
    with pytest.raises(ValueError, match="end_time"):
        _make_connector().read_table(TABLE, {}, options)


@pytest.mark.parametrize("table", ["tokens_by_wallet", "token_balances_by_wallet"])
@pytest.mark.parametrize("native", [None, ""])
def test_native_token_address_becomes_the_sentinel(monkeypatch, table, native):
    # Arrange
    page = {"data": {"tokens": [{"tokenAddress": native, "network": "eth-mainnet"}]}}
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi([page]))

    # Act
    (row,) = list(_make_connector().read_table(table, {}, {"wallet_address": WALLET})[0])

    # Assert: tokenAddress is part of the primary key, so never null.
    # The literal: tokenAddress is part of the key on two tables, so a
    # changed value would need a full refresh.
    assert row["tokenAddress"] == "NATIVE"


def test_nft_floor_prices_rejects_a_network_other_than_eth_mainnet(monkeypatch):
    # Arrange
    monkeypatch.setattr(alchemy_module, "api_call", RecordingApi([{}]))

    # Act / Assert
    with pytest.raises(ValueError, match="eth-mainnet"):
        _make_connector(network="polygon-mainnet").read_table(
            "nft_floor_prices", {}, {"contract_address": "0xC"}
        )


def test_every_key_in_path_url_is_redacted():
    # Arrange
    paths = {**alchemy_module.PORTFOLIO_PATHS, **alchemy_module.PRICES_PATHS}

    # Act / Assert
    for table, path in paths.items():
        url = f"https://api.g.alchemy.com{path.format(api_key=API_KEY)}"
        redacted = alchemy_utils.redact_url(url)
        assert API_KEY not in redacted, table
        assert "<redacted>" in redacted, table


def test_skipped_transfers_are_counted_in_one_warning(monkeypatch, caplog):
    # Arrange: two transfers without a uniqueId, one good one.
    bad = [{**_transfer(s), "uniqueId": None} for s in (1, 2)]
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransfersApi(bad + [_transfer(3)]))

    # Act
    with caplog.at_level("WARNING", logger=alchemy_module.__name__):
        records, _ = _make_connector().read_table(
            "wallet_transfers", {}, {"wallet_address": WALLET}
        )

    # Assert
    assert len(list(records)) == 1
    skipped = [r for r in caplog.records if "Skipped" in r.getMessage()]
    assert len(skipped) == 1 and "Skipped 2" in skipped[0].getMessage()


# --------------------------------------------------------------------------- #
# First run with nothing to read, partition_days on read_table, missing keys,
# skipped-transfer warnings
# --------------------------------------------------------------------------- #


def test_an_empty_first_run_saves_no_cursor_so_the_next_run_reads_the_start_point(monkeypatch):
    # Arrange: on the first run start_time is the end of the sync.
    _patch_inclusive_fetch(monkeypatch)
    options = {"symbol": "ETH", "start_time": INIT_TS, "partition_days": "1"}
    first = _make_connector()

    # Act: both paths of the first run, then a run two days later.
    first_end = first.latest_offset(TABLE, options, {})
    first_rows, first_offset = first.read_table(TABLE, {}, options)
    later = _make_connector()
    later._init_ts = "2026-05-22T00:00:00+00:00"  # pylint: disable=protected-access
    rows, _ = _stream(later, options)

    # Assert: no cursor was saved, so the point at start_time is read.
    assert first_end == {} and first_offset == {} and not list(first_rows)
    assert rows[0]["timestamp"] == INIT_TS


def test_read_table_uses_partition_days_for_its_windows(monkeypatch):
    # Arrange: 1-day windows of one daily point; a cap of 3 records.
    _patch_inclusive_fetch(monkeypatch)
    options = {
        "symbol": "ETH",
        "start_time": "2026-05-01T00:00:00+00:00",
        "partition_days": "1",
        "max_records_per_batch": "3",
    }

    # Act
    _, offset = _make_connector().read_table(TABLE, {}, options)

    # Assert: three 1-day windows in the first batch.
    assert offset == {"cursor": "2026-05-04T00:00:00+00:00", "start": options["start_time"]}


@pytest.mark.parametrize(
    ("table", "options", "body"),
    [
        ("token_prices_by_symbol", {"symbols": "ETH"}, {"error": "x"}),
        ("token_prices_by_address", {"addresses": "eth-mainnet:0xabc"}, {}),
        ("tokens_by_wallet", {"wallet_address": WALLET}, {}),
        ("nfts_by_wallet", {"wallet_address": WALLET}, {"totalCount": 0}),
        (
            "token_prices_historical",
            {"symbol": "ETH", "start_time": "2026-05-01T00:00:00+00:00"},
            {"symbol": "ETH", "currency": "usd"},
        ),
    ],
)
def test_a_200_without_its_data_key_raises_naming_the_table(monkeypatch, table, options, body):
    # Arrange
    monkeypatch.setattr(alchemy_module, "api_call", lambda *_a, **_k: body)

    # Act / Assert: never read as an empty page that would clear a snapshot.
    with pytest.raises(RuntimeError, match=table):
        records, _ = _make_connector().read_table(table, {}, options)
        list(records)


def test_skipped_transfers_are_logged_with_wallet_and_network_even_on_error(monkeypatch, caplog):
    # Arrange: one row without a timestamp, then two rows out of order.
    page = {
        "transfers": [
            {"uniqueId": "no-time"},
            _transfer(20),
            _transfer(10),
        ],
        "pageKey": None,
    }
    monkeypatch.setattr(alchemy_module, "api_call", lambda *_a, **_k: page)

    # Act
    with caplog.at_level("WARNING"), pytest.raises(RuntimeError, match="out of order"):
        _make_connector().read_table("wallet_transfers", {}, {"wallet_address": WALLET})

    # Assert
    assert "Skipped 1 wallet_transfers" in caplog.text
    assert WALLET in caplog.text and "eth-mainnet" in caplog.text



# --------------------------------------------------------------------------- #
# nft_collections_by_wallet key, NFT request params, transfer direction,
# latest_offset on other tables
# --------------------------------------------------------------------------- #


def test_a_collection_without_a_contract_address_raises(monkeypatch):
    # Arrange: ``contract_address`` is part of the key, and a wallet read
    # has no request contract to fall back to.
    page = {"data": {"contracts": [{"contract": {"name": "No address"}}], "pageKey": None}}
    monkeypatch.setattr(alchemy_module, "api_call", lambda *_a, **_k: page)

    # Act / Assert
    with pytest.raises(RuntimeError, match="without a contract address"):
        list(
            _make_connector().read_table(
                "nft_collections_by_wallet", {}, {"wallet_address": WALLET}
            )[0]
        )


@pytest.mark.parametrize(
    ("table", "options", "param", "value"),
    [
        (
            "nft_metadata",
            {"contract_address": "0xC", "token_id": "7", "token_type": "ERC1155"},
            "tokenType",
            "ERC1155",
        ),
        (
            "nft_floor_prices",
            {"contract_address": "0xC", "collection_slug": "boredapeyachtclub"},
            "collectionSlug",
            "boredapeyachtclub",
        ),
    ],
)
def test_nft_options_reach_the_request(monkeypatch, table, options, param, value):
    # Arrange
    sent: list[dict] = []

    def fake(_session, _method, _url, _label, *, params=None, headers=None, json_body=None):
        del headers, json_body
        sent.append(dict(params or {}))
        return {"tokenId": "7", "openSea": {}, "looksRare": {}}

    monkeypatch.setattr(alchemy_module, "api_call", fake)

    # Act
    list(_make_connector().read_table(table, {}, options)[0])

    # Assert
    assert sent[0][param] == value


@pytest.mark.parametrize("direction", ["from", "to"])
def test_a_non_default_transfer_direction_is_sent(monkeypatch, direction):
    # Arrange
    fake = FakeTransfersApi([])
    monkeypatch.setattr(alchemy_module, "api_call", fake)

    # Act
    _make_connector().read_table(
        "wallet_transfers", {}, {"wallet_address": WALLET, "direction": direction}
    )

    # Assert
    assert fake.calls[0]["direction"] == direction


def test_an_invalid_transfer_direction_raises(monkeypatch):
    # Arrange
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransfersApi([]))

    # Act / Assert
    with pytest.raises(ValueError, match="direction"):
        _make_connector().read_table(
            "wallet_transfers", {}, {"wallet_address": WALLET, "direction": "sideways"}
        )


def test_latest_offset_rejects_a_table_that_is_not_partitioned():
    # Act / Assert: the same answer as get_partitions.
    with pytest.raises(NotImplementedError, match="tokens_by_wallet"):
        _make_connector().latest_offset("tokens_by_wallet", {}, {})


# --------------------------------------------------------------------------- #
# Network slug, NFT contract key, transfer start_time, direction
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("network", ["attacker.example?x=", "eth-mainnet/../x", "ETH MAINNET"])
def test_a_network_that_is_not_a_slug_is_rejected(network):
    # Act / Assert: the network is part of the host that gets the Bearer key.
    with pytest.raises(ValueError, match="network"):
        AlchemyLakeflowConnect({"api_key": API_KEY, "network": network})


def test_an_nft_without_a_contract_address_raises(monkeypatch):
    # Arrange
    monkeypatch.setattr(
        alchemy_module, "api_call", lambda *_a, **_k: {"ownedNfts": [{"tokenId": "1"}]}
    )

    # Act / Assert
    with pytest.raises(RuntimeError, match="without a contract address"):
        list(_make_connector().read_table("nfts_by_wallet", {}, {"wallet_address": WALLET})[0])


def test_an_unparseable_transfer_start_time_raises(monkeypatch):
    # Arrange
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransfersApi([]))

    # Act / Assert
    with pytest.raises(ValueError, match="start_time"):
        _make_connector().read_table(
            "wallet_transfers", {}, {"wallet_address": WALLET, "start_time": "2026/12/01"}
        )


def test_an_empty_direction_means_both(monkeypatch):
    # Arrange
    fake = FakeTransfersApi([])
    monkeypatch.setattr(alchemy_module, "api_call", fake)

    # Act
    _make_connector().read_table("wallet_transfers", {}, {"wallet_address": WALLET, "direction": ""})

    # Assert
    assert fake.calls[0]["direction"] == "both"
