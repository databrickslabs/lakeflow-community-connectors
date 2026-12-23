"""Focused tests for Alchemy paging, capping, time handling, and errors.

The simulator-backed suite (``test_alchemy_lakeflow_connect.py``) serves
every endpoint as a single page and ignores POST bodies, so the
``wallet_transfers`` cursor walk, ``max_records_per_batch``, partial
failures, and the historical-prices window walk are never exercised
there.  These tests patch ``api_call`` (or a fetcher) with fakes.
"""

from datetime import datetime, timedelta, timezone

import pytest
import requests

from databricks.labs.community_connector.sources.alchemy import alchemy as alchemy_module
from databricks.labs.community_connector.sources.alchemy import alchemy_utils
from databricks.labs.community_connector.sources.alchemy.alchemy import AlchemyLakeflowConnect

API_KEY = "simulator-fake-key"
INIT_TS = "2026-05-20T00:00:00+00:00"
WALLET = "0x0000000000000000000000000000000000000001"
MAX_BATCHES = 100
MAX_API_CALLS = 500


def _make_connector(network: str = "eth-mainnet") -> AlchemyLakeflowConnect:
    connector = AlchemyLakeflowConnect({"api_key": API_KEY, "network": network})
    connector._init_ts = INIT_TS  # pylint: disable=protected-access
    return connector


def _transfer(second: int, n: int = 0, network: str = "eth-mainnet") -> dict:
    """A transfer at 2026-05-01 + ``second`` seconds; ``n`` separates ties."""
    stamp = datetime(2026, 5, 1, tzinfo=timezone.utc) + timedelta(seconds=second)
    return {
        "network": network,
        "uniqueId": f"0x{second:06d}{n:02d}:log:{n}",
        "hash": f"0x{second:06d}{n:02d}",
        "blockNum": hex(1_000 + second),
        "blockTimestamp": stamp.isoformat().replace("+00:00", ".000Z"),
        "category": "erc20",
        "from": WALLET,
        "to": "0x0000000000000000000000000000000000000002",
        "fungible": {"rawValue": "0x1", "value": 1.0, "decimals": 18, "asset": "TKN"},
    }


class FakeTransfersApi:
    """Mimics ``transfers/by-address``: asc order, inclusive bounds, ``pageKey``."""

    def __init__(self, transfers: list[dict], partial_errors: list | None = None) -> None:
        self.transfers = sorted(transfers, key=lambda t: t["blockTimestamp"])
        self.partial_errors = list(partial_errors or [])
        self.calls: list[dict] = []

    def __call__(self, _session, _method, _url, label, *, params=None, json_body=None):
        del params
        assert label == "wallet_transfers"
        self.calls.append(dict(json_body))
        if len(self.calls) > MAX_API_CALLS:
            raise AssertionError("wallet_transfers walk is not making progress")
        if self.partial_errors:
            return {"transfers": [], "pageKey": None, "error": self.partial_errors.pop(0)}
        low = _parse(json_body.get("fromTimestamp"))
        high = _parse(json_body.get("toTimestamp"))
        matching = [
            t
            for t in self.transfers
            if (low is None or _parse(t["blockTimestamp"]) >= low)
            and (high is None or _parse(t["blockTimestamp"]) <= high)
        ]
        start = int(json_body.get("pageKey") or 0)
        size = int(json_body.get("maxCount", 100))
        more = start + size < len(matching)
        return {
            "transfers": matching[start : start + size],
            "pageKey": str(start + size) if more else None,
        }


def _parse(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value.replace("Z", "+00:00")) if value else None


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


def _ids(rows: list[dict]) -> list[str]:
    return [r["uniqueId"] for r in rows]


# --------------------------------------------------------------------------- #
# wallet_transfers
# --------------------------------------------------------------------------- #

TRANSFER_OPTIONS = {"wallet_address": WALLET}


def test_wallet_transfers_reads_every_page(monkeypatch):
    # Arrange: 12 transfers over 3 pages.
    transfers = [_transfer(s) for s in range(12)]
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransfersApi(transfers))

    # Act
    rows, _ = _drain(_make_connector(), "wallet_transfers", {**TRANSFER_OPTIONS, "page_size": "5"})

    # Assert
    assert _ids(rows) == [t["uniqueId"] for t in transfers]


@pytest.mark.parametrize("cap", ["2", "3", "7"])
def test_wallet_transfers_capped_batches_emit_each_once_and_advance(monkeypatch, cap):
    # Arrange: groups of 3 transfers share a timestamp, so caps of 2 and
    # 7 cut through the middle of a timestamp.
    transfers = [_transfer(s, n) for s in range(5) for n in range(3)]
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransfersApi(transfers))
    connector = _make_connector()
    options = {**TRANSFER_OPTIONS, "page_size": "4", "max_records_per_batch": cap}

    # Act
    rows: list[dict] = []
    offset: dict = {}
    for _ in range(MAX_BATCHES):
        records, next_offset = connector.read_table("wallet_transfers", offset, options)
        batch = list(records)
        if next_offset == offset:
            assert not batch
            break
        assert 0 < len(batch) <= int(cap)
        rows.extend(batch)
        offset = next_offset

    # Assert
    ids = _ids(rows)
    assert len(ids) == len(set(ids)) == len(transfers)


def test_wallet_transfers_next_sync_returns_only_new_transfers(monkeypatch):
    # Arrange: drain, then new transfers land before the next trigger.
    transfers = [_transfer(s) for s in range(6)]
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransfersApi(transfers))
    _, offset = _drain(_make_connector(), "wallet_transfers", TRANSFER_OPTIONS)
    newer = [_transfer(s) for s in range(6, 9)]
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransfersApi(transfers + newer))

    # Act
    rows, _ = _drain(_make_connector(), "wallet_transfers", TRANSFER_OPTIONS, start_offset=offset)

    # Assert
    assert _ids(rows) == [t["uniqueId"] for t in newer]


def test_wallet_transfers_excludes_transfers_after_init_cap(monkeypatch):
    # Arrange: 30 days after 2026-05-01 is past INIT_TS (2026-05-20).
    transfers = [_transfer(1), _transfer(30 * 86_400)]
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransfersApi(transfers))

    # Act
    rows, _ = _drain(_make_connector(), "wallet_transfers", TRANSFER_OPTIONS)

    # Assert
    assert _ids(rows) == [transfers[0]["uniqueId"]]


def test_wallet_transfers_request_is_ascending_and_bounded(monkeypatch):
    # Arrange
    fake = FakeTransfersApi([])
    monkeypatch.setattr(alchemy_module, "api_call", fake)
    options = {**TRANSFER_OPTIONS, "start_time": "2026-05-01T00:00:00Z"}

    # Act
    _make_connector().read_table("wallet_transfers", {}, options)

    # Assert
    body = fake.calls[0]
    assert body["order"] == "asc"
    assert body["toTimestamp"] == INIT_TS
    assert body["fromTimestamp"] == "2026-05-01T00:00:00Z"
    assert body["networks"] == ["eth-mainnet"]
    assert body["direction"] == "both"
    assert body["maxCount"] == 100


@pytest.mark.parametrize(
    ("network", "expected_network", "has_internal", "has_specialnft"),
    [
        ("eth-mainnet", "eth-mainnet", True, True),
        ("opt-mainnet", "opt-mainnet", False, False),
        ("polygon-mainnet", "matic-mainnet", True, False),
    ],
)
def test_wallet_transfers_default_categories_follow_network_support(
    monkeypatch, network, expected_network, has_internal, has_specialnft
):
    # Arrange
    fake = FakeTransfersApi([])
    monkeypatch.setattr(alchemy_module, "api_call", fake)

    # Act
    _make_connector(network).read_table("wallet_transfers", {}, TRANSFER_OPTIONS)

    # Assert
    body = fake.calls[0]
    assert body["networks"] == [expected_network]
    assert ("internal" in body["category"]) is has_internal
    assert ("specialnft" in body["category"]) is has_specialnft
    assert {"external", "erc20", "erc721", "erc1155"} <= set(body["category"])


def test_wallet_transfers_rejects_unavailable_category_and_network():
    # Act / Assert
    with pytest.raises(ValueError, match="internal"):
        _make_connector("opt-mainnet").read_table(
            "wallet_transfers", {}, {**TRANSFER_OPTIONS, "categories": "erc20,internal"}
        )
    with pytest.raises(ValueError, match="does not support network"):
        _make_connector("sol-mainnet").read_table("wallet_transfers", {}, TRANSFER_OPTIONS)


def test_wallet_transfers_retries_partial_timeouts(monkeypatch):
    # Arrange: one partial timeout, then a full response.
    timeout = {
        "message": "x",
        "partialErrors": [{"network": "eth-mainnet", "state": "timeout", "message": "x"}],
    }
    fake = FakeTransfersApi([_transfer(1)], partial_errors=[timeout])
    monkeypatch.setattr(alchemy_module, "api_call", fake)
    monkeypatch.setattr(alchemy_module.time, "sleep", lambda _s: None)

    # Act
    rows, _ = _drain(_make_connector(), "wallet_transfers", TRANSFER_OPTIONS)

    # Assert
    assert len(rows) == 1


def test_wallet_transfers_raises_when_partial_errors_persist(monkeypatch):
    # Arrange
    failure = {
        "message": "x",
        "partialErrors": [{"network": "eth-mainnet", "state": "error", "message": "x"}],
    }
    monkeypatch.setattr(
        alchemy_module, "api_call", FakeTransfersApi([_transfer(1)], [failure] * 10)
    )
    monkeypatch.setattr(alchemy_module.time, "sleep", lambda _s: None)

    # Act / Assert: the offset must not move past the missing network.
    with pytest.raises(RuntimeError, match="partial failure"):
        _make_connector().read_table("wallet_transfers", {}, TRANSFER_OPTIONS)


def test_wallet_transfers_unsupported_partial_error_raises_value_error(monkeypatch):
    # Arrange
    unsupported = {
        "message": "x",
        "partialErrors": [{"network": "eth-mainnet", "state": "unsupported", "message": "x"}],
    }
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransfersApi([], [unsupported]))

    # Act / Assert
    with pytest.raises(ValueError, match="unsupported"):
        _make_connector().read_table("wallet_transfers", {}, TRANSFER_OPTIONS)


def test_wallet_transfers_out_of_order_page_raises(monkeypatch):
    # Arrange: a server that ignores order=asc.
    def descending(*_args, **_kwargs):
        return {"transfers": [_transfer(5), _transfer(1)], "pageKey": None}

    monkeypatch.setattr(alchemy_module, "api_call", descending)

    # Act / Assert
    with pytest.raises(RuntimeError, match="out of order"):
        _make_connector().read_table("wallet_transfers", {}, TRANSFER_OPTIONS)


def test_wallet_transfers_default_cap_bounds_a_batch(monkeypatch):
    # Arrange
    monkeypatch.setattr(alchemy_module, "TRANSFERS_DEFAULT_MAX_RECORDS", 4)
    monkeypatch.setattr(
        alchemy_module, "api_call", FakeTransfersApi([_transfer(s) for s in range(10)])
    )

    # Act
    records, _ = _make_connector().read_table("wallet_transfers", {}, TRANSFER_OPTIONS)

    # Assert
    assert len(list(records)) == 4


def test_wallet_transfers_parse_hex_block_number(monkeypatch):
    # Arrange
    monkeypatch.setattr(alchemy_module, "api_call", FakeTransfersApi([_transfer(7)]))

    # Act
    records, _ = _make_connector().read_table("wallet_transfers", {}, TRANSFER_OPTIONS)
    (row,) = list(records)

    # Assert
    assert row["blockNum"] == hex(1_007)
    assert row["blockNumber"] == 1_007
    assert row["address"] == WALLET


# --------------------------------------------------------------------------- #
# token_prices_historical
# --------------------------------------------------------------------------- #


def _inclusive_daily_points(start: str, end: str) -> list[dict]:
    """Daily points in ``[start, end]``: the live API includes both bounds.

    The 2026-12-09 live cassette shows a ``2024-01-01T00:00Z`` ..
    ``2024-01-02T00:00Z`` request returning points at both timestamps.
    """
    cursor = datetime.fromisoformat(start)
    stop = datetime.fromisoformat(end)
    points = []
    while cursor <= stop:
        points.append({"symbol": "ETH", "timestamp": cursor.isoformat(), "value": "1"})
        cursor += timedelta(days=1)
    return points


def _patch_inclusive_fetch(monkeypatch) -> None:
    def fake_fetch(_self, _options, *, start_time, end_time):
        return _inclusive_daily_points(start_time, end_time)

    monkeypatch.setattr(AlchemyLakeflowConnect, "_fetch_token_prices_historical", fake_fetch)


HISTORICAL_START = "2026-02-19T00:00:00+00:00"
# Daily points from HISTORICAL_START through INIT_TS, both included.
HISTORICAL_POINT_COUNT = 91


def test_historical_read_table_emits_each_boundary_point_once(monkeypatch):
    # Arrange: 1h interval -> 30-day windows, so windows share boundaries.
    _patch_inclusive_fetch(monkeypatch)
    options = {"symbol": "ETH", "interval": "1h", "start_time": HISTORICAL_START}

    # Act
    rows, _ = _drain(_make_connector(), "token_prices_historical", options)

    # Assert
    stamps = [r["timestamp"] for r in rows]
    assert len(stamps) == len(set(stamps)) == HISTORICAL_POINT_COUNT
    assert stamps[0] == HISTORICAL_START


def test_historical_read_table_cap_resume_emits_each_point_once(monkeypatch):
    # Arrange: the cap ends a batch on a window boundary; the next batch
    # resumes from that boundary.
    _patch_inclusive_fetch(monkeypatch)
    options = {
        "symbol": "ETH",
        "interval": "1h",
        "start_time": HISTORICAL_START,
        "max_records_per_batch": "10",
    }

    # Act
    rows, final_offset = _drain(_make_connector(), "token_prices_historical", options)

    # Assert
    stamps = [r["timestamp"] for r in rows]
    assert len(stamps) == len(set(stamps)) == HISTORICAL_POINT_COUNT
    assert final_offset == {"cursor": INIT_TS}


def test_historical_partitions_emit_each_boundary_point_once(monkeypatch):
    # Arrange
    _patch_inclusive_fetch(monkeypatch)
    connector = _make_connector()
    options = {"symbol": "ETH", "interval": "1h", "start_time": HISTORICAL_START}

    # Act
    partitions = connector.get_partitions("token_prices_historical", options)
    stamps = [
        row["timestamp"]
        for part in partitions
        for row in connector.read_partition("token_prices_historical", part, options)
    ]

    # Assert
    assert len(partitions) > 1
    assert len(stamps) == len(set(stamps)) == HISTORICAL_POINT_COUNT
    assert stamps[0] == HISTORICAL_START


def test_historical_streaming_partitions_skip_the_previous_end_offset(monkeypatch):
    # Arrange: the previous micro-batch already emitted the point at its
    # end offset, which is this batch's start offset.
    _patch_inclusive_fetch(monkeypatch)
    connector = _make_connector()
    options = {"symbol": "ETH", "interval": "1h", "start_time": HISTORICAL_START}
    previous_end = "2026-04-01T00:00:00+00:00"

    # Act
    partitions = connector.get_partitions(
        "token_prices_historical",
        options,
        start_offset={"cursor": previous_end},
        end_offset={"cursor": INIT_TS},
    )
    stamps = [
        row["timestamp"]
        for part in partitions
        for row in connector.read_partition("token_prices_historical", part, options)
    ]

    # Assert
    assert previous_end not in stamps
    assert len(stamps) == len(set(stamps))
    assert stamps[-1] == INIT_TS


@pytest.mark.parametrize("start_time", ["2026-05-01T00:00:00", "2026-05-01T00:00:00Z"])
def test_historical_accepts_offset_less_and_z_times(monkeypatch, start_time):
    # Arrange
    _patch_inclusive_fetch(monkeypatch)
    connector = _make_connector()
    options = {"symbol": "ETH", "interval": "1d", "start_time": start_time}

    # Act
    partitions = connector.get_partitions("token_prices_historical", options)
    rows, _ = _drain(connector, "token_prices_historical", options)

    # Assert: offset-less values are read as UTC.
    assert partitions[0]["start"].startswith("2026-05-01T00:00:00+00:00")
    assert len(rows) == 20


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

    def fake_api_call(
        _session, _method, _url, _label, *, params=None, json_body=None, headers=None
    ):
        del headers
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
