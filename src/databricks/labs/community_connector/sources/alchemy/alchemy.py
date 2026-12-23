"""Alchemy Lakeflow connector.

Wraps three Alchemy API families behind a single ``LakeflowConnect``
implementation: Portfolio (POST, body-network), Prices (mixed
GET/POST), and NFT API v3 (GET, subdomain-network).

See ``alchemy_api_doc.md`` for endpoint details, CU costs, and the
beta status of ``wallet_transfers`` (Transfers By Wallet).

This connector implements ``SupportsPartitionedStream`` because one
table (``token_prices_historical``) supports range queries and
benefits from parallel reads over time windows.  All other tables
opt out of partitioned reads via ``is_partitioned`` and fall back to
the single-driver ``read_table`` path.
"""

import logging
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import (
    LakeflowConnect,
    SupportsPartitionedStream,
)
from databricks.labs.community_connector.sources.alchemy.alchemy_schemas import (
    DEFAULT_NETWORK,
    ETH_MAINNET_ONLY_TABLES,
    NFT_V3_PATHS,
    PORTFOLIO_PATHS,
    PRICES_PATHS,
    SUPPORTED_TABLES,
    TABLE_METADATA,
    TABLE_SCHEMAS,
    TRANSFERS_CATEGORIES,
    TRANSFERS_DEFAULT_MAX_RECORDS,
    HISTORICAL_DEFAULT_MAX_RECORDS,
    TRANSFERS_DEFAULT_PAGE_SIZE,
    TRANSFERS_DIRECTIONS,
    TRANSFERS_INTERNAL_NETWORKS,
    TRANSFERS_NETWORK_ALIASES,
    TRANSFERS_NETWORKS,
    TRANSFERS_PARTIAL_ERROR_RETRIES,
    TRANSFERS_SPECIALNFT_NETWORKS,
)
from databricks.labs.community_connector.sources.alchemy.alchemy_utils import (
    api_call,
    normalise_contract,
    normalise_native_token_address,
    normalise_nft_record,
    parse_csv_option,
    parse_max_records,
    parse_int_option,
    require_option,
    scrub_key,
)


_LOG = logging.getLogger(__name__)


PORTFOLIO_PRICES_HOST = "https://api.g.alchemy.com"


def _nft_v3_base_url(network: str) -> str:
    """Return the NFT v3 host for a given network (subdomain-routed)."""
    return f"https://{network}.g.alchemy.com"


# Default historical interval window per Alchemy's documented limits.
# See alchemy_api_doc.md: 5m → 7d, 1h → 30d, 1d → 365d.
_HISTORICAL_INTERVAL_DAYS = {"5m": 7, "1h": 30, "1d": 365}
# Price points per day for each interval, used to size micro-batches.
_HISTORICAL_POINTS_PER_DAY = {"5m": 288, "1h": 24, "1d": 1}
_DEFAULT_INTERVAL = "1d"
NFTS_DEFAULT_PAGE_SIZE = 100
# getNFTsForOwner serves at most 100 NFTs per page.
NFTS_MAX_PAGE_SIZE = 100

# Tables a batch read pages across ``read_table`` calls for.
INCREMENTAL_TABLES = frozenset(
    name for name, meta in TABLE_METADATA.items() if meta["ingestion_type"] != "snapshot"
)


def _interval(table_options: dict[str, str]) -> str:
    """The historical ``interval`` option (``5m`` / ``1h`` / ``1d``, default ``1d``)."""
    interval = table_options.get("interval") or _DEFAULT_INTERVAL
    if interval not in _HISTORICAL_INTERVAL_DAYS:
        raise ValueError(
            f"Table option 'interval' must be one of {sorted(_HISTORICAL_INTERVAL_DAYS)}, "
            f"got {interval!r}"
        )
    return interval


def _with_market_data(table_options: dict[str, str]) -> bool:
    """The ``with_market_data`` option (``true`` / ``false``, default false)."""
    raw = (table_options.get("with_market_data") or "false").strip().lower()
    if raw not in ("true", "false"):
        raise ValueError(f"Table option 'with_market_data' must be true or false, got {raw!r}")
    return raw == "true"


def _interval_window_days(table_options: dict[str, str]) -> int:
    """Maximum days Alchemy serves in one historical request for the interval."""
    return _HISTORICAL_INTERVAL_DAYS[_interval(table_options)]


def _historical_partition_days(table_options: dict[str, str]) -> int:
    """Window size in days: ``partition_days``, capped at the interval maximum.

    Alchemy serves at most the interval's maximum window per request, so
    a larger value is reduced to it, with a warning.
    """
    max_days = _interval_window_days(table_options)
    days = parse_int_option(table_options, "partition_days", max_days)
    if days > max_days:
        _LOG.warning(
            "partition_days=%d is more than the %d-day maximum for interval %r; using %d",
            days,
            max_days,
            _interval(table_options),
            max_days,
        )
        return max_days
    return days


def _historical_max_records(table_options: dict[str, str]) -> int:
    """Records per micro-batch for ``token_prices_historical`` (default 10,000)."""
    return parse_max_records(table_options) or HISTORICAL_DEFAULT_MAX_RECORDS


def _historical_windows_per_batch(table_options: dict[str, str], days_per_window: int) -> int:
    """Whole windows that fit in one micro-batch under the record cap."""
    points_per_day = _HISTORICAL_POINTS_PER_DAY[_interval(table_options)]
    points_per_window = max(1, days_per_window * points_per_day)
    return max(1, _historical_max_records(table_options) // points_per_window)


def _historical_selector(table_options: dict[str, str]) -> tuple[str | None, str | None]:
    """The ``(symbol, contract_address)`` pair; exactly one must be set.

    With both set the request would go by symbol while rows were
    labelled with the contract address, so the pair is rejected.
    """
    symbol = table_options.get("symbol")
    address = table_options.get("contract_address")
    if symbol and address:
        raise ValueError(
            "token_prices_historical takes either 'symbol' or 'contract_address' "
            "in table_options, not both"
        )
    if not symbol and not address:
        raise ValueError(
            "token_prices_historical requires either 'symbol' or "
            "'contract_address' in table_options"
        )
    return symbol, address


def _require_start_before_end_time(table_options: dict[str, str]) -> None:
    """Raise when ``start_time`` is not before ``end_time`` (both given).

    Such a range has nothing to read, so a run would quietly save no
    offset and the table would stay empty.
    """
    start = _parse_iso(table_options.get("start_time"))
    end = _parse_iso(table_options.get("end_time"))
    if start is not None and end is not None and start >= end:
        raise ValueError(
            "token_prices_historical start_time must be before end_time, got "
            f"{table_options.get('start_time')!r} / {table_options.get('end_time')!r}"
        )


def _nfts_page_size(table_options: dict[str, str]) -> int:
    """``page_size`` for ``nfts_by_wallet``, capped at the API's 100."""
    size = parse_int_option(table_options, "page_size", NFTS_DEFAULT_PAGE_SIZE)
    if size > NFTS_MAX_PAGE_SIZE:
        _LOG.warning(
            "nfts_by_wallet page_size=%d is more than the API maximum of %d; using %d",
            size,
            NFTS_MAX_PAGE_SIZE,
            NFTS_MAX_PAGE_SIZE,
        )
        return NFTS_MAX_PAGE_SIZE
    return size


def _require_time_range(start: str | None, end: str | None) -> None:
    """Raise when the historical range bounds cannot be parsed."""
    if _parse_iso(start) is None or _parse_iso(end) is None:
        raise ValueError(
            "token_prices_historical has an unparseable start_time/end_time: "
            f"{start!r} / {end!r}"
        )


class AlchemyLakeflowConnect(LakeflowConnect, SupportsPartitionedStream):
    """LakeflowConnect implementation for Alchemy.

    Connection options:
        api_key  (required, secret) — Alchemy API key.
        network  (optional, default "eth-mainnet") — network applied
                 to every table on this connection. Databricks does
                 not permit table-level overrides of connection
                 parameters, so use one UC connection per network.

    Per-table options (read from ``table_options`` per call):
        wallet_address    — required for the four wallet-scoped tables.
        contract_address  — required for nft_metadata,
                            nft_contract_metadata, nft_floor_prices.
        token_id          — required for nft_metadata.
        symbols           — required for token_prices_by_symbol.
        addresses         — required for token_prices_by_address;
                            ``network:address`` pairs, comma-separated.
        symbol / contract_address
                           — for token_prices_historical: exactly one is
                             required (``ValueError`` if neither or both
                             are set).  ``contract_address`` is looked up
                             on the connection-level ``network``.
        start_time / end_time
                           — for token_prices_historical; ``start_time``
                             also bounds the first wallet_transfers sync.
        interval          — for token_prices_historical (5m, 1h, 1d).
        with_market_data  — for token_prices_historical (true/false).
        categories        — for wallet_transfers (comma-separated; default:
                            every category the network serves).
        direction         — for wallet_transfers (both / from / to).
        page_size         — page size for nfts_by_wallet and wallet_transfers.
        partition_days    — for token_prices_historical: window size in
                            days (default and maximum: the interval's
                            maximum window).
        token_type        — for nft_metadata (e.g. ERC721, ERC1155).
        collection_slug   — for nft_floor_prices, an optional OpenSea
                            slug sent with contract_address to
                            refine the lookup.
        max_records_per_batch
                           — admission control, honoured per microbatch
                             (wallet_transfers and token_prices_historical
                             default to 10,000).

    Keep this list in sync with ``external_options_allowlist`` in
    ``connector_spec.yaml``.
    """

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)

        api_key = options.get("api_key")
        if not api_key:
            raise ValueError("Alchemy connector requires 'api_key'")
        self._api_key = api_key
        self._default_network = options.get("network") or DEFAULT_NETWORK
        # The network becomes part of the NFT v3 hostname, which receives the
        # Bearer key, so only a plain network slug is accepted.
        if not _NETWORK_SLUG.fullmatch(self._default_network):
            raise ValueError(
                f"Alchemy connection option 'network' must look like 'eth-mainnet', "
                f"got {self._default_network!r}"
            )

        self._session = requests.Session()
        self._session.headers.update(
            {
                "Accept": "application/json",
                "Content-Type": "application/json",
            }
        )

        # Init-time cap.  Append tables clamp their returned cursor to
        # this value so Trigger.AvailableNow converges even when the
        # source has continuously-arriving new data (transfers /
        # historical prices).  A subsequent trigger creates a fresh
        # instance with a newer ``_init_ts`` and picks up the gap.
        self._init_ts = datetime.now(timezone.utc).isoformat()

    # ================================================================== #
    # LakeflowConnect interface
    # ================================================================== #

    def list_tables(self) -> list[str]:
        return list(SUPPORTED_TABLES)

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        if table_name not in TABLE_SCHEMAS:
            raise ValueError(f"Unsupported table: {table_name!r}")
        return TABLE_SCHEMAS[table_name]

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        if table_name not in TABLE_METADATA:
            raise ValueError(f"Unsupported table: {table_name!r}")
        return TABLE_METADATA[table_name]

    def read_table(
        self,
        table_name: str,
        start_offset: dict,
        table_options: dict[str, str],
    ) -> tuple[Iterator[dict], dict]:
        if table_name not in SUPPORTED_TABLES:
            raise ValueError(f"Unsupported table: {table_name!r}")

        start_offset = start_offset or {}

        # ----- Portfolio (snapshot, paginated) ------------------------ #
        if table_name == "tokens_by_wallet":
            return self._read_tokens_by_wallet(table_options)
        if table_name == "token_balances_by_wallet":
            return self._read_token_balances_by_wallet(table_options)
        if table_name == "nft_collections_by_wallet":
            return self._read_nft_collections_by_wallet(table_options)

        # ----- Portfolio beta (append, timestamp cursor) -------------- #
        if table_name == "wallet_transfers":
            return self._read_wallet_transfers(start_offset, table_options)

        # ----- Prices (snapshot) -------------------------------------- #
        if table_name == "token_prices_by_symbol":
            return self._read_token_prices_by_symbol(table_options)
        if table_name == "token_prices_by_address":
            return self._read_token_prices_by_address(table_options)

        # ----- Prices (append, time-range) ---------------------------- #
        if table_name == "token_prices_historical":
            return self._read_token_prices_historical(start_offset, table_options)

        # ----- NFT v3 (snapshot, GET) --------------------------------- #
        if table_name == "nfts_by_wallet":
            return self._read_nfts_by_wallet(table_options)
        if table_name == "nft_metadata":
            return self._read_nft_metadata(table_options)
        if table_name == "nft_contract_metadata":
            return self._read_nft_contract_metadata(table_options)
        if table_name == "nft_floor_prices":
            return self._read_nft_floor_prices(table_options)

        # Defensive; unreachable given the validation above.
        raise ValueError(f"Unhandled table: {table_name!r}")

    # ================================================================== #
    # SupportsPartitionedStream
    # ================================================================== #

    def batch_read_follows_offsets(self, table_name: str, table_options: dict[str, str]) -> bool:
        """A batch read of an incremental table pages across ``read_table`` calls.

        Each call stops at ``max_records_per_batch``, so one call from
        ``None`` would return only the first batch.  Snapshot tables
        return the whole table in one call.
        """
        return table_name in INCREMENTAL_TABLES

    def is_partitioned(self, table_name: str) -> bool:
        """Only ``token_prices_historical`` benefits from partitioning.

        It accepts a range query (``startTime`` / ``endTime``) and a
        single token can produce a long time-series, so splitting the
        range across executors is worthwhile.  Everything else either
        has no range filter (snapshots) or a single-cursor pagination
        model that resists parallelisation (``wallet_transfers``).
        """
        return table_name == "token_prices_historical"

    def latest_offset(
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None = None,
    ) -> dict:
        """Return the end offset of the next micro-batch.

        Only invoked for partitioned-streaming tables — see
        ``is_partitioned``.  The range is capped at ``end_time`` and
        ``_init_ts`` (so streaming converges), and each micro-batch
        covers at most as many whole windows as fit in
        ``max_records_per_batch`` (default 10,000), so a multi-year
        ``start_time`` is spread over several micro-batches.
        """
        if table_name != "token_prices_historical":
            # The framework calls this only for partitioned tables;
            # raise, as ``get_partitions`` does, so a wrong call surfaces.
            raise NotImplementedError(f"Table '{table_name}' does not support partitioned reads")

        _historical_selector(table_options)
        _require_start_before_end_time(table_options)
        end = _earlier_of(self._resolve_end_time(table_options), self._init_ts)
        cursor = (start_offset or {}).get("cursor")
        start = cursor or self._resolve_start_time(table_options)
        _require_time_range(start, end)
        if _parse_iso(start) >= _parse_iso(end):
            # Nothing to read.  Never move the offset backward (an
            # ``end_time`` earlier than the cursor would re-read points),
            # and with no cursor keep the offset unset: a cursor at
            # ``start_time`` would make the next run skip that point,
            # because a saved cursor is exclusive.
            return start_offset or {}
        days = _historical_partition_days(table_options)
        windows = _split_time_range_into_partitions(start, end, days, include_start=True)
        max_windows = _historical_windows_per_batch(table_options, days)
        offset = {"cursor": windows[max_windows - 1]["end"] if len(windows) > max_windows else end}
        if not cursor:
            # A first batch saves where it starts.  With no ``start_time``
            # the start depends on the init time, so a batch replayed by a
            # later instance would otherwise plan a later start and skip
            # the points in between.
            offset["start"] = start
        return offset

    def get_partitions(
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None = None,
        end_offset: dict | None = None,
    ) -> list[dict]:
        """Split the historical-prices range into per-window partitions.

        The framework calls this for every table when the connector
        inherits from ``SupportsPartition`` — ``is_partitioned`` is only
        honored on the streaming path. For non-partitioned tables we
        raise ``NotImplementedError`` so the framework's per-task
        proxy falls back to ``read_table`` (it treats any exception
        from ``get_partitions`` as "this table isn't partitionable").
        """
        if table_name != "token_prices_historical":
            raise NotImplementedError(f"Table '{table_name}' does not support partitioned reads")

        # Default partition size = the interval's maximum API window.
        # Users can override with ``partition_days`` if they want finer
        # granularity (e.g. higher parallelism at the cost of more
        # requests).
        partition_days = _historical_partition_days(table_options)

        if start_offset is None and end_offset is None:
            # Batch mode: cover the full user-supplied range.
            _require_start_before_end_time(table_options)
            start = self._resolve_start_time(table_options)
            end = _earlier_of(self._resolve_end_time(table_options), self._init_ts)
            include_start = True
        else:
            start = (start_offset or {}).get("cursor")
            # A resumed cursor was the previous batch's inclusive end, so
            # its point was already emitted.
            include_start = not start
            if not start:
                start = (end_offset or {}).get("start") or self._resolve_start_time(table_options)
            end = (end_offset or {}).get("cursor", self._init_ts)

        # An unparseable bound would give no partitions while the offset
        # still moves on, so fixing the option later would not backfill.
        _require_time_range(start, end)
        # Empty when ``start`` is not before ``end`` (compared as datetimes).
        return _split_time_range_into_partitions(
            start, end, partition_days, include_start=include_start
        )

    def read_partition(
        self,
        table_name: str,
        partition: dict,
        table_options: dict[str, str],
    ) -> Iterator[dict]:
        """Read records for one historical-prices time window."""
        if table_name != "token_prices_historical":
            raise ValueError(f"Table '{table_name}' does not support partitioned reads")
        return iter(
            self._historical_rows(
                table_options,
                start_time=partition["start"],
                end_time=partition["end"],
                start_inclusive=partition.get("start_inclusive", False),
            )
        )

    # ================================================================== #
    # Portfolio API readers
    # ================================================================== #

    def _portfolio_url(self, table_name: str) -> str:
        path = PORTFOLIO_PATHS[table_name].format(api_key=self._api_key)
        return f"{PORTFOLIO_PRICES_HOST}{path}"

    def _read_tokens_by_wallet(self, table_options: dict[str, str]) -> tuple[Iterator[dict], dict]:
        return self._read_portfolio_tokens(
            "tokens_by_wallet", table_options, {"withMetadata": True, "withPrices": True}
        )

    def _read_token_balances_by_wallet(
        self, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        # No metadata / price enrichment — the cheaper balances-only call.
        return self._read_portfolio_tokens("token_balances_by_wallet", table_options, {})

    def _read_portfolio_tokens(
        self, table_name: str, table_options: dict[str, str], flags: dict[str, Any]
    ) -> tuple[Iterator[dict], dict]:
        """Shared reader for the two Portfolio token endpoints (snapshot)."""
        wallet = require_option(table_options, "wallet_address", table_name)
        body: dict[str, Any] = {
            "addresses": [{"address": wallet, "networks": [self._default_network]}],
            **flags,
        }
        records: list[dict] = []
        for page in self._paginate_portfolio(self._portfolio_url(table_name), body, table_name):
            for token in _required(page, "tokens", table_name):
                rec = dict(token)
                # Stamp the queried wallet on the row (Alchemy echoes it
                # but the connector is the source of truth for the PK).
                rec["address"] = rec.get("address") or wallet
                rec["tokenAddress"] = normalise_native_token_address(rec.get("tokenAddress"))
                records.append(rec)
        return iter(records), {}

    def _read_nft_collections_by_wallet(
        self, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        wallet = require_option(table_options, "wallet_address", "nft_collections_by_wallet")
        networks = [self._default_network]
        body: dict[str, Any] = {
            "addresses": [{"address": wallet, "networks": networks}],
            "withMetadata": True,
        }
        url = self._portfolio_url("nft_collections_by_wallet")
        records: list[dict] = []
        for page in self._paginate_portfolio(url, body, "nft_collections_by_wallet"):
            for entry in _required(page, "contracts", "nft_collections_by_wallet"):
                rec = dict(entry)
                rec["address"] = rec.get("address") or wallet
                contract = normalise_contract(rec.get("contract"))
                rec["contract"] = contract
                if not isinstance(contract, dict) or not contract.get("address"):
                    # ``contract_address`` is part of the primary key, and a
                    # wallet-level read has no request contract to fall back to.
                    raise RuntimeError(
                        "nft_collections_by_wallet: Alchemy returned a collection "
                        f"without a contract address for wallet {wallet}"
                    )
                rec["contract_address"] = contract["address"]
                records.append(rec)
        return iter(records), {}

    def _read_wallet_transfers(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Append-only read of a wallet's transfers (``transfers/by-address``).

        Requests transfers oldest first (``order=asc``) from the stored
        ``cursor`` (an inclusive ``fromTimestamp``) up to ``_init_ts``.
        Because the bound is inclusive and many transfers share a block
        timestamp, the offset also lists the ``uniqueId``s already
        emitted at the cursor timestamp; they are skipped on the next
        call, so a batch may end anywhere, even mid-timestamp.  An
        unchanged offset means there is nothing new.
        """
        wallet = require_option(table_options, "wallet_address", "wallet_transfers")
        network = _transfers_network(self._default_network)
        body: dict[str, Any] = {
            "address": wallet,
            "networks": [network],
            "category": _transfer_categories(table_options, network),
            "direction": _transfer_direction(table_options),
            "order": "asc",
            "maxCount": parse_int_option(table_options, "page_size", TRANSFERS_DEFAULT_PAGE_SIZE),
            "toTimestamp": self._init_ts,
            # Alchemy's default (true) drops zero-value external, internal
            # and erc20 transfers; the table holds every transfer.
            "excludeZeroValue": False,
        }
        start_time = (table_options.get("start_time") or "").strip() or None
        if start_time and _parse_iso(start_time) is None:
            raise ValueError(f"wallet_transfers: unparseable start_time {start_time!r}")
        cursor = start_offset.get("cursor") or start_time
        if cursor:
            body["fromTimestamp"] = cursor
        seen = frozenset(start_offset.get("seen_ids") or [])
        max_records = parse_max_records(table_options) or TRANSFERS_DEFAULT_MAX_RECORDS
        rows = self._collect_transfers(body, wallet, cursor, seen, max_records)
        if not rows:
            return iter([]), start_offset
        last_dt = _parse_iso(rows[-1]["blockTimestamp"])
        at_last = {r["uniqueId"] for r in rows if _parse_iso(r["blockTimestamp"]) == last_dt}
        if last_dt == _parse_iso(cursor):
            at_last |= seen
        offset = {"cursor": rows[-1]["blockTimestamp"], "seen_ids": sorted(at_last)}
        return iter(rows), offset

    def _collect_transfers(
        self,
        body: dict[str, Any],
        wallet: str,
        cursor: str | None,
        seen: frozenset[str],
        max_records: int,
    ) -> list[dict]:
        """Page forward; return up to ``max_records`` new transfers, oldest first.

        Rows without ``blockTimestamp`` / ``uniqueId`` are skipped and
        counted in one warning naming the wallet and network, logged on
        every exit (including the out-of-order error).
        """
        url = self._portfolio_url("wallet_transfers")
        init_dt = _parse_iso(self._init_ts)
        cursor_dt = _parse_iso(cursor)
        network = body["networks"][0]
        rows: list[dict] = []
        skipped = 0
        page_key: str | None = None
        used_keys: set[str] = set()
        try:
            while True:
                # Ask only for the rows still allowed, so a capped batch does
                # not fetch a full page and then re-fetch its tail next time.
                request = {**body, "maxCount": min(body["maxCount"], max_records - len(rows))}
                if page_key:
                    request["pageKey"] = page_key
                page = self._transfers_page(url, request)
                transfers = page.get("transfers") or []
                for transfer in transfers:
                    row = _transfer_row(transfer, wallet, network)
                    stamp = _parse_iso(row.get("blockTimestamp"))
                    if stamp is None or not row.get("uniqueId"):
                        skipped += 1
                        continue
                    if rows and stamp < _parse_iso(rows[-1]["blockTimestamp"]):
                        # The offset relies on ascending order; fail loudly
                        # rather than silently skipping older transfers.
                        raise RuntimeError(
                            "wallet_transfers: Alchemy returned transfers out of order"
                        )
                    if stamp > init_dt or (cursor_dt is not None and stamp < cursor_dt):
                        continue
                    if stamp == cursor_dt and row["uniqueId"] in seen:
                        continue
                    rows.append(row)
                    if len(rows) >= max_records:
                        return rows
                next_key = page.get("pageKey")
                if not next_key:
                    return rows
                if page_key:
                    used_keys.add(page_key)
                if next_key in used_keys:
                    # A key already sent would re-read its page (repeating
                    # rows) or loop forever; stop instead of re-requesting it.
                    raise RuntimeError(
                        "wallet_transfers: Alchemy returned a pageKey that was already "
                        "used; stopping instead of re-requesting it"
                    )
                # An empty page can still carry a pageKey while Alchemy scans
                # a range with no matches, so keep paging until it is unset.
                page_key = next_key
        finally:
            if skipped:
                _LOG.warning(
                    "Skipped %d wallet_transfers rows without blockTimestamp/uniqueId "
                    "(wallet %s, network %s)",
                    skipped,
                    wallet,
                    network,
                )

    def _transfers_page(self, url: str, body: dict[str, Any]) -> dict[str, Any]:
        """One ``transfers/by-address`` call, retrying partial network failures.

        Alchemy returns HTTP 200 with ``error.partialErrors`` when a
        network times out or fails.  Advancing the offset past such a
        page would lose that network's transfers, so ``timeout`` /
        ``error`` are retried, then raised; ``unsupported`` is a
        configuration problem and raises immediately.
        """
        for attempt in range(TRANSFERS_PARTIAL_ERROR_RETRIES + 1):
            page = api_call(self._session, "POST", url, "wallet_transfers", json_body=body)
            error = page.get("error")
            if error is not None and not isinstance(error, dict):
                raise RuntimeError(
                    f"Alchemy returned a wallet_transfers page with an unexpected error "
                    f"field: {scrub_key(str(error), url)}"
                )
            partial = (error or {}).get("partialErrors") or []
            if not partial:
                return page
            states = sorted({str(err.get("state")) for err in partial})
            detail = "; ".join(f"{err.get('network')}: {err.get('state')}" for err in partial)
            if "unsupported" in states:
                raise ValueError(f"wallet_transfers request is unsupported ({detail})")
            if attempt < TRANSFERS_PARTIAL_ERROR_RETRIES:
                wait = 2.0**attempt
                _LOG.warning(
                    "wallet_transfers partial failure (%s); retry %d/%d in %.0fs",
                    detail,
                    attempt + 1,
                    TRANSFERS_PARTIAL_ERROR_RETRIES,
                    wait,
                )
                time.sleep(wait)
        raise RuntimeError(f"wallet_transfers partial failure persisted ({detail})")

    # ================================================================== #
    # Prices API readers
    # ================================================================== #

    def _prices_url(self, table_name: str) -> str:
        path = PRICES_PATHS[table_name].format(api_key=self._api_key)
        return f"{PORTFOLIO_PRICES_HOST}{path}"

    def _read_token_prices_by_symbol(
        self, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        symbols = parse_csv_option(table_options, "symbols")
        if not symbols:
            raise ValueError(
                "token_prices_by_symbol requires table_options['symbols'] (comma-separated)"
            )
        # Alchemy supports both ``symbols=ETH&symbols=BTC`` (repeated)
        # and ``symbols=[ETH,BTC]`` forms.  ``requests`` encodes a list
        # value as repeated params, which is the canonical form.
        url = self._prices_url("token_prices_by_symbol")
        body = api_call(
            self._session,
            "GET",
            url,
            "token_prices_by_symbol",
            params={"symbols": symbols},
        )
        records = [dict(entry) for entry in _required(body, "data", "token_prices_by_symbol")]
        return iter(records), {}

    def _read_token_prices_by_address(
        self, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        # ``addresses`` option is ``network:address`` pairs, comma-sep.
        # e.g. ``eth-mainnet:0xA0b...,polygon-mainnet:0xC02...``
        raw_pairs = parse_csv_option(table_options, "addresses")
        if not raw_pairs:
            raise ValueError(
                "token_prices_by_address requires "
                "table_options['addresses'] (network:address pairs, "
                "comma-separated)"
            )
        addr_objects: list[dict[str, str]] = []
        for pair in raw_pairs:
            if ":" not in pair:
                raise ValueError(f"Invalid address pair {pair!r}; expected 'network:address'")
            network, address = pair.split(":", 1)
            addr_objects.append({"network": network.strip(), "address": address.strip()})
        url = self._prices_url("token_prices_by_address")
        body = api_call(
            self._session,
            "POST",
            url,
            "token_prices_by_address",
            json_body={"addresses": addr_objects},
        )
        records = [dict(entry) for entry in _required(body, "data", "token_prices_by_address")]
        return iter(records), {}

    def _read_token_prices_historical(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Single-driver historical-prices read: one streaming micro-batch.

        Built from ``latest_offset``, ``get_partitions`` and
        ``read_partition``, so the window, cap and cursor rules live in
        one place and both paths always agree.
        """
        table = "token_prices_historical"
        end_offset = self.latest_offset(table, table_options, start_offset)
        # A first batch's offset also holds ``start``; the cursor alone
        # says whether anything new was planned.
        if end_offset.get("cursor") == (start_offset or {}).get("cursor"):
            return iter([]), start_offset
        rows = [
            row
            for part in self.get_partitions(table, table_options, start_offset or {}, end_offset)
            for row in self.read_partition(table, part, table_options)
        ]
        return iter(rows), end_offset

    def _historical_rows(
        self,
        table_options: dict[str, str],
        *,
        start_time: str,
        end_time: str,
        start_inclusive: bool,
    ) -> list[dict]:
        """Rows for one window, excluding any after ``end_time`` or the init cap.

        Alchemy includes both ``startTime`` and ``endTime``, and adjacent
        windows share a boundary, so a window that continues an earlier one
        (``start_inclusive=False``) drops the point at its start; the
        earlier window already emitted it.  A point after ``end_time`` (for
        example a bucket Alchemy rounds up to) belongs to the next window,
        which reads it, so it is dropped here rather than emitted twice.
        """
        init_dt = _parse_iso(self._init_ts)
        start_dt = _parse_iso(start_time)
        end_dt = _parse_iso(end_time)
        rows = []
        for rec in self._fetch_token_prices_historical(
            table_options, start_time=start_time, end_time=end_time
        ):
            stamp = _parse_iso(rec.get("timestamp"))
            if stamp is None:
                # ``timestamp`` is the cursor and part of the key; a point
                # without one cannot be capped, deduplicated or keyed.
                raise RuntimeError(
                    "Alchemy returned a token_prices_historical point without a "
                    f"parseable timestamp ({rec.get('timestamp')!r}) between "
                    f"{start_time} and {end_time}."
                )
            if stamp > init_dt or (end_dt is not None and stamp > end_dt):
                continue
            if not start_inclusive and stamp <= start_dt:
                continue
            rows.append(rec)
        return rows

    def _fetch_token_prices_historical(
        self,
        table_options: dict[str, str],
        *,
        start_time: str,
        end_time: str,
    ) -> list[dict]:
        """Issue a single ``tokens/historical`` request and normalise rows."""
        body: dict[str, Any] = {
            "startTime": start_time,
            "endTime": end_time,
            "interval": _interval(table_options),
            "withMarketData": _with_market_data(table_options),
        }
        symbol, address = _historical_selector(table_options)
        if symbol:
            body["symbol"] = symbol
        else:
            # ``network`` is connection-level — Databricks strips
            # table-level overrides — so the selector pair is the
            # connection-level network plus a per-call contract_address.
            body["network"] = self._default_network
            body["address"] = address

        url = self._prices_url("token_prices_historical")
        page = api_call(
            self._session,
            "POST",
            url,
            "token_prices_historical",
            json_body=body,
        )
        currency = page.get("currency")
        return [
            {
                "symbol": page.get("symbol") or symbol,
                "network": page.get("network") or body.get("network"),
                "address": page.get("address") or address,
                "currency": currency,
                "value": point.get("value"),
                "timestamp": point.get("timestamp"),
                "marketCap": point.get("marketCap"),
                "totalVolume": point.get("totalVolume"),
            }
            for point in _required(page, "data", "token_prices_historical")
        ]

    # ================================================================== #
    # NFT v3 readers
    # ================================================================== #

    def _nft_v3_url(self, table_name: str, network: str) -> str:
        """NFT v3 URL; the key goes in the header (``_nft_headers``), not the path."""
        return f"{_nft_v3_base_url(network)}{NFT_V3_PATHS[table_name]}"

    def _nft_headers(self) -> dict[str, str]:
        """Per-request auth for NFT v3, which accepts the key as a Bearer token.

        Sent only on NFT v3 calls (the ``<network>.g.alchemy.com`` hosts),
        not set on the shared session.
        """
        return {"Authorization": f"Bearer {self._api_key}"}

    def _resolve_nft_network(self, table_name: str) -> str:
        # ``network`` is a connection-level parameter — Databricks strips
        # any table-level override before the framework hands us
        # ``table_options`` — so the network for every table is always
        # the connection-level default.
        if table_name in ETH_MAINNET_ONLY_TABLES:
            # Floor prices only exist on ETH mainnet; fail fast if the
            # connection-level network is anything else.
            if self._default_network != "eth-mainnet":
                raise ValueError(
                    f"{table_name} only supports network 'eth-mainnet'; "
                    f"connection-level network is {self._default_network!r} — "
                    "create a separate UC connection with network='eth-mainnet'"
                )
            return "eth-mainnet"
        return self._default_network

    def _read_nfts_by_wallet(self, table_options: dict[str, str]) -> tuple[Iterator[dict], dict]:
        wallet = require_option(table_options, "wallet_address", "nfts_by_wallet")
        network = self._resolve_nft_network("nfts_by_wallet")
        # Checked here, not in the lazy generator, so a bad value fails when
        # read_table is called rather than when Spark first pulls a row.
        page_size = _nfts_page_size(table_options)
        # Snapshot; rows are streamed page by page so a wallet with many
        # NFTs is never held in memory at once.
        return self._iter_nfts_by_wallet(wallet, network, page_size), {}

    def _iter_nfts_by_wallet(self, wallet: str, network: str, page_size: int) -> Iterator[dict]:
        url = self._nft_v3_url("nfts_by_wallet", network)
        page_key: str | None = None
        while True:
            params: dict[str, Any] = {
                "owner": wallet,
                "withMetadata": "true",
                "pageSize": page_size,
            }
            if page_key:
                params["pageKey"] = page_key
            body = api_call(
                self._session,
                "GET",
                url,
                "nfts_by_wallet",
                params=params,
                headers=self._nft_headers(),
            )
            for nft in _required(body, "ownedNfts", "nfts_by_wallet"):
                rec = normalise_nft_record(dict(nft))
                if not rec.get("contract_address"):
                    # Part of the primary key; never emit it null.
                    raise RuntimeError(
                        f"nfts_by_wallet: Alchemy returned an NFT without a contract "
                        f"address for wallet {wallet}"
                    )
                rec["owner"] = wallet
                rec["network"] = network
                yield rec
            page_key = body.get("pageKey")
            if not page_key:
                return

    def _read_nft_metadata(self, table_options: dict[str, str]) -> tuple[Iterator[dict], dict]:
        contract = require_option(table_options, "contract_address", "nft_metadata")
        token_id = require_option(table_options, "token_id", "nft_metadata")
        network = self._resolve_nft_network("nft_metadata")
        url = self._nft_v3_url("nft_metadata", network)

        params: dict[str, Any] = {
            "contractAddress": contract,
            "tokenId": token_id,
        }
        token_type = table_options.get("token_type")
        if token_type:
            params["tokenType"] = token_type

        body = api_call(
            self._session, "GET", url, "nft_metadata", params=params, headers=self._nft_headers()
        )
        # A 200 without ``tokenId`` would become a row of nulls that
        # replaces the stored token in this snapshot table.
        _required(body, "tokenId", "nft_metadata")
        rec = normalise_nft_record(dict(body))
        rec["network"] = network
        # A response without a ``contract`` block gets the requested
        # address, so the shape stays consistent.
        if not rec.get("contract"):
            rec["contract"] = {"address": contract}
        # ``contract_address`` is part of the primary key; never leave it null.
        if not rec.get("contract_address"):
            rec["contract_address"] = contract
        return iter([rec]), {}

    def _read_nft_contract_metadata(
        self, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        contract = require_option(table_options, "contract_address", "nft_contract_metadata")
        network = self._resolve_nft_network("nft_contract_metadata")
        url = self._nft_v3_url("nft_contract_metadata", network)

        body = api_call(
            self._session,
            "GET",
            url,
            "nft_contract_metadata",
            params={"contractAddress": contract},
            headers=self._nft_headers(),
        )
        # A 200 without ``address`` would write nulls over the stored
        # contract (the row's address falls back to the requested one).
        _required(body, "address", "nft_contract_metadata")
        normalised = normalise_contract(dict(body)) or {}
        rec = {
            "network": network,
            "address": normalised.get("address") or contract,
            "name": normalised.get("name"),
            "symbol": normalised.get("symbol"),
            "totalSupply": normalised.get("totalSupply"),
            "tokenType": normalised.get("tokenType"),
            "contractDeployer": normalised.get("contractDeployer"),
            "deployedBlockNumber": normalised.get("deployedBlockNumber"),
            "openseaMetadata": normalised.get("openseaMetadata"),
            "isSpam": normalised.get("isSpam"),
            "spamClassifications": normalised.get("spamClassifications"),
        }
        return iter([rec]), {}

    def _read_nft_floor_prices(self, table_options: dict[str, str]) -> tuple[Iterator[dict], dict]:
        contract = require_option(table_options, "contract_address", "nft_floor_prices")
        network = self._resolve_nft_network("nft_floor_prices")
        url = self._nft_v3_url("nft_floor_prices", network)

        params: dict[str, Any] = {"contractAddress": contract}
        slug = table_options.get("collection_slug")
        if slug:
            params["collectionSlug"] = slug

        body = api_call(
            self._session,
            "GET",
            url,
            "nft_floor_prices",
            params=params,
            headers=self._nft_headers(),
        )
        # Response is a dynamic object keyed by marketplace name.
        if not isinstance(body, dict):
            raise RuntimeError("Alchemy returned a non-object response for nft_floor_prices")
        records: list[dict] = []
        for marketplace, payload in body.items():
            if not isinstance(payload, dict):
                continue
            records.append(
                {
                    "network": network,
                    "contractAddress": contract,
                    "marketplace": marketplace,
                    "floorPrice": payload.get("floorPrice"),
                    "priceCurrency": payload.get("priceCurrency"),
                    "collectionUrl": payload.get("collectionUrl"),
                    "retrievedAt": payload.get("retrievedAt") or self._init_ts,
                    "error": payload.get("error"),
                }
            )
        if not records:
            # A snapshot read with no rows would remove the stored ones.
            raise RuntimeError(
                "Alchemy returned no marketplace blocks for nft_floor_prices; "
                "not treating it as empty, so stored rows are not removed"
            )
        return iter(records), {}

    # ================================================================== #
    # Helpers
    # ================================================================== #

    def _paginate_portfolio(
        self, url: str, body: dict[str, Any], label: str
    ) -> Iterator[dict[str, Any]]:
        """Yield the ``data`` block of each Portfolio API response page.

        Portfolio endpoints use a ``pageKey`` cursor returned inside
        the ``data`` block.  Pass it as ``pageKey`` in the next request
        body; stop when it comes back null.
        """
        next_key: str | None = None
        used_keys: set[str] = set()
        while True:
            request_body = dict(body)
            if next_key:
                if next_key in used_keys:
                    raise RuntimeError(
                        f"Alchemy returned a pageKey for {label} that was already used; "
                        "stopping instead of reading the same pages again"
                    )
                used_keys.add(next_key)
                request_body["pageKey"] = next_key
            page = api_call(
                self._session,
                "POST",
                url,
                label,
                json_body=request_body,
            )
            data = _required(page, "data", label)
            if page.get("error"):
                # A partial result: some of the wallet's data is missing.
                # A snapshot read of it would delete the missing rows.
                raise RuntimeError(
                    f"Alchemy returned a partial result for {label}: "
                    f"{scrub_key(str(page['error']), url)}. The read stops instead "
                    "of replacing the table with incomplete data; retry later."
                )
            yield data
            next_key = data.get("pageKey")
            if not next_key:
                break

    def _resolve_start_time(self, table_options: dict[str, str]) -> str:
        """Return ISO 8601 start time for the historical-prices range.

        Defaults to ``end - max_window`` if ``start_time`` is not
        explicitly supplied, so the connector always has a bounded
        request window.  ``end`` is the earlier of ``end_time`` and the
        init time, so a future ``end_time`` still reads the last window
        before now instead of a range that has not happened yet.
        """
        explicit = table_options.get("start_time")
        if explicit:
            return explicit
        end_dt = _parse_iso(_earlier_of(self._resolve_end_time(table_options), self._init_ts))
        return (end_dt - timedelta(days=_interval_window_days(table_options))).isoformat()

    def _resolve_end_time(self, table_options: dict[str, str]) -> str:
        explicit = table_options.get("end_time")
        if explicit:
            # Checked here so the error names the option.
            if _parse_iso(explicit) is None:
                raise ValueError(f"token_prices_historical: unparseable end_time {explicit!r}")
            return explicit
        return self._init_ts


# --------------------------------------------------------------------------- #
# Free helpers
# --------------------------------------------------------------------------- #


def _transfers_network(network: str) -> str:
    """Map the connection network to a ``transfers/by-address`` identifier."""
    mapped = TRANSFERS_NETWORK_ALIASES.get(network, network)
    if mapped not in TRANSFERS_NETWORKS:
        raise ValueError(
            f"wallet_transfers does not support network {network!r}; "
            f"supported: {sorted(TRANSFERS_NETWORKS)}"
        )
    return mapped


def _transfer_categories(table_options: dict[str, str], network: str) -> list[str]:
    """Requested categories, defaulting to every category the network serves."""
    available = [
        c
        for c in TRANSFERS_CATEGORIES
        if not (c == "internal" and network not in TRANSFERS_INTERNAL_NETWORKS)
        and not (c == "specialnft" and network not in TRANSFERS_SPECIALNFT_NETWORKS)
    ]
    requested = parse_csv_option(table_options, "categories")
    if not requested:
        return available
    invalid = [c for c in requested if c not in available]
    if invalid:
        raise ValueError(
            f"wallet_transfers categories {invalid} are not available on {network!r}; "
            f"choose from {available}"
        )
    return requested


def _transfer_direction(table_options: dict[str, str]) -> str:
    direction = table_options.get("direction") or "both"
    if direction not in TRANSFERS_DIRECTIONS:
        raise ValueError(f"wallet_transfers direction must be one of {list(TRANSFERS_DIRECTIONS)}")
    return direction


def _transfer_row(transfer: dict, wallet: str, network: str) -> dict:
    """Stamp the queried wallet and a numeric block number on a transfer."""
    row = dict(transfer)
    row["address"] = wallet
    row["network"] = row.get("network") or network
    block = row.get("blockNum")
    try:
        row["blockNumber"] = int(block, 16) if isinstance(block, str) else block
    except ValueError:
        row["blockNumber"] = None
    return row


def _parse_iso(value: str | None) -> datetime | None:
    """Parse an ISO 8601 value to an aware UTC datetime.

    Offset-less values are taken as UTC, so user-supplied times such as
    ``2025-01-01T00:00:00`` compare safely with the UTC ``_init_ts``.
    Returns ``None`` for missing or unparseable input.
    """
    if not value or not isinstance(value, str):
        return None
    # Tolerate the trailing-Z form Alchemy uses ("...Z") which Python
    # 3.10's fromisoformat rejects pre-3.11.
    normalised = value.replace("Z", "+00:00") if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalised)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


_NETWORK_SLUG = re.compile(r"[a-z0-9]+(-[a-z0-9]+)*")


def _required(body: dict[str, Any], key: str, label: str) -> Any:
    """``body[key]``, raising if the key is missing or ``null``.

    A 200 response without it would otherwise read as an empty page,
    and on a snapshot table an empty read removes the stored rows.  A
    present but empty value (``[]``, ``{}``) is returned as is.
    """
    if not isinstance(body, dict) or body.get(key) is None:
        raise RuntimeError(
            f"Alchemy returned a response for {label} without {key!r}; "
            "not treating it as empty, so stored rows are not removed"
        )
    return body[key]


def _earlier_of(first: str, second: str) -> str:
    """Return whichever ISO 8601 time is earlier, compared as datetimes.

    Both must parse (callers pass validated values); a bad one raises
    rather than being replaced by the other.
    """
    first_dt, second_dt = _parse_iso(first), _parse_iso(second)
    if first_dt is None or second_dt is None:
        raise ValueError(f"Cannot compare times {first!r} and {second!r}")
    return first if first_dt <= second_dt else second


def _split_time_range_into_partitions(
    start: str, end: str, days_per_window: int, *, include_start: bool
) -> list[dict]:
    """Split ``[start, end]`` into fixed-size time windows.

    Each window has ``start`` and ``end`` ISO 8601 strings and a
    ``start_inclusive`` flag.  Windows share boundaries, so only the
    first window can include its start, and only when ``include_start``
    is set.  An empty list means there is nothing to read (``start`` is
    not before ``end``); callers check that both bounds parse first.
    """
    start_dt = _parse_iso(start)
    end_dt = _parse_iso(end)
    if not start_dt or not end_dt or start_dt >= end_dt:
        return []

    partitions: list[dict] = []
    cursor = start_dt
    step = timedelta(days=days_per_window)
    while cursor < end_dt:
        window_end = min(cursor + step, end_dt)
        partitions.append(
            {
                "start": cursor.isoformat(),
                "end": window_end.isoformat(),
                "start_inclusive": include_start and not partitions,
            }
        )
        cursor = window_end
    return partitions
