"""Alchemy Lakeflow connector.

Wraps three Alchemy API families behind a single ``LakeflowConnect``
implementation: Portfolio (POST, body-network), Prices (mixed
GET/POST), and NFT API v3 (GET, subdomain-network).

See ``alchemy_api_doc.md`` for endpoint details, CU costs, and the
beta status of ``wallet_transactions``.

This connector implements ``SupportsPartitionedStream`` because one
table (``token_prices_historical``) supports range queries and
benefits from parallel reads over time windows.  All other tables
opt out of partitioned reads via ``is_partitioned`` and fall back to
the single-driver ``read_table`` path.
"""

import heapq
import logging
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
    WALLET_TX_ALLOWED_NETWORKS,
    WALLET_TX_DEFAULT_LIMIT,
    WALLET_TX_MAX_LIMIT,
)
from databricks.labs.community_connector.sources.alchemy.alchemy_utils import (
    api_call,
    normalise_contract,
    normalise_native_token_address,
    normalise_nft_record,
    parse_csv_option,
    parse_max_records,
    parse_int_option,
    parse_networks,
    require_option,
)


_LOG = logging.getLogger(__name__)


PORTFOLIO_PRICES_HOST = "https://api.g.alchemy.com"


def _nft_v3_base_url(network: str) -> str:
    """Return the NFT v3 host for a given network (subdomain-routed)."""
    return f"https://{network}.g.alchemy.com"


# Default historical interval window per Alchemy's documented limits.
# See alchemy_api_doc.md: 5m → 7d, 1h → 30d, 1d → 365d.
_HISTORICAL_INTERVAL_DAYS = {"5m": 7, "1h": 30, "1d": 365}
_DEFAULT_INTERVAL = "1d"
NFTS_DEFAULT_PAGE_SIZE = 100


def _interval(table_options: dict[str, str]) -> str:
    return table_options.get("interval", _DEFAULT_INTERVAL)


def _interval_window_days(table_options: dict[str, str]) -> int:
    """Maximum days Alchemy serves in one historical request for the interval."""
    return _HISTORICAL_INTERVAL_DAYS.get(_interval(table_options), _HISTORICAL_INTERVAL_DAYS["1d"])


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
                           — for token_prices_historical: one is required
                             (``ValueError`` otherwise); ``symbol`` wins if
                             both are set.  ``contract_address`` is looked
                             up on the connection-level ``network``.
        start_time / end_time
                           — for token_prices_historical.
        interval          — for token_prices_historical (5m, 1h, 1d).
        with_market_data  — for token_prices_historical (true/false).
        max_records_per_batch
                           — admission control, honoured per microbatch.
    """

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)

        api_key = options.get("api_key")
        if not api_key:
            raise ValueError("Alchemy connector requires 'api_key'")
        self._api_key = api_key
        self._default_network = options.get("network") or DEFAULT_NETWORK

        self._session = requests.Session()
        self._session.headers.update(
            {
                "Accept": "application/json",
                "Content-Type": "application/json",
            }
        )

        # Init-time cap.  Append tables clamp their returned cursor to
        # this value so Trigger.AvailableNow converges even when the
        # source has continuously-arriving new data (transactions /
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

        # ----- Portfolio beta (append, dual cursor) ------------------- #
        if table_name == "wallet_transactions":
            return self._read_wallet_transactions(start_offset, table_options)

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

    def is_partitioned(self, table_name: str) -> bool:
        """Only ``token_prices_historical`` benefits from partitioning.

        It accepts a range query (``startTime`` / ``endTime``) and a
        single token can produce a long time-series, so splitting the
        range across executors is worthwhile.  Everything else either
        has no range filter (snapshots) or a single-cursor pagination
        model that resists parallelisation (``wallet_transactions``).
        """
        return table_name == "token_prices_historical"

    def latest_offset(
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None = None,
    ) -> dict:
        """Return the high-water-mark offset, capped at ``_init_ts``.

        Only invoked for partitioned-streaming tables — see
        ``is_partitioned``.
        """
        if table_name != "token_prices_historical":
            # Defensive; the framework should not call this for tables
            # whose ``is_partitioned`` returns False.
            return {"cursor": self._init_ts}

        # Cap at init time so streaming converges.
        return {"cursor": _earliest(self._resolve_end_time(table_options), self._init_ts)}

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
        max_days_per_window = _interval_window_days(table_options)
        partition_days = parse_int_option(table_options, "partition_days", max_days_per_window)
        partition_days = max(1, min(partition_days, max_days_per_window))

        if start_offset is None and end_offset is None:
            # Batch mode: cover the full user-supplied range.
            start = self._resolve_start_time(table_options)
            end = _earliest(self._resolve_end_time(table_options), self._init_ts)
        else:
            start = (start_offset or {}).get("cursor")
            if not start:
                start = self._resolve_start_time(table_options)
            end = (end_offset or {}).get("cursor", self._init_ts)

        if not start or not end:
            return []
        # Empty when ``start`` is not before ``end`` (compared as datetimes).
        return _split_time_range_into_partitions(start, end, partition_days)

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
                table_options, start_time=partition["start"], end_time=partition["end"]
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
            "addresses": [{"address": wallet, "networks": parse_networks(self._default_network)}],
            **flags,
        }
        records: list[dict] = []
        for page in self._paginate_portfolio(self._portfolio_url(table_name), body, table_name):
            for token in page.get("tokens", []):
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
        networks = parse_networks(self._default_network)
        body: dict[str, Any] = {
            "addresses": [{"address": wallet, "networks": networks}],
            "withMetadata": True,
        }
        url = self._portfolio_url("nft_collections_by_wallet")
        records: list[dict] = []
        for page in self._paginate_portfolio(url, body, "nft_collections_by_wallet"):
            for entry in page.get("contracts", []):
                rec = dict(entry)
                rec["address"] = rec.get("address") or wallet
                contract = normalise_contract(rec.get("contract"))
                rec["contract"] = contract
                if isinstance(contract, dict) and contract.get("address"):
                    rec["contract_address"] = contract["address"]
                records.append(rec)
        return iter(records), {}

    def _read_wallet_transactions(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Append-only read of a wallet's transaction history.

        Alchemy does not document the page order of
        ``transactions/history/by-address`` (and it has no order or
        ``fromBlock`` parameter), so the read does not depend on it.
        The offset records, per network, the ``(blockNumber,
        transactionIndex)`` of the newest transaction already emitted —
        a strict, tie-free position (many transactions share a
        ``timeStamp``).  Each call walks the pages and emits only
        transactions past that position and not after ``_init_ts``,
        oldest first.  ``max_records_per_batch`` keeps the oldest N new
        transactions, so the next call continues exactly after them.

        When a page turns out to be newest-first, the walk stops as soon
        as it reaches already-emitted transactions; otherwise it re-reads
        the history each call (1,000 CU per page).  An unchanged offset
        means there is nothing new.
        """
        wallet = require_option(table_options, "wallet_address", "wallet_transactions")
        networks = parse_networks(self._default_network)
        unsupported = [n for n in networks if n not in WALLET_TX_ALLOWED_NETWORKS]
        if unsupported:
            raise ValueError(
                "wallet_transactions only supports "
                f"{sorted(WALLET_TX_ALLOWED_NETWORKS)}; got {unsupported}"
            )

        emitted_upto = _tx_positions_from_offset(start_offset)
        limit = parse_int_option(table_options, "limit", WALLET_TX_DEFAULT_LIMIT)
        new_rows = self._collect_new_transactions(
            wallet,
            networks,
            limit=max(1, min(limit, WALLET_TX_MAX_LIMIT)),
            emitted_upto=emitted_upto,
            max_records=parse_max_records(table_options),
        )
        if not new_rows:
            return iter([]), start_offset

        positions = dict(emitted_upto)
        for row in new_rows:
            positions[row["network"]] = max(positions.get(row["network"], (-1, -1)), _tx_key(row))
        offset = {"positions": {net: list(pos) for net, pos in sorted(positions.items())}}
        return iter(new_rows), offset

    def _collect_new_transactions(
        self,
        wallet: str,
        networks: list[str],
        *,
        limit: int,
        emitted_upto: dict[str, tuple[int, int]],
        max_records: int | None,
    ) -> list[dict]:
        """Walk every page; return new transactions sorted oldest first.

        With a cap only the ``max_records`` oldest are kept (a bounded
        max-heap), so memory stays proportional to the cap.
        """
        url = self._portfolio_url("wallet_transactions")
        init_dt = _parse_iso(self._init_ts)
        kept: list[tuple[int, int, int, dict]] = []  # (-block, -index, seq, row)
        seen: set[tuple[str, int, int]] = set()  # pages may repeat rows if new txs land mid-walk
        seq = 0
        after: str | None = None
        while True:
            body: dict[str, Any] = {
                "addresses": [{"address": wallet, "networks": networks}],
                "limit": limit,
            }
            if after:
                body["after"] = after
            page = api_call(self._session, "POST", url, "wallet_transactions", json_body=body)
            batch = page.get("transactions") or []
            for tx in batch:
                row = self._new_transaction_row(tx, wallet, networks[0], emitted_upto, init_dt)
                if row is None:
                    continue
                block, index = _tx_key(row)
                if (row["network"], block, index) in seen:
                    continue
                seen.add((row["network"], block, index))
                heapq.heappush(kept, (-block, -index, seq, row))
                seq += 1
                if max_records is not None and len(kept) > max_records:
                    heapq.heappop(kept)  # drop the newest
            after = page.get("after")
            if not batch or not after or _walk_can_stop(batch, emitted_upto, kept, max_records):
                break
        return [entry[3] for entry in sorted(kept, key=lambda e: (-e[0], -e[1], e[2]))]

    @staticmethod
    def _new_transaction_row(
        tx: dict,
        wallet: str,
        network: str,
        emitted_upto: dict[str, tuple[int, int]],
        init_dt: datetime | None,
    ) -> dict | None:
        """Return the row for ``tx`` if it is new and before the init cap."""
        for field in ("blockNumber", "transactionIndex"):
            if tx.get(field) is None:
                # Without both, the transaction has no exact position, and
                # guessing one could drop or repeat rows at a cap boundary.
                _LOG.warning("Skipping transaction without %s: %s", field, tx.get("hash"))
                return None
        row = dict(tx)
        row["address"] = wallet
        row["network"] = row.get("network") or network
        if _tx_key(row) <= emitted_upto.get(row["network"], (-1, -1)):
            return None
        stamp = _parse_iso(row.get("timeStamp"))
        if stamp is not None and init_dt is not None and stamp > init_dt:
            return None  # after the init-time cap; the next trigger reads it
        return row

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
        records = [dict(entry) for entry in body.get("data", [])]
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
        records = [dict(entry) for entry in body.get("data", [])]
        return iter(records), {}

    def _read_token_prices_historical(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Append-only historical-prices read (non-partitioned path).

        Used as the ``read_table`` fallback when the framework opts
        out of the partitioned path.  Walks the time range in chunks
        equal to the maximum window for the interval.  When
        ``max_records_per_batch`` stops the walk, the offset is the end
        of the last window read, so the next call reads the rest; it
        reaches ``_init_ts`` only once every window has been read.
        """
        init_dt = _parse_iso(self._init_ts)
        existing_cursor = start_offset.get("cursor")
        existing_dt = _parse_iso(existing_cursor)
        if existing_dt is not None and existing_dt >= init_dt:
            return iter([]), start_offset

        start_time = existing_cursor or self._resolve_start_time(table_options)
        end_time = _earliest(self._resolve_end_time(table_options), self._init_ts)
        start_dt = _parse_iso(start_time)
        if start_dt is None or _parse_iso(end_time) is None:
            raise ValueError(
                "token_prices_historical has an unparseable start_time/end_time: "
                f"{start_time!r} / {end_time!r}"
            )
        terminal = {"cursor": self._init_ts}
        if start_dt >= _parse_iso(end_time):
            return iter([]), start_offset if start_offset == terminal else terminal

        max_records = parse_max_records(table_options)
        records: list[dict] = []
        last_window_end = start_time
        cap_hit = False
        for win in _split_time_range_into_partitions(
            start_time, end_time, _interval_window_days(table_options)
        ):
            records.extend(
                self._historical_rows(table_options, start_time=win["start"], end_time=win["end"])
            )
            last_window_end = win["end"]
            if max_records is not None and len(records) >= max_records:
                cap_hit = True
                break

        end_offset = {"cursor": last_window_end} if cap_hit else terminal
        if start_offset == end_offset:
            return iter([]), start_offset
        return iter(records), end_offset

    def _historical_rows(
        self, table_options: dict[str, str], *, start_time: str, end_time: str
    ) -> list[dict]:
        """Rows for one window, excluding any after the init-time cap."""
        init_dt = _parse_iso(self._init_ts)
        rows = []
        for rec in self._fetch_token_prices_historical(
            table_options, start_time=start_time, end_time=end_time
        ):
            stamp = _parse_iso(rec.get("timestamp"))
            if stamp is not None and stamp > init_dt:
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
            "withMarketData": (table_options.get("with_market_data", "false").lower() == "true"),
        }
        symbol = table_options.get("symbol")
        address = table_options.get("contract_address")
        if symbol:
            body["symbol"] = symbol
        elif address:
            # ``network`` is connection-level — Databricks strips
            # table-level overrides — so the selector pair is the
            # connection-level network plus a per-call contract_address.
            body["network"] = self._default_network
            body["address"] = address
        else:
            raise ValueError(
                "token_prices_historical requires either 'symbol' or "
                "'contract_address' in table_options"
            )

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
            for point in page.get("data", []) or []
        ]

    # ================================================================== #
    # NFT v3 readers
    # ================================================================== #

    def _nft_v3_url(self, table_name: str, network: str) -> str:
        path = NFT_V3_PATHS[table_name].format(api_key=self._api_key)
        return f"{_nft_v3_base_url(network)}{path}"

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
        # Snapshot; rows are streamed page by page so a wallet with many
        # NFTs is never held in memory at once.
        return self._iter_nfts_by_wallet(wallet, network, table_options), {}

    def _iter_nfts_by_wallet(
        self, wallet: str, network: str, table_options: dict[str, str]
    ) -> Iterator[dict]:
        url = self._nft_v3_url("nfts_by_wallet", network)
        page_key: str | None = None
        while True:
            params: dict[str, Any] = {
                "owner": wallet,
                "withMetadata": "true",
                "pageSize": parse_int_option(table_options, "page_size", NFTS_DEFAULT_PAGE_SIZE),
            }
            if page_key:
                params["pageKey"] = page_key
            body = api_call(self._session, "GET", url, "nfts_by_wallet", params=params)
            for nft in body.get("ownedNfts", []) or []:
                rec = normalise_nft_record(dict(nft))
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

        body = api_call(self._session, "GET", url, "nft_metadata", params=params)
        rec = normalise_nft_record(dict(body))
        rec["network"] = network
        # Ensure ``contract`` shape is consistent (sometimes empty
        # contracts come back as just an address string).
        if rec.get("contract") is None and contract:
            rec["contract"] = {"address": contract}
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
        )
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

        body = api_call(self._session, "GET", url, "nft_floor_prices", params=params)
        # Response is a dynamic object keyed by marketplace name.
        records: list[dict] = []
        for marketplace, payload in (body or {}).items():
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
        while True:
            request_body = dict(body)
            if next_key:
                request_body["pageKey"] = next_key
            page = api_call(
                self._session,
                "POST",
                url,
                label,
                json_body=request_body,
            )
            data = page.get("data") or {}
            yield data
            next_key = data.get("pageKey")
            if not next_key:
                break

    def _resolve_start_time(self, table_options: dict[str, str]) -> str:
        """Return ISO 8601 start time for the historical-prices range.

        Defaults to ``end_time - max_window`` if ``start_time`` is not
        explicitly supplied, so the connector always has a bounded
        request window.
        """
        explicit = table_options.get("start_time")
        if explicit:
            return explicit
        end_dt = _parse_iso(self._resolve_end_time(table_options)) or datetime.now(timezone.utc)
        return (end_dt - timedelta(days=_interval_window_days(table_options))).isoformat()

    def _resolve_end_time(self, table_options: dict[str, str]) -> str:
        explicit = table_options.get("end_time")
        if explicit:
            return explicit
        return self._init_ts


# --------------------------------------------------------------------------- #
# Free helpers
# --------------------------------------------------------------------------- #


def _tx_key(row: dict) -> tuple[int, int]:
    """Strict, tie-free position of a transaction within its network."""
    return int(row["blockNumber"]), int(row["transactionIndex"])


def _tx_positions_from_offset(offset: dict) -> dict[str, tuple[int, int]]:
    """Per-network ``(blockNumber, transactionIndex)`` already emitted."""
    positions = (offset or {}).get("positions") or {}
    return {net: (int(pos[0]), int(pos[1])) for net, pos in positions.items()}


def _walk_can_stop(
    batch: list[dict],
    emitted_upto: dict[str, tuple[int, int]],
    kept: list[tuple[int, int, int, dict]],
    max_records: int | None,
) -> bool:
    """Whether the remaining pages cannot hold anything still needed.

    Infers the page direction from the first and last rows.  Newest-first:
    once a page reaches a block strictly older than the emitted position,
    later pages are older still.  Oldest-first with a full cap: once a
    page starts at a block strictly newer than everything kept, later
    pages are newer still.  Whole blocks are compared because the order
    of transactions within a block is not guaranteed.
    """
    keyed = [
        (row.get("network"), _tx_key(row))
        for row in batch
        if row.get("blockNumber") is not None and row.get("transactionIndex") is not None
    ]
    if len(keyed) < 2 or keyed[0][1] == keyed[-1][1]:
        return False
    if keyed[0][1] > keyed[-1][1]:
        network, oldest = keyed[-1]
        return network in emitted_upto and oldest[0] < emitted_upto[network][0]
    if max_records is None or len(kept) < max_records:
        return False
    newest_kept_block = -kept[0][0]
    return keyed[0][1][0] > newest_kept_block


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


def _earliest(first: str, second: str) -> str:
    """Return whichever ISO 8601 time is earlier, compared as datetimes."""
    first_dt, second_dt = _parse_iso(first), _parse_iso(second)
    if first_dt is None:
        return second
    if second_dt is None:
        return first
    return first if first_dt <= second_dt else second


def _split_time_range_into_partitions(start: str, end: str, days_per_window: int) -> list[dict]:
    """Split ``[start, end]`` into fixed-size time windows.

    Each window has ``start`` and ``end`` ISO 8601 strings.  Returns
    an empty list if the inputs cannot be parsed (the caller will fall
    back to a single-partition read at the framework level).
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
        partitions.append({"start": cursor.isoformat(), "end": window_end.isoformat()})
        cursor = window_end
    return partitions
