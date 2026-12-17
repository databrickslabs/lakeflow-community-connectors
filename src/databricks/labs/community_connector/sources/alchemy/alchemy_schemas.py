"""Static schema definitions for the Alchemy connector.

Schemas are derived from the Alchemy Portfolio API, Prices API, and
NFT API v3.  See ``alchemy_api_doc.md`` for endpoint references and
per-table edge cases.

Design rules followed by every schema below:
- ``LongType`` everywhere an integer might exceed 32 bits (block
  numbers, balances expressed as strings, log indices).
- ``StructType`` for shape-stable nested objects (token metadata,
  contract metadata, image, etc.) rather than ``MapType``.
- ``raw_metadata`` on NFT records is the one genuinely open shape:
  it's modelled as ``MapType(StringType, StringType)`` because each
  contract's metadata layout differs and forcing a struct would drop
  fields silently.  Callers wanting structured access can re-parse
  the map values themselves.
- All numeric balance / price / value fields are kept as ``StringType``
  to preserve precision (Alchemy returns these as decimal strings).
- ``network`` and ``wallet`` columns are added so the same row can be
  identified end-to-end without round-tripping through table_options.
"""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)


# =============================================================================
# Reusable nested struct definitions
# =============================================================================

TOKEN_METADATA_STRUCT = StructType(
    [
        StructField("decimals", LongType(), True),
        StructField("logo", StringType(), True),
        StructField("name", StringType(), True),
        StructField("symbol", StringType(), True),
    ]
)

TOKEN_PRICE_ENTRY_STRUCT = StructType(
    [
        StructField("currency", StringType(), True),
        StructField("value", StringType(), True),
        StructField("lastUpdatedAt", StringType(), True),
    ]
)

OPENSEA_METADATA_STRUCT = StructType(
    [
        StructField("floorPrice", DoubleType(), True),
        StructField("collectionName", StringType(), True),
        StructField("safelistRequestStatus", StringType(), True),
        StructField("imageUrl", StringType(), True),
        StructField("description", StringType(), True),
        StructField("externalUrl", StringType(), True),
        StructField("twitterUsername", StringType(), True),
        StructField("discordUrl", StringType(), True),
        StructField("bannerImageUrl", StringType(), True),
        StructField("lastIngestedAt", StringType(), True),
        StructField("collectionSlug", StringType(), True),
    ]
)

# Used as embedded contract metadata on NFT collection / NFT records.
# Kept consistent across endpoints even though the live response field
# casing varies between ``openseaMetadata`` and ``openSeaMetadata`` —
# the connector normalises both to ``openseaMetadata`` before yielding.
CONTRACT_METADATA_STRUCT = StructType(
    [
        StructField("address", StringType(), True),
        StructField("name", StringType(), True),
        StructField("symbol", StringType(), True),
        StructField("totalSupply", StringType(), True),
        StructField("tokenType", StringType(), True),
        StructField("contractDeployer", StringType(), True),
        StructField("deployedBlockNumber", LongType(), True),
        StructField("openseaMetadata", OPENSEA_METADATA_STRUCT, True),
        StructField("isSpam", BooleanType(), True),
        StructField("spamClassifications", ArrayType(StringType()), True),
    ]
)

NFT_IMAGE_STRUCT = StructType(
    [
        StructField("cachedUrl", StringType(), True),
        StructField("thumbnailUrl", StringType(), True),
        StructField("pngUrl", StringType(), True),
        StructField("contentType", StringType(), True),
        StructField("size", LongType(), True),
        StructField("originalUrl", StringType(), True),
    ]
)

NFT_ANIMATION_STRUCT = StructType(
    [
        StructField("cachedUrl", StringType(), True),
        StructField("contentType", StringType(), True),
        StructField("size", LongType(), True),
        StructField("originalUrl", StringType(), True),
    ]
)

NFT_COLLECTION_STRUCT = StructType(
    [
        StructField("name", StringType(), True),
        StructField("slug", StringType(), True),
        StructField("externalUrl", StringType(), True),
        StructField("bannerImageUrl", StringType(), True),
    ]
)

NFT_RAW_STRUCT = StructType(
    [
        StructField("tokenUri", StringType(), True),
        # ``metadata`` shapes vary wildly per contract — keep as a flat
        # string->string map so heterogeneous keys are preserved.
        StructField("metadata", MapType(StringType(), StringType()), True),
        StructField("error", StringType(), True),
    ]
)

NFT_ACQUIRED_AT_STRUCT = StructType(
    [
        StructField("blockTimestamp", StringType(), True),
        StructField("blockNumber", LongType(), True),
    ]
)

NFT_MINT_STRUCT = StructType(
    [
        StructField("mintAddress", StringType(), True),
        StructField("blockNumber", LongType(), True),
        StructField("timestamp", StringType(), True),
        StructField("transactionHash", StringType(), True),
    ]
)


# =============================================================================
# Table schemas
# =============================================================================

# ---- wallet_transfers nested structs (transfers/by-address) ---- #
TRANSFER_FUNGIBLE_STRUCT = StructType(
    [
        StructField("rawValue", StringType(), True),
        StructField("value", DoubleType(), True),
        StructField("decimals", LongType(), True),
        StructField("asset", StringType(), True),
    ]
)

TRANSFER_NFT_TOKEN_STRUCT = StructType(
    [
        StructField("tokenId", StringType(), True),
        StructField("amount", StringType(), True),
    ]
)

TRANSFER_NFTS_STRUCT = StructType(
    [
        StructField("tokens", ArrayType(TRANSFER_NFT_TOKEN_STRUCT), True),
    ]
)


TABLE_SCHEMAS: dict[str, StructType] = {
    # ---- Portfolio API ------------------------------------------------ #
    "tokens_by_wallet": StructType(
        [
            StructField("address", StringType(), False),
            StructField("network", StringType(), False),
            # ``tokenAddress`` is null for native tokens; the connector
            # rewrites it to the literal ``"NATIVE"`` so the PK stays
            # non-null and joins behave.
            StructField("tokenAddress", StringType(), False),
            StructField("tokenBalance", StringType(), True),
            StructField("tokenMetadata", TOKEN_METADATA_STRUCT, True),
            StructField("tokenPrices", ArrayType(TOKEN_PRICE_ENTRY_STRUCT), True),
            StructField("error", StringType(), True),
        ]
    ),
    "token_balances_by_wallet": StructType(
        [
            StructField("address", StringType(), False),
            StructField("network", StringType(), False),
            StructField("tokenAddress", StringType(), False),
            StructField("tokenBalance", StringType(), True),
        ]
    ),
    "nft_collections_by_wallet": StructType(
        [
            StructField("address", StringType(), False),
            StructField("network", StringType(), False),
            StructField("contract_address", StringType(), False),
            StructField("contract", CONTRACT_METADATA_STRUCT, False),
        ]
    ),
    # ---- Portfolio API (beta) ----------------------------------------- #
    "wallet_transfers": StructType(
        [
            StructField("address", StringType(), False),
            StructField("network", StringType(), False),
            StructField("uniqueId", StringType(), False),
            StructField("hash", StringType(), True),
            StructField("blockNum", StringType(), True),
            StructField("blockNumber", LongType(), True),
            StructField("blockHash", StringType(), True),
            StructField("blockTimestamp", StringType(), True),
            StructField("category", StringType(), True),
            StructField("from", StringType(), True),
            StructField("to", StringType(), True),
            StructField("contractAddress", StringType(), True),
            StructField("fungible", TRANSFER_FUNGIBLE_STRUCT, True),
            StructField("nfts", TRANSFER_NFTS_STRUCT, True),
        ]
    ),
    # ---- Prices API --------------------------------------------------- #
    "token_prices_by_symbol": StructType(
        [
            StructField("symbol", StringType(), False),
            StructField("prices", ArrayType(TOKEN_PRICE_ENTRY_STRUCT), True),
            StructField("error", StringType(), True),
        ]
    ),
    "token_prices_by_address": StructType(
        [
            StructField("network", StringType(), False),
            StructField("address", StringType(), False),
            StructField("prices", ArrayType(TOKEN_PRICE_ENTRY_STRUCT), True),
            StructField("error", StringType(), True),
        ]
    ),
    "token_prices_historical": StructType(
        [
            # ``symbol`` and (``network``, ``address``) are mutually
            # exclusive at request time, but we materialise both so the
            # schema is stable regardless of which selector the user
            # provides in table_options.  Only the relevant ones are
            # populated per row.
            StructField("symbol", StringType(), True),
            StructField("network", StringType(), True),
            StructField("address", StringType(), True),
            StructField("currency", StringType(), True),
            StructField("value", StringType(), True),
            StructField("timestamp", StringType(), False),
            StructField("marketCap", StringType(), True),
            StructField("totalVolume", StringType(), True),
        ]
    ),
    # ---- NFT API v3 --------------------------------------------------- #
    "nfts_by_wallet": StructType(
        [
            StructField("owner", StringType(), False),
            StructField("network", StringType(), False),
            StructField("contract_address", StringType(), False),
            StructField("contract", CONTRACT_METADATA_STRUCT, False),
            StructField("tokenId", StringType(), False),
            StructField("tokenType", StringType(), True),
            StructField("name", StringType(), True),
            StructField("description", StringType(), True),
            StructField("image", NFT_IMAGE_STRUCT, True),
            StructField("raw", NFT_RAW_STRUCT, True),
            StructField("collection", NFT_COLLECTION_STRUCT, True),
            StructField("tokenUri", StringType(), True),
            StructField("timeLastUpdated", StringType(), True),
            StructField("acquiredAt", NFT_ACQUIRED_AT_STRUCT, True),
            StructField("animation", NFT_ANIMATION_STRUCT, True),
            StructField("mint", NFT_MINT_STRUCT, True),
            StructField("owners", ArrayType(StringType()), True),
            StructField("balance", StringType(), True),
        ]
    ),
    "nft_metadata": StructType(
        [
            StructField("network", StringType(), False),
            StructField("contract_address", StringType(), False),
            StructField("contract", CONTRACT_METADATA_STRUCT, False),
            StructField("tokenId", StringType(), False),
            StructField("tokenType", StringType(), True),
            StructField("name", StringType(), True),
            StructField("description", StringType(), True),
            StructField("image", NFT_IMAGE_STRUCT, True),
            StructField("raw", NFT_RAW_STRUCT, True),
            StructField("collection", NFT_COLLECTION_STRUCT, True),
            StructField("tokenUri", StringType(), True),
            StructField("timeLastUpdated", StringType(), True),
            StructField("animation", NFT_ANIMATION_STRUCT, True),
            StructField("mint", NFT_MINT_STRUCT, True),
            StructField("owners", ArrayType(StringType()), True),
        ]
    ),
    "nft_contract_metadata": StructType(
        [
            StructField("network", StringType(), False),
            StructField("address", StringType(), False),
            StructField("name", StringType(), True),
            StructField("symbol", StringType(), True),
            StructField("totalSupply", StringType(), True),
            StructField("tokenType", StringType(), True),
            StructField("contractDeployer", StringType(), True),
            StructField("deployedBlockNumber", LongType(), True),
            StructField("openseaMetadata", OPENSEA_METADATA_STRUCT, True),
            StructField("isSpam", BooleanType(), True),
            StructField("spamClassifications", ArrayType(StringType()), True),
        ]
    ),
    "nft_floor_prices": StructType(
        [
            StructField("network", StringType(), False),
            StructField("contractAddress", StringType(), False),
            StructField("marketplace", StringType(), False),
            StructField("floorPrice", DoubleType(), True),
            StructField("priceCurrency", StringType(), True),
            StructField("collectionUrl", StringType(), True),
            StructField("retrievedAt", StringType(), False),
            StructField("error", StringType(), True),
        ]
    ),
}


# =============================================================================
# Table metadata
# =============================================================================
#
# Primary-key conventions follow ``alchemy_api_doc.md`` (one row per
# unique tuple per network / contract / token / wallet).  ``cursor_field``
# is only set for append tables — the rest are snapshot.

TABLE_METADATA: dict[str, dict] = {
    "tokens_by_wallet": {
        "primary_keys": ["address", "network", "tokenAddress"],
        "ingestion_type": "snapshot",
    },
    "token_balances_by_wallet": {
        "primary_keys": ["address", "network", "tokenAddress"],
        "ingestion_type": "snapshot",
    },
    "nft_collections_by_wallet": {
        # ``contract_address`` is hoisted from nested ``contract.address``
        # in ``normalise_nft_record``. The ingestion framework requires
        # primary-key entries to be flat top-level column names.
        "primary_keys": ["address", "network", "contract_address"],
        "ingestion_type": "snapshot",
    },
    "wallet_transfers": {
        # ``uniqueId`` is unique per transfer within a network
        # (``{hash}:external``, ``{hash}:internal:{trace}``,
        # ``{hash}:log:{logIndex}``).
        "primary_keys": ["network", "uniqueId"],
        "cursor_field": "blockTimestamp",
        "ingestion_type": "append",
    },
    "token_prices_by_symbol": {
        "primary_keys": ["symbol"],
        "ingestion_type": "snapshot",
    },
    "token_prices_by_address": {
        "primary_keys": ["network", "address"],
        "ingestion_type": "snapshot",
    },
    "token_prices_historical": {
        # Symbol XOR (network, address) — both columns are present in
        # the schema but only one path will have non-null values.
        "primary_keys": ["symbol", "network", "address", "timestamp"],
        "cursor_field": "timestamp",
        "ingestion_type": "append",
    },
    "nfts_by_wallet": {
        "primary_keys": ["owner", "network", "contract_address", "tokenId"],
        "ingestion_type": "snapshot",
    },
    "nft_metadata": {
        "primary_keys": ["network", "contract_address", "tokenId"],
        "ingestion_type": "snapshot",
    },
    "nft_contract_metadata": {
        "primary_keys": ["network", "address"],
        "ingestion_type": "snapshot",
    },
    "nft_floor_prices": {
        "primary_keys": ["network", "contractAddress", "marketplace"],
        "ingestion_type": "snapshot",
    },
}


SUPPORTED_TABLES: list[str] = list(TABLE_SCHEMAS.keys())


# =============================================================================
# Endpoint classification
# =============================================================================
#
# Internal — used by alchemy.py to route requests to the correct host
# and assemble per-endpoint payloads.

PORTFOLIO_TABLES = frozenset(
    {
        "tokens_by_wallet",
        "token_balances_by_wallet",
        "nft_collections_by_wallet",
        "wallet_transfers",
    }
)
PRICES_TABLES = frozenset(
    {
        "token_prices_by_symbol",
        "token_prices_by_address",
        "token_prices_historical",
    }
)
NFT_V3_TABLES = frozenset(
    {
        "nfts_by_wallet",
        "nft_metadata",
        "nft_contract_metadata",
        "nft_floor_prices",
    }
)

# Tables whose Alchemy endpoint accepts only Ethereum mainnet.
ETH_MAINNET_ONLY_TABLES = frozenset({"nft_floor_prices"})

# ``transfers/by-address`` (Transfers By Wallet, beta).  It names
# networks with its own identifiers; the connection-level network is
# mapped through ``TRANSFERS_NETWORK_ALIASES`` first.
TRANSFERS_NETWORKS = frozenset(
    {
        "eth-mainnet",
        "matic-mainnet",
        "arb-mainnet",
        "opt-mainnet",
        "base-mainnet",
        "bnb-mainnet",
        "celo-mainnet",
        "ronin-mainnet",
        "monad-mainnet",
        "monad-testnet",
        "robinhood-mainnet",
        "robinhood-testnet",
        "arc-mainnet",
        "arc-testnet",
        "gnosis-mainnet",
        "gnosis-chiado",
        "elysium-mainnet",
        "avax-mainnet",
        "giwa-sepolia",
        "tempo-mainnet",
        "tempo-moderato",
    }
)
TRANSFERS_NETWORK_ALIASES = {"polygon-mainnet": "matic-mainnet"}
TRANSFERS_CATEGORIES = ("external", "internal", "erc20", "erc721", "erc1155", "specialnft")
# ``internal`` and ``specialnft`` are only served on some networks.
TRANSFERS_INTERNAL_NETWORKS = frozenset(
    {
        "eth-mainnet",
        "base-mainnet",
        "matic-mainnet",
        "arc-mainnet",
        "arc-testnet",
        "robinhood-mainnet",
        "elysium-mainnet",
        "giwa-sepolia",
        "avax-mainnet",
        "bnb-mainnet",
    }
)
TRANSFERS_SPECIALNFT_NETWORKS = frozenset({"eth-mainnet"})
TRANSFERS_DIRECTIONS = ("both", "from", "to")
TRANSFERS_DEFAULT_PAGE_SIZE = 100
# A batch must be fully read before its offset is known, so bound it by
# default; later batches continue from the offset.
TRANSFERS_DEFAULT_MAX_RECORDS = 10_000
# Default records per micro-batch for ``token_prices_historical``.  A
# micro-batch holds whole windows; a multi-year ``start_time`` is read
# over several micro-batches instead of one.
HISTORICAL_DEFAULT_MAX_RECORDS = 10_000
# A 200 response can carry ``error.partialErrors``; ``timeout`` / ``error``
# states are retried this many times before the read fails.
TRANSFERS_PARTIAL_ERROR_RETRIES = 3


# Per-endpoint URL fragments.  Kept here so alchemy.py stays declarative.
PORTFOLIO_PATHS: dict[str, str] = {
    "tokens_by_wallet": "/data/v1/{api_key}/assets/tokens/by-address",
    "token_balances_by_wallet": ("/data/v1/{api_key}/assets/tokens/balances/by-address"),
    "nft_collections_by_wallet": ("/data/v1/{api_key}/assets/nfts/contracts/by-address"),
    "wallet_transfers": "/data/v1/{api_key}/transfers/by-address",
}

PRICES_PATHS: dict[str, str] = {
    "token_prices_by_symbol": "/prices/v1/{api_key}/tokens/by-symbol",
    "token_prices_by_address": "/prices/v1/{api_key}/tokens/by-address",
    "token_prices_historical": "/prices/v1/{api_key}/tokens/historical",
}

# NFT v3 takes the key in an ``Authorization: Bearer`` header, so these
# paths carry no key.  The Prices and Portfolio APIs above document only
# the key-in-path form.
NFT_V3_PATHS: dict[str, str] = {
    "nfts_by_wallet": "/nft/v3/getNFTsForOwner",
    "nft_metadata": "/nft/v3/getNFTMetadata",
    "nft_contract_metadata": "/nft/v3/getContractMetadata",
    "nft_floor_prices": "/nft/v3/getFloorPrice",
}


# =============================================================================
# Retry & request constants
# =============================================================================

RETRIABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
MAX_RETRIES = 5
# Upper bound on a single retry wait, per Alchemy's retry guidance.
MAX_RETRY_WAIT_SECONDS = 64.0
INITIAL_BACKOFF = 1.0  # seconds; doubled after each retry
REQUEST_CONNECT_TIMEOUT = 5
REQUEST_READ_TIMEOUT = 30

DEFAULT_NETWORK = "eth-mainnet"
NATIVE_TOKEN_SENTINEL = "NATIVE"
