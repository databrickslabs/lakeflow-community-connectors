# `alchemy` connector version history

Newest releases first. Versions match `version` in `sources/alchemy/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-09 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Alchemy (Portfolio, Prices, and NFT v3 APIs).
- **Connection:** API key, plus an optional connection-level `network` (default `eth-mainnet`).
- **Tables (11):** `nft_collections_by_wallet`, `nft_contract_metadata`, `nft_floor_prices`, `nft_metadata`, `nfts_by_wallet`, `token_balances_by_wallet`, `token_prices_by_address`, `token_prices_by_symbol`, `token_prices_historical`, `tokens_by_wallet` and `wallet_transfers`.
- **Ingestion types:** `append` (2), `snapshot` (9).
- **Renamed before release:** earlier drafts of this PR had a `wallet_transactions` table, built on Alchemy's Transaction History endpoint (`transactions/history/by-address`). It is replaced by `wallet_transfers`, built on Transfers By Wallet (`transfers/by-address`), because the old endpoint returned HTTP 500 for every wallet and network on 2026-12-09. `wallet_transactions` was never released, so no pipeline needs to change.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.2.0,<1.0` (batch reads of `wallet_transfers` and `token_prices_historical` follow the offsets through `batch_read_follows_offsets`, added in 0.2.0).

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/172
