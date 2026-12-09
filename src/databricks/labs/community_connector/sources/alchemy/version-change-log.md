# `alchemy` connector version history

Newest releases first. Versions match `version` in `sources/alchemy/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.0 — 2026-12-09 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Alchemy (Portfolio, Prices, and NFT v3 APIs).
- **Connection:** API key, plus an optional connection-level `network` (default `eth-mainnet`).
- **Tables (11):** `nft_collections_by_wallet`, `nft_contract_metadata`, `nft_floor_prices`, `nft_metadata`, `nfts_by_wallet`, `token_balances_by_wallet`, `token_prices_by_address`, `token_prices_by_symbol`, `token_prices_historical`, `tokens_by_wallet` and `wallet_transactions`.
- **Ingestion types:** `append` (2), `snapshot` (9).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0,<1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/172
