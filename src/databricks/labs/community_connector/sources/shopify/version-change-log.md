# `shopify` connector version history

Newest releases first. Versions match `version` in `sources/shopify/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.2 — 2026-12-19 - PATCH

### Changes
- When `max_records_per_batch` cuts a CDC batch, keep reading records that share the last emitted `updated_at` and stop at the first strictly greater value, so same-second ties are not skipped on the next microbatch. For `fulfillments` and `refunds`, finish the current order in full, then look ahead through every remaining order in the window and emit children whose cursor equals the batch's maximum child cursor, so same-timestamp ties in later orders are not skipped on the next microbatch even when those orders were edited after the boundary.

### Compatibility
- Existing pipelines keep working. `customers`, `products`, `orders`, `fulfillments` and `refunds` may now emit extra rows past the cap when they share the cap-boundary timestamp. A tie group larger than the cap is unbounded, so a batch can exceed `max_records_per_batch` by the size of that tie group.
- After the cap, `fulfillments` and `refunds` issue one extra sub-resource GET per remaining order in the `updated_at` window, on every capped batch. A small `max_records_per_batch` therefore repeats that full-window walk and can hit Shopify rate limits. Older children in later orders (cursor below the batch maximum) are still skipped; a parent-order cursor redesign is left to a follow-up.
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- No action required.

### Rollback
- Downgrading to 0.1.1 restores skipping same-timestamp records when a batch cap lands inside a tie group.

### References
- Issue: https://github.com/databrickslabs/lakeflow-community-connectors/issues/356

## 0.1.1 — 2026-12-16 - PATCH

### Changes
- Picks up the framework's data-loss fixes (framework 0.2.0): micro-batch replay no longer leaves a gap, the delete stream always reads deletes, and binary and large integer values are no longer corrupted.

### Compatibility
- No configuration change.

### Upgrade instructions
- No action required. To repair rows ingested with corrupted values, run a full refresh of the affected tables.

### Rollback
- Safe. Downgrading brings back the framework issues listed above.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/387

## 0.1.0 — 2026-11-03 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** Shopify.
- **Connection:** Admin API access token.
- **Tables (7):** `customers`, `fulfillments`, `inventory_levels`, `locations`, `orders`, `products` and `refunds`.
- **Ingestion types:** `append` (1), `cdc` (5), `snapshot` (1).

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295
