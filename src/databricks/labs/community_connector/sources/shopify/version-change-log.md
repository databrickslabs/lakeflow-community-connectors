# `shopify` connector version history

Newest releases first. Versions match `version` in `sources/shopify/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.2 — 2026-12-19 - PATCH

### Changes
- When `max_records_per_batch` cuts a CDC batch, keep reading records that share the last emitted `updated_at` and stop at the first strictly greater value, so same-second ties are not skipped on the next microbatch. For `fulfillments` and `refunds`, read the current order in full, then look ahead through later orders only while the order's own `updated_at` is not after the batch's maximum child cursor, and emit children whose cursor is at or before that maximum, so same-timestamp ties in later orders are not skipped on the next microbatch. Orders are requested with `order=updated_at asc` so the look-ahead stops at the first later order updated after that maximum.

### Compatibility
- Existing pipelines keep working. `customers`, `products`, `orders`, `fulfillments` and `refunds` may now emit extra rows past the cap when they share the cap-boundary timestamp. A tie group larger than the cap is unbounded, so a batch can exceed `max_records_per_batch` by the size of that tie group. After the cap, `fulfillments` and `refunds` look ahead only through later orders whose `updated_at` is at or before the batch's maximum child cursor, which adds one sub-resource request per such order rather than one per remaining order in the window. Those extra requests repeat on every capped batch.
- In `fulfillments` and `refunds`, a child of a later order can still be skipped when that order was edited again after the batch's maximum child cursor, as in 0.1.1. The look-ahead stops before such an order. Older children in later orders that the look-ahead still reads are kept.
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
