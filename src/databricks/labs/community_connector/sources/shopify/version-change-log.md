# `shopify` connector version history

Newest releases first. Versions match `version` in `sources/shopify/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 1.0.0 — 2026-12-21 - MAJOR

### Changes
- When `max_records_per_batch` cuts a CDC batch, keep reading records that share the last emitted `updated_at` and stop at the first strictly greater value, so same-second ties are not skipped on the next microbatch. For `fulfillments` and `refunds`, finish the current order in full, then look ahead through at most 10 later parent orders and emit children whose cursor is at or before the batch's maximum child cursor (`ts <= max_seen`), so same-timestamp ties and older children in those later orders are not skipped on the next microbatch.

### Compatibility
- Breaking change affecting `customers`, `products`, `orders`, `fulfillments` and `refunds`: tables ingested with 0.1.1 may be missing rows that shared a cap-boundary timestamp, and `fulfillments` / `refunds` may also be missing older children of later orders. A tie group larger than the cap is unbounded, so a batch can exceed `max_records_per_batch` by the size of that tie group.
- After the cap, `fulfillments` and `refunds` issue at most 10 extra sub-resource GETs per capped batch. Shopify REST's leaky bucket is about 2 extra requests per second, so 10 GETs is a few seconds of budget and covers a same-second tie group that spilled across a handful of later orders. Children in orders past that bound can still be skipped.
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- Run a full refresh of `customers`, `products`, `orders`, `fulfillments` and `refunds` after upgrading. Tables ingested with 0.1.1 can be missing rows that 0.1.1 skipped; the cursor offset has moved past them, so incremental reads will not recover those rows.
- No action required for `locations` or `inventory_levels`.

### Rollback
- Downgrading to 0.1.1 restores skipping same-timestamp records and older later-order children when a batch cap lands inside a tie group; prefer a forward fix.

### References
- Issue: https://github.com/databrickslabs/lakeflow-community-connectors/issues/356
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/377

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
