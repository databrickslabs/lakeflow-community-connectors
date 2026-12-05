---
name: validate-incremental-sync
description: Validate that a connector's incremental sync (cdc, cdc_with_deletes and append tables) tracks offsets, filters records without losing any, and reports deletes. Use after the test suite passes, and before a connector is marked ready.
disable-model-invocation: true
---

# Validate Incremental Sync Behavior

## Goal

Prove, on the connector's own test data, that incremental sync is right:

1. The offset the connector returns is the position of the last record it returned.
2. Passing an offset returns only records at or after it, and loses none.
3. The connector stops (the offset stops moving) when the source has nothing new.
4. Deletes, for `cdc_with_deletes` tables, come back with the primary key and the cursor.

Use the test suite for the basic contract. This skill checks the behavior the suite does not.

## Scope

- **Covered:** `cdc`, `cdc_with_deletes`, and `append` tables. All three read incrementally with an
  offset (see `implement-connector` for the rules), so all three need these checks.
- **Covered offset shapes:** a single cursor (`{"updated_since": "..."}`), or a cursor with other
  keys (`{"team_id": "...", "updated_since": "..."}`).
- **Not covered:** `snapshot` tables (no offset). Opaque delta tokens and page tokens are covered only
  by the resume rule in the test skill, not here.

## Prerequisites

- The test suite passes in simulate mode (`test-and-fix-connector`, section 3).
- The table list and each table's `ingestion_type`, `primary_keys` and `cursor_field` come from
  `read_table_metadata`. Do not guess them.
- Simulate mode for the checks by default. Run against a live sandbox only when the user asks, and
  only in read-only mode.

Use the venv's interpreter by path. One command per call.

```bash
env -u CONNECTOR_TEST_MODE .venv/bin/python -m pytest tests/unit/sources/{source_name}/ -q
```

---

## Step 1: Read the offset code

Open the connector's `read_table` and find:

- how `start_offset` is used (which key, what it filters with on the source);
- how the returned offset is computed (from which records, with which key);
- whether a lookback is applied (it must be applied once per trigger, not on each page, per `implement-connector`).

Record the answers in the report table of Step 4.

## Step 2: Get the table metadata

```python
from tests.unit.sources.test_utils import load_config
from databricks.labs.community_connector.sources.{source_name}.{source_name} import {SourceName}LakeflowConnect

connector = {SourceName}LakeflowConnect(load_config())
for table in connector.list_tables():
    print(table, connector.read_table_metadata(table, {}))
```

Keep only the incremental tables: `ingestion_type` in `cdc`, `cdc_with_deletes`, `append`. For each
one, note `primary_keys` and `cursor_field`. If a table's metadata has no `cursor_field`, report it;
an incremental table without a cursor cannot be checked here and is a finding.

`load_config()` reads `CONNECTOR_TEST_CONFIG_JSON` or `CONNECTOR_TEST_CONFIG_PATH`, and raises when neither
is set. In simulate mode, build the connector from the test class's `replay_config` instead.

## Step 3: Check the offset against the records

For each incremental table, read the first batch with a small batch size:

```python
table = "{table}"
opts = {"max_records_per_batch": "100"}   # the connector's option name; check table options in the code

records, offset = connector.read_table(table, {}, opts)
batch = list(records)
cursor = "{cursor_field}"                  # from the metadata, not a guess
values = [r[cursor] for r in batch if r.get(cursor) is not None]
```

Check each of these, and report pass or fail with the evidence:

| Check | Rule |
|---|---|
| Offset is not empty | `offset` has the cursor key. An empty offset on an incremental table is a fail. |
| Offset is the last cursor | Its cursor value equals the maximum cursor among `batch` records (or the documented init-time cap, if the connector caps). Compare parsed values, not strings. |
| Nothing returned is behind the offset | Re-reading from `offset` returns no record with a cursor below it. |
| Termination | Reading again from the returned offset returns no record and the same offset, once the source has nothing new. |

For timestamps, parse before you compare:

```python
from datetime import datetime

def ts(value):
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
```

Compare `ts(a) < ts(b)`, never `a < b` on strings. Timestamps with `Z` and `+00:00` sort wrongly as strings.

## Step 4: The midpoint check (no records lost)

This is the check that catches data loss. It needs at least four records with distinct cursor values.

```python
full_records, _ = connector.read_table(table, {}, {"max_records_per_batch": "1000"})
full = list(full_records)
ordered = sorted(full, key=lambda r: ts(r[cursor]))
midpoint_record = ordered[len(ordered) // 2]
midpoint = midpoint_record[cursor]

filtered_records, _ = connector.read_table(table, {offset_key: midpoint}, {"max_records_per_batch": "1000"})
filtered = list(filtered_records)
```

Here `offset_key` is the key in the offset that holds the cursor (from Step 1). Check:

| Check | Rule |
|---|---|
| Nothing behind the midpoint | Every record in `filtered` has `ts(r[cursor]) >= ts(midpoint)` (or `>` if the connector documents strict). |
| No loss | Every record in `full` with `ts(r[cursor]) > ts(midpoint)` appears in `filtered`. Match by the primary key, not by counts. |
| Ties kept | Records in `full` that share the midpoint cursor value are either all in `filtered`, or the connector documents that it re-reads them. A tie that is split and not documented is a fail. |
| Filter, not a window | `len(filtered) < len(full)` when the midpoint is not the first record. This check only shows that the filter does something. It does not prove correctness on its own. |

A connector that uses a sliding window (`implement-connector`, Strategy A) returns records only up to
the window end. The no-loss check then applies to the records up to the window end: compare against
the full read limited to the same window, and state the window in the report.

## Step 5: Deletes (cdc_with_deletes only)

Skip this step for other ingestion types.

```python
deleted_records, deleted_offset = connector.read_table_deletes(table, {offset_key: "{earliest}"}, opts)
deleted = list(deleted_records)
```

Check:

| Check | Rule |
|---|---|
| Shape | Every deleted row has every primary key field and the cursor field (see `implement-connector`, Implementation Requirements, Deletes). |
| Window | Deleted rows are at or after the offset you passed. |
| Not in the normal read | A primary key returned as deleted does not appear as a live row in a full read taken after the delete. If the sandbox has no deleted rows, report `deletes: unverified (no deleted rows in sandbox)`. Do not report pass. |

## Step 6: Document findings

Fill this in for each incremental table, in the report:

```markdown
## Incremental sync validation: {source_name}

### Offset structure
- Offset keys: `{offset_key}`
- Cursor field (from metadata): `{cursor_field}`
- Offset computed from: max `{cursor_field}` of returned records (or the init-time cap: ...)
- Lookback applied: yes/no, once per trigger

### Results

| Table | ingestion_type | Offset is last cursor | Nothing behind offset | Termination | No loss at midpoint | Deletes |
|---|---|---|---|---|---|---|
| {table} | cdc | pass/fail | pass/fail | pass/fail | pass/fail | n/a |

### Unverified
- {table}: {reason, for example "sandbox has no deleted rows"}

### Code references
- Offset computed: `{source_name}.py:{line}`
- Offset used for filtering: `{source_name}.py:{line}`
```

Any failed row blocks the connector. Name the file and line.

## Common issues

### 1. Offset not updated correctly

```python
# BAD: returns the same offset every time, so the trigger never advances
return iter(records), start_offset

# GOOD: the max cursor of the records returned
max_cursor = max(r[cursor_field] for r in records) if records else start_offset.get(OFFSET_KEY)
return iter(records), {OFFSET_KEY: max_cursor}
```

### 2. Offset not used for filtering

```python
# BAD: ignores start_offset, so every trigger re-reads the whole source
def read_table(self, table_name, start_offset, table_options):
    records = self._fetch_all()

# GOOD: filters on the source side
def read_table(self, table_name, start_offset, table_options):
    updated_since = start_offset.get(OFFSET_KEY)
    records = self._fetch_with_filter(updated_since=updated_since)
```

### 3. Offset key mismatch

```python
# BAD: reads one key and writes another
start_offset.get("since")
return iter(records), {"updated_since": max_val}

# GOOD: one constant for both
OFFSET_KEY = "updated_since"
```

### 4. Ties split at a batch boundary

If the batch stops in the middle of records that share a cursor value, and the table is `append`,
the next trigger re-reads them and the rows duplicate. For `cdc` tables the upsert absorbs the
duplicates. Check which case the table is and that the connector handles it.

### 5. Dropped records at the page edge

If the connector stops reading when the page is full and the last page is partly consumed, the
rest of that page is lost. The midpoint check (Step 4) finds this.

## When to use

- After the test suite passes (`test-and-fix-connector`), for every connector with an incremental table.
- Before a connector is marked ready (`validate-connector`).
- When an incremental bug is reported.

## Workflow

```
1. Read read_table (Step 1)
2. Get metadata; keep the incremental tables (Step 2)
3. Check offset and termination on the first batch (Step 3)
4. Midpoint check for no loss (Step 4)
5. Deletes for cdc_with_deletes (Step 5)
6. Write the report (Step 6)
```

## Quick reference

```python
from tests.unit.sources.test_utils import load_config
from databricks.labs.community_connector.sources.{source_name}.{source_name} import {SourceName}LakeflowConnect

connector = {SourceName}LakeflowConnect(load_config())
connector.list_tables()
connector.read_table_metadata("table_name", {})
records, offset = connector.read_table("table_name", {}, {"max_records_per_batch": "100"})
records, offset = connector.read_table("table_name", {"updated_since": "2024-06-01T00:00:00Z"}, {})
```
