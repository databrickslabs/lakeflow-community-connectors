---
name: write-back-testing
description: Implement test utilities that write test data to a non-production source, and validate the write, read and delete cycle end to end, with cleanup. Use only when a connector supports write-back and a non-production sandbox is available.
disable-model-invocation: true
---

# Implement Write-Back Testing

## Goal

Test the write → read → delete cycle against a real non-production sandbox:

1. A row the connector can write is returned by a later read, with the expected values.
2. A row the connector deleted at the source comes back from `read_table_deletes`, and is gone from a normal read.
3. Everything the tests wrote is removed when the tests end.

**Only use a non-production sandbox.** Write operations create real data in the source. Ask the
user to name the sandbox before you write any test that writes, and record the name in the report.

## Prerequisites

- The write-back section of the connector's API doc (typically `src/databricks/labs/community_connector/sources/{source_name}/{source_name}_api_doc.md`). If there is none, stop and report it.
- Simple read tests pass in simulate mode (`test-and-fix-connector`).
- Credentials for the sandbox, through `CONNECTOR_TEST_CONFIG_PATH` (a file outside the repo, such as `~/secrets/{source_name}.json`) or `CONNECTOR_TEST_CONFIG_JSON`. Never write a credential value into a file in the repo, a test, a report, or a commit.

---

## Step 1: Create the test utils

Create `tests/unit/sources/{source_name}/{source_name}_test_utils.py`. It implements the interface in `tests/unit/sources/lakeflow_connect_test_utils.py`. The base class `LakeflowConnectWriteTestUtils` has no-op defaults. Override only what the source supports.

Use the write-back API doc for the endpoints, the payload shape, the field mapping, the required fields, and any delay the doc requires.

**Methods:**

- `list_insertable_tables()`: names of the tables the source supports writing. Each must also be in `list_tables()`.
- `generate_rows_and_write(table_name, number_of_rows)`: writes rows with unique, identifiable values and returns `(success, written_rows, column_mapping)`.
- `list_deletable_tables()`: names of `cdc_with_deletes` tables only. The test checks the ingestion type.
- `delete_rows(table_name, number_of_rows)`: deletes rows the utils wrote (or existing rows it created) and returns `(success, deleted_rows, column_mapping)`.
- `cleanup()`: deletes every row this run wrote, including any left from an earlier failed run that carries the same prefix. The harness has no cleanup hook, so the test file needs a teardown fixture that calls it (see Step 5).

**Rules for the test data:**

- Prefix every generated value with a run marker, for example `wb_<run-id>_`, where the run id is `uuid.uuid4().hex[:8]` created once per run. Use it so that cleanup removes only this run's rows.
- Put the run marker in a field the connector reads back (a name, a description, a tag). Do not rely on ids alone.
- Keep the number of rows small (1 to 3).

**`column_mapping`:** maps a field in `written_rows` or `deleted_rows` to the path the connector returns from `read_table` or `read_table_deletes`. Use dot notation for nested paths (`{"email": "properties.email"}`), and a rename when the connector normalizes names (`{"language": "user_language"}`).

**Waits:** read the consistency delay from the API doc. Make it a class attribute with a default (for example 5 seconds) and override it per source. Do not hard-code 60 seconds in a method.

**Retries:** retry 429, 500 and 503 with a bounded backoff. Do not retry a 400 or 403; report it.

## Step 2: Wire the test class

Modify `tests/unit/sources/{source_name}/test_{source_name}_lakeflow_connect.py`. The write-back mixin goes before the base class:

```python
from databricks.labs.community_connector.sources.{source_name}.{source_name} import {SourceName}LakeflowConnect
from tests.unit.sources.{source_name}.{source_name}_test_utils import LakeflowConnectWriteTestUtils
from tests.unit.sources.test_suite import LakeflowConnectTests
from tests.unit.sources.test_write_back_suite import LakeflowConnectWriteBackTests


class Test{SourceName}Connector(LakeflowConnectWriteBackTests, LakeflowConnectTests):
    connector_class = {SourceName}LakeflowConnect
    test_utils_class = LakeflowConnectWriteTestUtils
```

The MRO order matters: the write-back mixin must come first so its `setup_class` runs and chains to the base.

Setup errors must surface as errors, not skips. If `test_utils_class(...)` raises during setup, the
mixin catches the exception, and its tests skip with "No test_utils_class configured". The harness is
not changed by this skill, so treat that skip as a failure: after you write the utils, run the test
class once in live mode, check that `test_list_insertable_tables` ran and did not skip, and fix the
constructor error if it did.

## Step 3: Run the tests (live mode only, sandbox only)

The write-back tests skip unless the mode is exactly `live`:

```bash
CONNECTOR_TEST_MODE=live CONNECTOR_TEST_CONFIG_PATH=~/secrets/{source_name}.json .venv/bin/python -m pytest tests/unit/sources/{source_name}/ -q -k "test_list_insertable_tables or test_list_deletable_tables or test_write_to_source or test_incremental_after_write or test_delete_and_read_deletes" --junitxml=tests/unit/sources/{source_name}/junit-writeback.xml
```

Do not use `CONNECTOR_TEST_MODE=record`. It is a deprecated alias, and the write-back guard compares the raw value.

Read-only live runs must not execute these five tests. They write to the source. Either do not mix
`LakeflowConnectWriteBackTests` into the class that a read-only run uses, or deselect the five tests
by exact name:

```bash
CONNECTOR_TEST_MODE=live CONNECTOR_TEST_CONFIG_PATH=<path> .venv/bin/python -m pytest tests/unit/sources/{source_name}/ -q -k "not test_list_insertable_tables and not test_list_deletable_tables and not test_write_to_source and not test_incremental_after_write and not test_delete_and_read_deletes"
```

Do not use a bare `write` or `delete` filter: the base suite has `test_read_table_deletes`, which is a read test.

Read the junit file. A test that skipped is not a pass. Explain each skip.

| Test | What it checks |
|---|---|
| `test_list_insertable_tables` | Every insertable table is in `list_tables()`. |
| `test_write_to_source` | `generate_rows_and_write` returns `(True, rows, mapping)` with non-empty rows and mapping. |
| `test_incremental_after_write` | An initial read captures the offset. One row is written. A fresh connector instance reads from that offset, and the written row is present, using `column_mapping`. |
| `test_list_deletable_tables` | Every deletable table is in `list_tables()` and is `cdc_with_deletes`. |
| `test_delete_and_read_deletes` | One row is deleted; its primary key appears in `read_table_deletes`. |

## Step 4: Add the delete checks (cdc_with_deletes only)

The built-in delete test checks only that the primary key appears in the deletes. Add these to the
utils or to a connector-specific test in the same file:

1. **Normal read after delete.** Read the table with a full read after the delete. The deleted row's primary key must not be a live row.
2. **Tombstone shape.** The deleted row has every primary key field and the cursor field, with the cursor at or after the offset from before the delete.
3. **Not returned again.** A read from the offset captured after the delete returns no record for that primary key.

Allow the eventual-consistency wait from Step 1 before each check. If the source does not reflect a delete in normal reads, record that in the API doc and in the report instead of weakening the check.

## Step 5: Cleanup

Cleanup is required.

1. The utils record every row they write. A teardown fixture in the test file calls `cleanup()`, even when the test fails.
2. After the run, do a read of each insertable table and confirm no row with this run's marker remains (or the rows are marked deleted, if the source only soft-deletes). Report the result.
3. If cleanup fails, report the marker and the rows left behind, so a person can remove them. Do not delete rows that do not carry the run marker.

## Common issues

**Write fails (400 or 403)**
- Check that the credentials have write permission in the sandbox.
- Check the required fields in the write-back API doc. Generated data must match the schema.

**Incremental read does not see the new row**
- Allow the consistency wait after the write (see Step 1). Typical values are 5 to 60 seconds; use the API doc's number.
- The test creates a fresh connector, so a connector that caps its cursor at init time will see the new row. If it does not, check that the new row's cursor is newer than the captured offset.

**Written row not found in read or deletes**
- Compare the written field names with the names the connector returns.
- Fix `column_mapping` for nesting or renaming. Use dot notation for nested paths.
- For deletes, check the delay after the delete.

**Test data from an earlier run is still in the sandbox**
- Check that the marker is unique per run, and that cleanup ran. Report any leftover rows.

## Done when

1. The five tests in Step 3 ran (none skipped) in live mode against the named sandbox, and passed.
2. The delete checks in Step 4 ran for every `cdc_with_deletes` table that supports deletes.
3. Cleanup ran, and a read shows no rows with this run's marker.
4. No credential value appears in the utils, the test file, the report or the junit output.
5. The report names the sandbox, the run marker, and each skip with its reason.
