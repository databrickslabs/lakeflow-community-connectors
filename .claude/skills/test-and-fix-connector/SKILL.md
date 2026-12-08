---
name: test-and-fix-connector
description: "Single step only: write and run the per-source pytest suite, check that it tests behavior (values, incremental sync, pagination, failures), diagnose failures, and fix the connector or simulator without weakening tests. Branches on mode={simulate|record}. Use /develop-connector for the full flow."
disable-model-invocation: true
---

# Test and Fix the Connector

## Goal

Validate the **{source_name}** connector with its pytest suite. A passing suite must show
that the connector returns the right values, reads incrementally without losing or duplicating
records, and fails loudly on bad responses. Fix the connector or the simulator until the
suite passes, and never make a test pass by weakening it.

| Mode | When | Inputs | Diagnostic posture |
|---|---|---|---|
| `simulate` | Phase 1 (`/develop-connector`) | Connector and `endpoints.yaml` exist; no credentials | Both connector and simulator are unverified. Judge each failure against the API doc. |
| `record` | Phase 2 (`/validate-connector`) | Live credentials; run with `CONNECTOR_TEST_MODE=live`; the live run is authoritative | The API doc is the reference. Drift is evidence to check, not a verdict. |

Read the mode you were given and follow only the sections marked for it.

## 0. Rules (both modes)

- **Write the tests before running them.** Read the connector and the reference test first. Do
  not run exploratory scripts before the test file exists.
- **Run pytest synchronously.** Never in the background. Do not poll output files.
- **One command per call.** No `cd`, `&&`, `;`, pipes or `source` in a single command. Use the
  venv's interpreter by path (`.venv/bin/python -m pytest ...`).
- **Never weaken a test to make it pass.** Do not delete an assertion, loosen an assertion, add a
  `pytest.skip`, or change a corpus record so the connector's current output matches. If an
  expectation is wrong, change it and cite the API doc line that shows it, in a comment above the
  assertion. If the connector is wrong, fix the connector.
- **Check the test output, not the exit code.** Read the summary line. A run with skipped tests
  is not a pass until every skip has a documented reason (section 4).
- **Stay in scope.** Change files only under `src/.../sources/{source_name}/`,
  `src/.../source_simulator/specs/{source_name}/`, and `tests/unit/sources/{source_name}/`.

## 1. Test file

Create `tests/unit/sources/{source_name}/test_{source_name}_lakeflow_connect.py` if it does
not exist. Follow `tests/unit/sources/example/test_example_lakeflow_connect.py` for the class
shape: subclass `LakeflowConnectTests`, set `connector_class`, set `simulator_source =
"{source_name}"`, set `replay_config = {...}` with stand-in credentials, and set
`sample_records` to a small number (5 to 20).

If the connector implements `SupportsPartition` or `SupportsPartitionedStream`, also subclass
`SupportsPartitionedStreamTests` (see `tests/unit/sources/test_partition_suite.py`).

Write-back tests are a separate mixin, `LakeflowConnectWriteBackTests`. Mix it in only when the
connector supports writes. It must appear before `LakeflowConnectTests` in the base list. Write-back
is covered by the `write-back-testing` skill. If the write-back utils fail to construct, the mixin
catches the error and its tests skip with `No test_utils_class configured`. Treat that skip as a
failure and fix the constructor error.

### 1.1 Connector-specific tests (required)

The base suite checks shapes. Add a module (in the same test file, or `test_{source_name}_unit.py`)
with these tests, using the connector's own fakes or the simulator. Each test has a docstring
line that names the bug it catches.

**Minimum set, for every connector:**

1. At least three tests of your own, and at least one of them asserts a value (`assert record["id"] == "..."`),
   not only a type or a key.
2. **Field mapping**: a nested field is read from the right path; a field absent from the response
   becomes `None`, not `{}`.
3. **Errors**: a missing or invalid credential raises an error whose text does not contain the
   credential value (use a sentinel token and assert it is absent); an invalid table option
   raises.

**For every incremental table** (`cdc`, `cdc_with_deletes`, `append`):

4. **Offset filter**: a read with a midpoint offset returns only records at or after the cursor
   (or strictly after, whichever the connector documents). Assert on the values.
5. **No loss**: every record in a full read whose cursor is after the midpoint appears in the
   filtered read. Match by primary key.
6. **Offset equals max cursor** of the records returned (or the documented init-time cap).
7. **Termination**: a read with the returned offset returns no records and the same offset.
8. **Ties at a batch boundary**: with a small `max_records_per_batch`, two records sharing the
   boundary cursor are both returned in the same batch, or neither is.

**For every paginated table:**

9. A table with more records than one page returns all of them, once each, in order. Assert the
   count and the ids.
10. An empty table returns an empty iterator and an offset that does not move.

**For every connector with a persisted page token or a partitioned read:**

11. Resuming from a persisted token returns each record exactly once across the resumed pages.
12. For partitioned reads: the union of `read_partition` over all partitions equals a full read
    (no gap, no overlap).

**For every failure path the connector handles:**

13. A 429 with `Retry-After` is retried after the delay; a 5xx is retried a bounded number of
    times; a non-retryable 4xx raises. Use a fake session that returns the sequence.
14. Every HTTP call has a `timeout`.

Set `replay_config` to fake credentials. Do not mock the connector class itself; mock only the
HTTP session or the simulator's response.

## 2. Corpus (simulate mode)

The corpus is what simulate mode replays. A corpus that is only synthesized from schema shapes
cannot exercise incremental or pagination behavior.

1. Use the API doc's documented example responses as seeds where they exist.
2. Otherwise synthesize with `write_corpus_from_schemas` (`source_simulator/tools/corpus_from_schema.py`).
   Run it with one `.venv/bin/python -c` call. Do not use `&&` or heredocs:

   ```bash
   .venv/bin/python -c "from pathlib import Path; from databricks.labs.community_connector.sources.{source_name}.{source_name} import {SourceName}LakeflowConnect; from databricks.labs.community_connector.source_simulator.tools.corpus_from_schema import write_corpus_from_schemas; write_corpus_from_schemas(connector={SourceName}LakeflowConnect({...replay_config from the test class...}), output_dir=Path('src/databricks/labs/community_connector/source_simulator/specs/{source_name}/corpus'), records_per_table=5)"
   ```
3. Edit the corpus so that, for each table:
   - at least three records;
   - for an incremental table, at least two distinct cursor values and one repeated cursor value;
   - for a paginated table, more records than one page (the page size the simulator spec declares);
   - at least one optional field is `null` in one record;
   - at least one nested object, where the schema has one.
4. Keep the corpus deterministic. Do not use wall-clock time in corpus values; use fixed timestamps.

## 3. Simulate-mode run

Run these in order. Each must pass before the next.

### 3.1 Confirm inputs

- `src/.../sources/{source_name}/{source_name}.py` exists.
- `src/.../source_simulator/specs/{source_name}/endpoints.yaml` exists. If it is missing, report it and stop. Do not write it.
- `.venv` exists. If not, create it with `python3.10 -m venv .venv`, then run `.venv/bin/pip install -e ".[dev]"`.

### 3.2 Build the corpus (section 2), then run the suite

```bash
env -u CONNECTOR_TEST_MODE .venv/bin/python -m pytest tests/unit/sources/{source_name}/ -q --junitxml=tests/unit/sources/{source_name}/junit-simulate.xml
```

`env -u` removes the variable for this run only. If `CONNECTOR_TEST_MODE` is set in your
shell, say so in your report.

Read the summary line. Read the junit file for the skip list.

### 3.3 Run the suite a second time

Run the same command again. The outcome of every test must be the same. A difference is a
determinism bug (usually an unfrozen clock or an unseeded random value). Fix it before you go on.

### 3.4 Check the network guard

Run the suite through the socket guard so that any call to a real host fails:

```bash
env -u CONNECTOR_TEST_MODE .venv/bin/python -c "import socket, pytest, sys; socket.socket.connect = lambda *a, **k: (_ for _ in ()).throw(OSError('network disabled in simulate')); sys.exit(pytest.main(['tests/unit/sources/{source_name}/', '-q']))"
```

If a test fails with `network disabled in simulate`, the connector reads a URL the simulator spec
does not cover. Add the endpoint to `endpoints.yaml` if the API doc documents it, or stop and
report the URL.

## 4. Skips

A skip is allowed only for these reasons, and each one must appear in the report:

- the connector is not partitioned (partition tests);
- no table is `cdc_with_deletes` (delete tests), or the connector has no `read_table_deletes`;
- the connector has no write-back utils (write-back tests);
- column population is checked only in simulate mode (live runs).

Any other skip fails the stage. Remove the skip by fixing the cause, or report it.

## 5. Diagnose and fix (simulate)

When a test fails, decide which side is wrong by reading the API doc for the behavior:

- **Connector bug**: the connector does not do what the API doc says (wrong path, wrong pagination,
  wrong offset, off-by-one at the page edge, schema does not match the records it yields).
  Fix the connector.
- **Spec bug**: `endpoints.yaml` describes the API wrongly (wrapper key, pagination style, a param
  role, a missing endpoint). Fix the spec, and cite the API doc line in your report.
- **Corpus bug**: a record breaks a rule in section 2 (duplicate primary key, non-monotonic cursor
  where the API sorts). Re-generate or hand-edit the record.
- **Test bug**: the expectation is wrong for the API doc. Fix the test, and cite the API doc line in a
  comment above the assertion.

Do not change a test or a corpus record only because the connector's output is different from it.
Iterate until the suite passes, then go to section 8.

## 6. Record mode (Phase 2, `mode=record`)

Record mode runs the same suite against the real source with `CONNECTOR_TEST_MODE=live`. It is
read-only: the write-back tests must not run here (see section 6.2 and the `write-back-testing` skill).

### 6.1 Confirm inputs

- The simulate-mode suite passes (section 3).
- Credentials reach the test through `CONNECTOR_TEST_CONFIG_PATH` (a file outside the repo, such
  as `~/secrets/{source_name}.json`) or `CONNECTOR_TEST_CONFIG_JSON`. The only in-repo credentials file
  that is gitignored is `tests/unit/sources/{source_name}/configs/dev_config.json`; use it only when the
  user asks. Never write a credential value into a test, a fixture, a report, or a commit.

### 6.2 Run read-only

```bash
CONNECTOR_TEST_MODE=live CONNECTOR_TEST_CONFIG_PATH=<path> .venv/bin/python -m pytest tests/unit/sources/{source_name}/ -q -k "not test_write_to_source and not test_incremental_after_write and not test_delete_and_read_deletes and not test_list_insertable_tables and not test_list_deletable_tables" --junitxml=tests/unit/sources/{source_name}/junit-live.xml
```

Use `live`, not `record`. The write-back skip check compares the raw `CONNECTOR_TEST_MODE` value,
so under `record` a write-back setup problem shows up as a silent skip. The `-k` filter names the
five write-back tests exactly; a bare `write` or `delete` filter would also select
`test_read_table_deletes`, which is a read test. If the class used for the live run does not mix in
`LakeflowConnectWriteBackTests`, the filter is not needed.

### 6.3 Read the validator

The validator writes `cassettes/<cassette>.validation.json` and `.coverage.json` next to the tests.

- A mismatch is evidence. First check the response against the API doc. If the API doc agrees with
  the live response, the **spec** is wrong, so fix the spec (`wrapper`, `pagination_style`, param
  roles). If the API doc agrees with the simulator spec and the connector returned the wrong
  records, the **connector** is wrong. Do not fix the spec to match wrong connector output.
- Every endpoint in `endpoints.yaml` must be hit live, or the report must say why not.

### 6.4 Judge the incremental behavior on live data

Run the checks in section 1.1 items 4-8 against the sandbox, using a small `max_records_per_batch`
from `configs/dev_table_config.json` when the default would read too much. A table with zero rows
is `unverified` and must be listed in the report. Do not report it as a pass.

### 6.5 Re-run in simulate

After the live fixes, run section 3 again. The corpus may have changed from the live cassette. The
suite must pass in simulate mode before you stop.

## 7. Debugging hangs and slow tests

A test that hangs has an HTTP call that never returns.

1. Enable debug logging: `-s --log-cli-level=DEBUG`. If `urllib3` logs a connection with no response, the call is hanging.
2. Reproduce the exact request in a short script.
3. Remove one query parameter at a time. Common causes: unbounded history (`date_range=all`),
   ascending sort on a large set, no date filter.
4. Start with the most constrained query (small `limit`, narrow window). Relax it until it breaks.
5. Every request must have a timeout. For tests, use a short one (10 seconds) so failures show quickly.
6. If a request times out, do not raise the timeout. Halve the window or the limit and try again.

## 8. Done when

All of these hold. Report each with its result.

1. Simulate suite passes in two runs with the same outcome (section 3.3).
2. Network guard passes (section 3.4).
3. Every skip is in the allowed list (section 4).
4. Connector-specific tests from section 1.1 exist, and every incremental and paginated table has
   the tests that apply to it.
5. Corpus meets section 2 for every table.
6. No assertion was removed or loosened, and no skip was added, unless a comment cites the API
   doc line. Say so in the report.
7. Live run (if credentials exist): read-only, every table read or listed as unverified, every
   endpoint hit or reported, incremental checks passed on live data.
8. Simulate suite passes again after any live change.

## Merge files

After completion, run `.venv/bin/python tools/scripts/merge_python_source.py {source_name}` to
regenerate `_generated_{source_name}_python_source.py`. Run it again after any later edit to the
connector files.
