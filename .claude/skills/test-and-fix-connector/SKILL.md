---
name: test-and-fix-connector
description: "Single step only: run the per-source pytest suite, diagnose failures, and fix the connector or simulator until everything passes. Branches on mode={simulate|record}. Do NOT use for full connector creation — use the create-connector agent instead."
disable-model-invocation: true
---

# Test and Fix the Connector

## Goal

Validate the **{{source_name}}** connector by running its pytest suite
and applying minimal fixes until everything passes. The skill operates
in one of two modes; the invocation prompt tells you which.

| Mode       | When                              | Inputs                                                                      | Diagnostic posture                                                                                          |
|------------|-----------------------------------|------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------|
| `simulate` | Phase 1 (`/develop-connector`)    | Connector + `endpoints.yaml` exist; no creds                                 | Either the connector or the simulator spec/corpus could be wrong — judge each failure on the merits         |
| `record`   | Phase 2 (`/validate-connector`)   | Live creds; cassette and live validator are authoritative                    | Live-validator drift is the primary signal — prefer fixing the simulator spec/corpus over the connector     |

Read the mode you were given and follow only the sections marked for it.

## 0. Rules (both modes)

- **Write tests first, then run.** Do NOT run exploratory scripts (e.g. `python -c "..."`, `which python`, import checks) before the test file exists. Read the implementation source and reference test — that is sufficient.
- **Run pytest synchronously** — never in background. Do not use `sleep`, poll loops, `ps aux | grep pytest`, `wc -l`, or `tail` on output files. Run `pytest ...` directly and block until it completes.
- Only run standalone scripts to isolate a specific failing HTTP call *after* pytest has already failed and pointed to the problem.

## 1. Setup Test Files (both modes — skip if file already exists)

Create `tests/unit/sources/{source_name}/test_{source_name}_lakeflow_connect.py`. **Always follow `tests/unit/sources/example/test_example_lakeflow_connect.py` as the primary example** — it shows the correct pattern: subclass `LakeflowConnectTests`, set `connector_class`, set `simulator_source = "{source_name}"`, set `replay_config = {...}` with stand-in credentials, and pass a small `sample_records` (e.g. 5).

### Partitioned Connector Tests
If the connector implements `SupportsPartition` or `SupportsPartitionedStream` (check the connector class definition for these mixins), the test class **must** also inherit from `SupportsPartitionedStreamTests` alongside `LakeflowConnectTests`.

### Write-back Tests (opt-in)
Write-back tests live in a **separate mixin** (`tests/unit/sources/test_write_back_suite.LakeflowConnectWriteBackTests`) and require `CONNECTOR_TEST_MODE=live` against a real source. Do **not** mix it in for read-only connectors — the default `LakeflowConnectTests` is enough. Write-back support is set up in a different step (see `write-back-testing` skill).

### Make the Suite Reach Paging and the Batch Cut
The shared suite only exercises paging, the `max_records_per_batch` cut and resume if the data is bigger than one page and one batch. With a 5-record corpus and default options, every read fits in one page, so a broken pagination or resume path still passes.
- Set `table_configs = {...}` on the test class for every incremental table, with a page size (the option the connector passes as the API's limit) and a `max_records_per_batch` that are both smaller than the corpus, e.g. page size 2 and cap 3 for a 10-record corpus.
- Bootstrap the corpus with enough records for that (see S2), and give several records the same cursor value, so that ties at the cut are exercised.
- For connectors that cap at `_init_ts`, declare `synthesize_future_records` in `endpoints.yaml` so that `test_read_terminates` really tests the cap (`self-review-connector` B13).

### Connector-Specific Tests
The shared `LakeflowConnectTests` checks the interface contract. It does not check your connector's own branches. Add tests to the same file for each branch the connector has:
- **Paging:** a read that needs a second page returns the records from both pages.
- **Cap and resume:** call `read_table` repeatedly from the returned offsets until `end_offset == start_offset`. The union of the records must equal the corpus for that table: no primary key missing, no row emitted twice on an append-only table. Include a cap that falls inside a group of records with the same cursor value.
- **Retries:** patch the HTTP call and `time.sleep`. A 429 followed by a 200 retries once and honours `Retry-After`. A `requests.ConnectionError` is retried. A non-retriable 4xx raises instead of returning no rows.
- **Options:** a malformed table option (not a number, `0`, an unknown value) raises `ValueError` that names the option.
- **Type mapping:** a nested object lands as a struct or JSON text, never as a Python repr.

Every test must fail when the code it covers is removed. Before you finish, break each branch on purpose (return early, skip the retry, drop the resume token), run the test, see it fail, then restore the code. Assert on values (keys, counts, offsets, the number of sleeps), not just on types or "not empty". Never replace the shared suite: the test class must subclass `LakeflowConnectTests`, or the shared tests never run.

---

## SIMULATE MODE

You're in this mode when the invocation says `mode=simulate`. Skip this whole section if you're in live mode (`mode=record`).

### S1. Confirm Inputs

Verify these exist before running anything:

- `src/databricks/labs/community_connector/sources/{source_name}/{source_name}.py`
- `src/databricks/labs/community_connector/source_simulator/specs/{source_name}/endpoints.yaml`

If `endpoints.yaml` is missing, that's a `connector-dev` defect — report and stop. Do not author it yourself.

### S2. Bootstrap the Corpus from `TABLE_SCHEMAS`

```bash
source .venv/bin/activate 2>/dev/null || (python3.10 -m venv .venv && source .venv/bin/activate && pip install -e ".[dev]" -q)
```

Then synthesize a corpus from the connector's Spark schemas:

```bash
python -c "
from pathlib import Path
from databricks.labs.community_connector.sources.{source_name}.{source_name} import {SourceName}LakeflowConnect
from databricks.labs.community_connector.source_simulator.tools.corpus_from_schema import write_corpus_from_schemas
connector = {SourceName}LakeflowConnect({{...stand-in creds matching test class replay_config...}})
write_corpus_from_schemas(
    connector=connector,
    output_dir=Path('src/databricks/labs/community_connector/source_simulator/specs/{source_name}/corpus'),
    records_per_table=5,
)
"
```

Records are shape-correct but synthetic. They're enough for shape-level tests; a live run replaces them with real data later.

Five records per table only test shapes. For incremental tables, raise `records_per_table` above the page size and the `max_records_per_batch` you set in `table_configs` (for example, 10 or more), so that paging and the batch cut run (see "Make the Suite Reach Paging and the Batch Cut").

### S3. Run Simulate-Mode Tests

```bash
pytest tests/unit/sources/{source_name}/ -v
```

No `CONNECTOR_TEST_MODE` env var (default = simulate). No credentials, no network.

### S4. Diagnose and Fix

Failures in simulate mode could mean:

- **Connector bug** — wrong method signature, malformed request shape, off-by-one in pagination logic, schema mismatch with what `read_table` actually yields.
- **Spec bug** — `endpoints.yaml` declares wrong `wrapper.records_key`, wrong `pagination_style`, missing param `role`, or missing endpoint.
- **Corpus bug** — primary keys not unique, cursor field not monotonic. Usually re-bootstrap rather than hand-edit.

Both sides are unvalidated until a live run. Use the test output and API doc to decide which is wrong. When in doubt, re-read the relevant `endpoints.yaml` against the connector's actual `_make_request` to find the asymmetry.

Iterate until all tests pass. Then exit.

---

## LIVE MODE (`mode=record`)

`mode=record` is the phase name. Always set `CONNECTOR_TEST_MODE=live` for it, because `record` skips the drift report.

You're in this mode when the invocation says `mode=record`. Skip this whole section if you're in simulate mode.

### R1. Confirm Inputs

Verify these exist:

- `src/databricks/labs/community_connector/sources/{source_name}/{source_name}.py`
- `src/databricks/labs/community_connector/source_simulator/specs/{source_name}/endpoints.yaml`
- A test file `tests/unit/sources/{source_name}/test_{source_name}_lakeflow_connect.py`
- Live credentials reachable via `CONNECTOR_TEST_CONFIG_JSON` or `CONNECTOR_TEST_CONFIG_PATH` (or a `dev_config.json` written by `authenticate-source`)

### R2. Run Live-Mode Tests

Before you run, check whether the test class mixes in `LakeflowConnectWriteBackTests`. If it does, a live run also runs the write-back tests, which POST, PUT and DELETE records in the account in the config. The caller (`/validate-connector` or `/create-connector`) asks the developer and passes the decision in your prompt; follow it. If no decision was passed, skip the write tests with the `-k` below, which leaves out only the three tests that write (`not write and not delete` would also drop the read-only `test_read_table_deletes`). Drop the `-k` only when the prompt says the developer confirmed.

```bash
source .venv/bin/activate
CONNECTOR_TEST_MODE=live \
  CONNECTOR_TEST_CONFIG_PATH=~/secrets/{source_name}.json \
  pytest tests/unit/sources/{source_name}/ -v \
  -k "not write_to_source and not after_write and not delete_and_read"
```

This:

1. Hits the live API via the connector — exactly what production does.
2. Writes a cassette of every request/response pair to `tests/unit/sources/{source_name}/cassettes/`.
3. Runs the **live validator**: every response is diffed against what the spec + corpus would produce; per-endpoint drift is reported next to the cassette as `<cassette>.validation.json`.
4. Records a coverage report at `<cassette>.coverage.json` — endpoints listed in spec but never hit, or hit but absent from spec, surface as gaps.

Both reports are committed; the raw cassette is not. Before committing them, search both report files for the key value and any token. The reports store request URLs in several fields (`sample_url`, `endpoints[].url`, and error messages in `issues[]`), so a key sent in the query string or path can appear in any of them.

### R3. Re-seed the Corpus from the Cassette

```bash
python -m databricks.labs.community_connector.source_simulator.tools.cassette_to_corpus \
  --cassette tests/unit/sources/{source_name}/cassettes/Test{SourceName}Connector.json \
  --spec    src/databricks/labs/community_connector/source_simulator/specs/{source_name}/endpoints.yaml \
  --output  src/databricks/labs/community_connector/source_simulator/specs/{source_name}/corpus
```

This replaces the synthesized Phase 1 corpus with real records — subsequent simulate-mode runs serve realistic data.

### R4. Iterate on Spec Drift

The validation report names every endpoint where the spec disagrees with reality. **Fix the spec first; fix the connector only when the API call itself failed**.

- **Wrapper mismatch** — adjust `response.wrapper.records_key` or `extras`.
- **Pagination mismatch** — adjust `response.pagination_style`, or reach for `handler:` if the API doesn't fit any declarative style.
- **Filter param mismatch** — adjust `params.<name>.{role, op, field}`.
- **URL mismatch** — coverage shows requests with no matching spec entry; add the missing endpoint.

Re-run in live mode (`CONNECTOR_TEST_MODE=live`) after each spec edit. The cassette + corpus refresh as new requests get exercised.

### R5. Table Options (`dev_table_config.json`)

Optional, gitignored. If present, it's loaded by the test harness and passed as `table_options` per table.

**CRITICAL in live mode:** tests often hit large-data accounts. Constrain query scope and admission control to keep live runs fast and deterministic:

- Connector uses a sliding window (`window_seconds`, `window_hours`, etc.) → set to a tight value, e.g. 60s.
- Connector exposes `max_records_per_batch` → set to a small value (e.g. 5) so the batch terminates quickly.

Read the connector source code, identify the relevant option names, and configure them yourself. Do not wait for the user.

### R6. Final Simulate-Mode Pass

After validator drift is gone and the cassette is fresh, run a final default-mode pass to confirm everything still works offline:

```bash
pytest tests/unit/sources/{source_name}/ -v
```

This must also be green before exiting.

---

## Debugging Hangs and Slow Tests (live mode mostly)

Tests that hang (no output, no error) are almost always an API call that never returns. Systematic approach:

1. **Enable debug logging** to see where it stalls:
```bash
pytest tests/unit/sources/{source_name}/test_{source_name}_lakeflow_connect.py -v -s --log-cli-level=DEBUG
```
If `urllib3` logs `Starting new HTTPS connection` with no response line, the HTTP call itself is hanging.

2. **Isolate the HTTP call** — reproduce the exact request (same URL, headers, params) in a standalone script. If that also hangs, the problem is the query parameters, not the connector logic.

3. **Narrow down by elimination** — remove or change one query parameter at a time. Common culprits: unbounded history scans (`date_range=all`), ascending sort on large datasets, missing date-range filters.

4. **Start with the most constrained query** — small `limit`, narrow time window, status filters. Once it works, progressively relax to find the boundary.

5. **Check for missing timeouts** — every `requests.get()`/`session.get()` must have a `timeout` parameter. Without it, a slow API hangs forever with no error. For testing, set a short timeout (e.g., 10 seconds) so failed requests surface quickly instead of blocking for minutes.

6. **Timeout means the query bound is too wide** — if a request times out, do NOT increase the timeout. Instead, halve the window or limit in `dev_table_config.json` and retry. Keep halving until the request succeeds.

7. **Suspect large-account behavior** — test credentials may connect to an account with millions of records. If queries time out:
   - First, check if the connector already has `table_options` (like `window_seconds`, `limit`, or `max_records_per_batch`) and ensure they are set to very small values in your `dev_table_config.json`.
   - If the connector lacks these mechanisms, add server-side date filtering or switch to the sliding time-window pattern (see implement-connector SKILL) to constrain the query.

## Merge files

After completion, run `python tools/scripts/merge_python_source.py {source_name}` to re-generate the merged connector file `_generated_{source_name}_python_source.py`.
