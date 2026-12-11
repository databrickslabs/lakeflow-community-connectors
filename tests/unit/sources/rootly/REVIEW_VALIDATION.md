# Rootly review follow-up validation — 2026-11-11

This revision addresses PR #304's incremental incidents, page-size cap, join documentation, and
unreachable retry-error comments. Package version stays 0.1.0 because Rootly is a new connector
in this unmerged PR. Anyone running the earlier snapshot-only revision must fully refresh or
recreate the incident pipeline when adopting the new CDC ingestion mode.

## Automated validation

- Combined simulator and Rootly suites on Python 3.13.5: **156 passed, 2 skipped**.
  Command: `PYTHONPATH=src python -m pytest tests/unit/source_simulator tests/unit/sources/rootly -q`.
  Skips are the inapplicable partitioned-read and CDC-delete tests.
- Incremental regressions cover one-page batch bounds, equal timestamps across pages, a
  JSON-round-tripped checkpoint resumed by a new connector, stable paging parameters across a
  page-size change, exact time-window boundaries, later source updates, empty runs, retries without
  checkpoint mutation, malformed cursor/row metadata, and future data excluded by the run cutoff.
- Ruff lint/format pass for handwritten Rootly source, tests and simulator handler.
- CI-style pylint: **10.00/10** for the implementation and changed simulator handler.
- Generated standalone source rebuilt; Rootly wheel rebuilt and verified with
  `python tools/scripts/build_wheelhouse.py rootly --check --base origin/master`.
- Standalone generated-source smoke: registration, incremental read and stable-offset termination pass.

## Targeted live GET checks

Performed beginning 2026-11-11 23:00 UTC using a test credential supplied through macOS Keychain.
The checks used the revised connector's request/validation code. No source writes were made;
no credentials, response bodies, resource IDs, timestamps from records, or cursor values are
included in this report or copied into synthetic fixtures.

| Check | Result | Coverage |
|---|---|---|
| Initial incremental incident request | Pass | Two records; no `page[number]`; `sort=updated_at` and exclusive upper bound |
| Incident continuation | Pass | Next two records; unchanged window/sort, opaque cursor, no duplicate IDs between these pages |
| Inclusive updated-at lower bound | Pass | Two records; first returned update time equals the requested boundary |
| `page_size=1000` | Pass | Accepted by incidents, services, users, teams, severities, escalation_policies, schedules; incidents returned 1,000 rows |

These were targeted direct API checks, not a new record-mode simulator validation or a full-account
export. The November 3 cassette coverage/validation reports describe the earlier snapshot revision.
Timestamp ties, restart/retry behavior, later-run updates, and run termination are validated with
synthetic data; no production records were changed to test them. Deletions are not tracked by
incremental incident ingestion. Databricks pipeline smoke testing remains pending. Upstream fork
CI requires a maintainer to authorize the latest commit with `safe-to-test` per CONTRIBUTING.md.

## Live-mode simulator validation — 2026-11-16

Self-review follow-up after adding `max_records_per_batch` admission control for incidents and
`synthesize_future_records` on `/v1/incidents`. Run with `CONNECTOR_TEST_MODE=live` and a test
credential supplied through macOS Keychain; GET requests only. Live mode uses `page_size=1000`
(simulate mode keeps `2`) because the test account holds about 6,300 incidents, which must drain
within `test_read_terminates`' 50-iteration cap. With `page_size=2` the termination test failed
after 50 batches while the cursor was still advancing; that was test sizing, not a connector defect.

- Live suite: **80 passed, 3 skipped**, including `test_read_terminates`.
- Offline suites: 162 passed, 2 skipped (`tests/unit/sources/rootly`, `tests/unit/source_simulator`).
- Validation report (`cassettes/TestRootlyConnector.json.validation.json`): **6 of 7 endpoints
  validated, 0 mismatches**. `/v1/incidents` is reported **mismatched**: its 2 first-page calls match
  the spec, but the 6 continuation calls could not be compared. The validator pairs a live
  `page[after]` cursor with a synthetic one only while the 5-record synthetic corpus still has pages,
  so it raises "synthetic corpus exhausted before live continuation" and then "unobserved live
  continuation token". The live responses never reached the shape diff. The real limit is that
  the corpus is too small for the whole-account incident drain; no response-shape drift was observed.
- Coverage report: all 7 spec endpoints hit; incidents used both the initial and `page[after]` shapes.

Raw recordings stay private and are not committed.

## Incident replay checkpoint fix — 2026-11-30

Spark logs each micro-batch's end offset before running it. On recovery it replays
`read_table(start_offset)` and discards the end offset that call returns. The connector used to read
the first page of a new incident window with the current cutoff and the current `page_size`
(capped by `max_records_per_batch`), saving both only in the end offset. If the page size changed
between the crash and the restart, the replay returned fewer rows than were planned and the next
batch resumed after the logged cursor, so the rows in between were never read.

Reproduced offline with the Rootly simulator: a planned batch `[a, b]` with page size 2, replayed
with page size 1, returned `[a]`; the next batch resumed after `b`. Incidents are sorted ascending
by `updated_at`, so only the page-size path loses rows; the fix also removes the replay's dependence
on the restarted run's clock.

Fix: a new window (no `window_end` in the offset) now returns an empty batch with
`{"updated_through": since, "window_end": <cutoff>, "page_size": <size>}` and makes no request.
Every page of the window uses the pinned cutoff and page size; a checkpoint with a window but no
page size, or with a cursor but no window, fails with "Incomplete Rootly incident checkpoint".
Converged offsets and old-format `{"updated_through": T}` offsets stay valid (the latter pin next).

- Regression test `test_replayed_batch_reads_planned_rows_after_page_size_change` fails on the
  previous code (`assert ['a'] == ['a', 'b']`) and passes with the fix.
- Shared harness: `incidents` is in `allow_empty_first_read`;
  `test_incidents_read_records_after_pinning_window` runs the shared record validation, a
  non-empty assertion and the column-coverage check on the first batch after the pinning batch.
- Offline suites (`tests/unit/source_simulator`, `tests/unit/sources/rootly`): 180 passed,
  2 skipped on Python 3.13.5 and 3.10.20. Pylint (CI flags) 10.00/10; ruff format/check clean.
- Merged source regenerated; wheel rebuilt at 0.1.0 (the connector is not yet on `master`, so no
  released version is reused); `build_wheelhouse.py rootly --check --base origin/master` passes.
- Live suite not rerun for this change.

## B11 live validation: all endpoints validated — 2026-11-30

- Live validation pairs every live continuation cursor with a simulated one. The committed incidents
  corpus has 5 records, so at `page_size=1000` the live account's continuation pages had no simulated
  counterpart ("synthetic corpus exhausted before live continuation").
- In live mode only, `TestRootlyConnector._simulator_corpus_dir` now copies the committed corpus to a
  temporary directory and replaces `incidents.json` with synthetic clones of the committed template
  (unique IDs, past timestamps), sized from one read-only `meta.total_count` request plus 2,000 records
  of headroom. Nothing large is committed and the shared validator is unchanged; simulate mode still
  uses the committed 5-record corpus.
- Live run (read-only GET, 2026-11-30): 97 passed, 4 skipped, including `test_read_terminates`.
  Validation report: 7/7 endpoints validated, 0 mismatched (`/v1/incidents`: 7 calls matched).
  The committed coverage and validation reports were replaced only after checking they contain no
  record values, IDs, cursors or credentials (only request shapes, counts and the run's cutoff).
