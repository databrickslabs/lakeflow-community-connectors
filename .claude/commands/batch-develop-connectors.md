Run Phase 1 (research, implement, spec, docs, simulate-mode tests, PR) for multiple connectors sequentially — one connector fully completes before the next begins. No user interaction or credentials required.

Usage: /batch-develop-connectors source1 source2 ... [doc:source=<url>]

Arguments: $ARGUMENTS

---

## Argument Parsing

- Positional arguments = list of source names (lowercase, required). Stop and ask if none provided.
- `doc:<source>=<url>` — optional per-source API doc URL, e.g. `doc:stripe=https://stripe.com/docs/api`
- Example: `/batch-develop-connectors stripe github linear doc:stripe=https://stripe.com/docs/api`

## Rules

- **No user confirmation gates.** Do not use `AskUserQuestion` at any point.
- **Sequential loop.** Complete all steps for one connector before starting the next.
- **Fail-forward.** If any step fails for a connector, record the failure and move on to the next connector. Do not abort the batch.
- **Task tracking**: `TaskCreate` one task per connector at the start. Mark each `in_progress` when its pipeline starts, `completed` (or failed) when it ends.

---

## Per-Connector Pipeline

For each source in the list, run the following steps in order. This is identical to `/develop-connector` but embedded directly here so it can track state across the batch.

Paths: `SRC=src/databricks/labs/community_connector/sources/{source_name}`, `TESTS=tests/unit/sources/{source_name}`

**Subagent pattern**: run each subagent in the foreground (`run_in_background=false`) and wait for completion before the next step. Every subagent prompt must include: source name, all relevant file paths, and table scope. Subagents have no prior context.

### Step 1 — API Research
Subagent: `source-api-researcher` → `{SRC}/{source_name}_api_doc.md`

Prompt: source name, doc URL (if provided via `doc:<source>=`), no table scope (let it determine important tables automatically). Tell it not to ask the user.

Verify: `{SRC}/{source_name}_api_doc.md` exists. If missing → mark connector failed, continue to next.

### Step 2 — Implementation
Subagent: `connector-dev` → `{SRC}/{source_name}.py` AND `endpoints.yaml`.

Prompt: source name, API doc path, tables from the API doc. Tell it explicitly that both the connector and `src/databricks/labs/community_connector/source_simulator/specs/{source_name}/endpoints.yaml` are required outputs.

Verify (both must exist):
- `{SRC}/{source_name}.py`
- `src/databricks/labs/community_connector/source_simulator/specs/{source_name}/endpoints.yaml`

If either is missing → mark connector failed, continue to next.

### Step 3 — Spec
Subagent: `connector-spec-generator` → `{SRC}/connector_spec.yaml`

Prompt: source name, implementation path.

Verify: `{SRC}/connector_spec.yaml` exists. If missing → mark connector failed, continue to next.

### Step 4 — Docs
Subagent: `connector-doc-writer` → `{SRC}/README.md`

Prompt: source name, implementation path, API doc path.

Verify: `{SRC}/README.md` exists. If missing → mark connector failed, continue to next.

### Step 5 — Simulate-Mode Tests

Subagent: `connector-tester` (foreground, wait for completion).

Prompt:
- `mode=simulate` (no credentials, no live calls)
- Source name, implementation path `{SRC}/{source_name}.py`, simulator spec path `src/databricks/labs/community_connector/source_simulator/specs/{source_name}/endpoints.yaml`
- Test path `{TESTS}/test_{source_name}_lakeflow_connect.py` (the agent will create it)
- Tell the agent to bootstrap the corpus from `TABLE_SCHEMAS` via `tools.corpus_from_schema.write_corpus_from_schemas` before running pytest.

After the subagent returns, run a final synchronous verification:

```bash
source .venv/bin/activate 2>/dev/null || (python3.10 -m venv .venv && source .venv/bin/activate && pip install -e ".[dev]" -q)
env -u CONNECTOR_TEST_MODE pytest tests/unit/sources/{source_name}/ -v --tb=short
```

If any test still fails, or any test is skipped for a reason outside the allowed list in `.claude/skills/test-and-fix-connector/SKILL.md` (section 4) → mark connector failed (record pytest output), do NOT open a PR, continue to next connector.

### Step 6 — Prebuilt Wheel

If `{SRC}/pyproject.toml` doesn't exist, create it with the template in `.claude/skills/build_connector_package/SKILL.md` (version `0.1.0`). Then:

```bash
python tools/scripts/build_wheelhouse.py {source_name}
python tools/scripts/build_wheelhouse.py {source_name} --check --base origin/master
```

If either command fails → mark connector failed (record the error), do NOT open a PR, continue to next connector.

### Step 7 — Local CI Checks

Fork PRs get no CI until a maintainer applies the `safe-to-test` label (see `CONTRIBUTING.md`), so run the checks that CI runs before the PR is opened. Run from the repo root, one command per call:

1. Merged source is current (the `generate-merged-source-file` CI job fails on a stale file): `python tools/scripts/merge_python_source.py {source_name}`
2. Pylint with the CI flags, on every connector `.py` file, tracked and untracked, excluding generated files. The flags match `.github/workflows/pylint.yml`: `.venv/bin/pylint --max-line-length=100 --max-locals=25 --max-branches=20 --max-module-lines=1500 --disable=W,C0114,C0115,C0116,C0415,R0801,R0902,R0903,R0911,R0913,R0917,R1705 --ignore-long-lines='^\s*(#|f?".*"|f?'\''.*'\'')$' $(git ls-files --cached --others --exclude-standard "src/databricks/labs/community_connector/sources/{source_name}/*.py" | grep -v '_generated_')`
3. Wheel: Step 6 passed. Run both Step 6 commands again after any edit.
4. Scope: `git status --porcelain --untracked-files=all` shows only `src/databricks/labs/community_connector/sources/{source_name}/`, `src/databricks/labs/community_connector/source_simulator/specs/{source_name}/`, `tests/unit/sources/{source_name}/` and `wheelhouse/{source_name}/`. Remove anything else, or leave it out of the commit.

If any check fails → mark connector failed (record the error), do NOT open a PR, continue to next connector.

### Step 8 — Commit and Open PR

```bash
git checkout -b feat/connector-{source_name}
git add {SRC}/ src/databricks/labs/community_connector/source_simulator/specs/{source_name}/ tests/unit/sources/{source_name}/ wheelhouse/{source_name}/
git commit -m "feat({source_name}): add {source_name} connector [needs-live-testing]"
```

Open PR via `gh pr create`:
- Title: `feat({source_name}): add {source_name} connector`
- Label: `needs-live-testing` (create with `gh label create` if it doesn't exist)
- Body:

```
## What's included
- API research doc, implementation, simulator spec, connector spec, documentation, prebuilt wheel (`wheelhouse/{source_name}/`)

## Simulate-mode test results
<N>/<N> passed

The simulator spec and corpus have not yet been validated against the live API.

## Next step: live testing
  /validate-connector {source_name}
```

### Step 9 — Self-Review (last step)

Run the `self-review-connector` skill for `{source_name}` on the open PR. It posts the report as a sticky PR comment and adds the `connector-self-reviewed` label when the verdict passes. CI requires that label for a new connector (`.github/workflows/connector-self-review.yml`). If the verdict is NEEDS WORK or NOT READY, do not add the label: record the verdict and the top findings as a failure, and continue to the next connector with the PR left open.

Record the PR URL and the self-review verdict. Return to master/main branch before starting the next connector.

---

## Final Summary

After all connectors are processed, print:

```
Batch complete: {N_done}/{N_total} connectors developed

Connector     Status      PR                    Simulate Tests
-----------   ---------   -------------------   ---------------
stripe        ✓ done      https://github.com/…  8/8 passed
github        ✓ done      https://github.com/…  6/6 passed
linear        ✗ failed    —                     step 2 (impl) error
```

For any failed connector, include a brief note on which step failed and why.
