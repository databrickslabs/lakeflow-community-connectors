Run Phase 1 (research, implement, spec, docs, simulate-mode tests, PR) for a single connector without any user interaction or credentials.

Usage: /develop-connector <source_name> [tables=t1,t2,...] [doc=<url_or_path>]

Arguments: $ARGUMENTS

---

Parse arguments: first positional = **source_name** (required, lowercase); `tables=` = comma-separated tables (optional); `doc=` = API doc URL or path (optional). Stop and ask if source_name is missing.

Paths: `SRC=src/databricks/labs/community_connector/sources/{source_name}`, `TESTS=tests/unit/sources/{source_name}`

## Rules

- **No user confirmation gates.** Do not use `AskUserQuestion` between steps. Run all steps automatically.
- **No credentials.** Do not collect or require any source credentials. Skip auth entirely.
- **Subagent pattern**: `Agent(subagent_type=..., run_in_background=false)` — run each subagent in the foreground and wait for completion before the next step. Every subagent prompt must include: source name, all relevant file paths, and table scope. Subagents have no prior context.
- **Verify outputs**: after each subagent, use `Glob` to confirm expected files exist. If a subagent fails to produce its output, report the failure and stop — do not attempt to redo the subagent's work.
- **Task tracking**: `TaskCreate` for all steps at the start. Mark `in_progress` before each step, `completed` after.

---

## Step 1 — API Research

Subagent: `source-api-researcher` → `{SRC}/{source_name}_api_doc.md`

Prompt: source name, doc URL/path (if any), table scope (if provided). Tell it not to ask the user — if no table scope is provided, it should determine important tables automatically, using the vendor's official API docs as the primary reference and existing open-source implementations as hints only.

Verify: `{SRC}/{source_name}_api_doc.md` exists.

---

## Step 2 — Implementation

Subagent: `connector-dev` → python files under `{SRC}/` AND `endpoints.yaml` under the simulator spec dir.

Prompt: source name, API doc path, tables to implement. Tell it explicitly that both the connector and `src/databricks/labs/community_connector/source_simulator/specs/{source_name}/endpoints.yaml` are required outputs.

Verify (both must exist):
- `{SRC}/{source_name}.py`
- `src/databricks/labs/community_connector/source_simulator/specs/{source_name}/endpoints.yaml`

---

## Step 3 — Spec

Subagent: `connector-spec-generator` → `{SRC}/connector_spec.yaml`

Prompt: source name, implementation path.

Verify: `{SRC}/connector_spec.yaml` exists.

---

## Step 4 — Docs

Subagent: `connector-doc-writer` → `{SRC}/README.md`

Prompt: source name, implementation path, API doc path.

Verify: `{SRC}/README.md` exists.

---

## Step 5 — Simulate-Mode Tests

Subagent: `connector-tester` (foreground, wait for completion).

Prompt:
- `mode=simulate` (no credentials, no live calls)
- Source name, implementation path `{SRC}/{source_name}.py`, simulator spec path `src/databricks/labs/community_connector/source_simulator/specs/{source_name}/endpoints.yaml`
- Test path `{TESTS}/test_{source_name}_lakeflow_connect.py` (the agent will create it)
- Tell the agent to bootstrap the corpus from `TABLE_SCHEMAS` via `tools.corpus_from_schema.write_corpus_from_schemas` before running pytest.

After the subagent returns, run a final synchronous verification yourself:

```bash
source .venv/bin/activate
env -u CONNECTOR_TEST_MODE pytest tests/unit/sources/{source_name}/ -v --tb=short
```

If any test still fails, or any test is skipped for a reason outside the allowed list in
`.claude/skills/test-and-fix-connector/SKILL.md` (section 4), do NOT open a PR. Report the failures clearly so the developer can investigate and rerun. Stop here.

---

## Step 6 — Prebuilt Wheel

If `{SRC}/pyproject.toml` doesn't exist, create it with the template in `.claude/skills/build_connector_package/SKILL.md` (version `0.1.0`). Then build and verify the wheel yourself:

```bash
source .venv/bin/activate
python tools/scripts/build_wheelhouse.py {source_name}
python tools/scripts/build_wheelhouse.py {source_name} --check --base origin/master
```

Verify: `wheelhouse/{source_name}/lakeflow_community_connectors_{source_name}-0.1.0-py3-none-any.whl` exists and is the only file there. If either command fails, report the error and stop.

---

## Step 7 — Local CI Checks

Fork PRs get no CI until a maintainer applies the `safe-to-test` label (see `CONTRIBUTING.md`), so
run the checks that CI runs here, before the PR is opened. Run each from the repo root, one command
per call. Stop and report the first failure.

1. **Merged source is current.** The `generate-merged-source-file` CI job fails on a stale file:
   ```bash
   python tools/scripts/merge_python_source.py {source_name}
   ```
2. **Pylint with the CI flags.** Lint every connector `.py` file, tracked and untracked, excluding
   generated files. The flags match `.github/workflows/pylint.yml`:
   ```bash
   .venv/bin/pylint --max-line-length=100 --max-locals=25 --max-branches=20 --max-module-lines=1500 --disable=W,C0114,C0115,C0116,C0415,R0801,R0902,R0903,R0911,R0913,R0917,R1705 --ignore-long-lines='^\s*(#|f?".*"|f?'\''.*'\'')$' $(git ls-files --cached --others --exclude-standard "src/databricks/labs/community_connector/sources/{source_name}/*.py" | grep -v '_generated_')
   ```
3. **Wheel.** Step 6 built and checked the wheel. Run both Step 6 commands again after any edit.
4. **Scope.** `git status --porcelain --untracked-files=all` must show only these paths:
   - `src/databricks/labs/community_connector/sources/{source_name}/`
   - `src/databricks/labs/community_connector/source_simulator/specs/{source_name}/`
   - `tests/unit/sources/{source_name}/`
   - `wheelhouse/{source_name}/`

   Remove anything else, or leave it out of the commit. Do not change shared code such as `interface/`
   or `libs/`.
5. **Simulate-mode tests.** Step 5 passes with `CONNECTOR_TEST_MODE` unset.

---

## Step 8 — Commit and Open PR

Commit all files under `SRC`, the simulator spec directory, `tests/unit/sources/{source_name}/` and `wheelhouse/{source_name}/`:

```bash
git checkout -b feat/connector-{source_name}
git add {SRC}/ src/databricks/labs/community_connector/source_simulator/specs/{source_name}/ tests/unit/sources/{source_name}/ wheelhouse/{source_name}/
git commit -m "feat({source_name}): add {source_name} connector [needs-live-testing]"
```

Open a GitHub PR using `gh pr create`:
- Title: `feat({source_name}): add {source_name} connector`
- Label: `needs-live-testing` (create with `gh label create` if it doesn't exist)
- Body (use a HEREDOC):

```
## What's included
- API research doc: `{SRC}/{source_name}_api_doc.md`
- Implementation: `{SRC}/{source_name}.py`
- Simulator spec: `source_simulator/specs/{source_name}/endpoints.yaml`
- Connector spec: `{SRC}/connector_spec.yaml`
- Documentation: `{SRC}/README.md`
- Prebuilt wheel: `wheelhouse/{source_name}/lakeflow_community_connectors_{source_name}-0.1.0-py3-none-any.whl`

## Simulate-mode test results
<paste pytest output summary>

The simulator spec and corpus have not yet been validated against the live API.

## Next step: live testing
Check out this branch and run:
  /validate-connector {source_name}
```

---

## Step 9 — Self-Review (last step)

Run the `self-review-connector` skill for `{source_name}` on the open PR. It writes the report to `{TESTS}/SELF_REVIEW.md`, posts it as a sticky PR comment, and adds the `connector-self-reviewed` label when the verdict passes. CI requires that label for a new connector (`.github/workflows/connector-self-review.yml`), so the PR cannot merge without it.

- If the verdict is READY or ALMOST and no BLOCKER check fails, the skill adds the label. Record the verdict.
- If the verdict is NEEDS WORK or NOT READY, do not add the label. Report the top findings and stop.

---

## Final Output

```
Connector: {source_name}
Branch:    feat/connector-{source_name}
PR:        <url>
Simulate:  <N>/<N> passed
Self-review: <verdict>
Files:
  {SRC}/{source_name}_api_doc.md
  {SRC}/{source_name}.py
  src/databricks/labs/community_connector/source_simulator/specs/{source_name}/endpoints.yaml
  {SRC}/connector_spec.yaml
  {SRC}/README.md
  wheelhouse/{source_name}/lakeflow_community_connectors_{source_name}-0.1.0-py3-none-any.whl
```
