Run Phase 2 (auth setup, live tests, optional deployment) for a connector that has already been developed via `/develop-connector` or `/batch-develop-connectors`.

Usage: /validate-connector <source_name>

Arguments: $ARGUMENTS

---

Parse arguments: first positional = **source_name** (required, lowercase). Stop and ask if missing.

Paths: `SRC=src/databricks/labs/community_connector/sources/{source_name}`, `TESTS=tests/unit/sources/{source_name}`

## Entry Check

Before starting, verify Phase 1 artifacts exist:

- `{SRC}/{source_name}_api_doc.md`
- `{SRC}/{source_name}.py`
- `{SRC}/connector_spec.yaml`
- `src/databricks/labs/community_connector/source_simulator/specs/{source_name}/endpoints.yaml`
- `{TESTS}/test_{source_name}_lakeflow_connect.py`

If any are missing, tell the developer which files are absent and that they should run `/develop-connector {source_name}` first. Stop.

---

## Step 1 — Auth Setup

Run the `/authenticate-source` skill. Read and follow `.claude/skills/authenticate-source/SKILL.md`.
Pass the source name. Finish all steps in the skill sequentially.

Gate: confirm `{TESTS}/configs/dev_config.json` exists and auth test passes before proceeding.

---

## Step 2 — Live-Mode Tests & Fixes

Subagent: `connector-tester` (foreground, wait for completion).

Prompt:
- `mode=record`
- Source name, implementation path `{SRC}/{source_name}.py`, simulator spec path `src/databricks/labs/community_connector/source_simulator/specs/{source_name}/endpoints.yaml`
- Test path `{TESTS}/test_{source_name}_lakeflow_connect.py`
- Live credentials path `{TESTS}/configs/dev_config.json` (passed via `CONNECTOR_TEST_CONFIG_PATH`)

The agent will:
1. Run pytest in `CONNECTOR_TEST_MODE=live` against the live source. Use `live`, not `record`: `record` is a deprecated alias that still calls the live API, but the test harness only writes the drift report (`cassettes/*.validation.json`) when the mode is exactly `live`, so a `record` run leaves a stale report. A live run also runs the connector's write-back tests, if it has any, which create (and usually delete) records in the live account. Before you commit the validation and coverage reports, check that no `sample_url` contains a key or a token: the validator stores full request URLs.
2. Inspect the live validator's drift report and fix the simulator spec/corpus first; only fix the connector when an actual API call fails.
3. Re-seed the corpus from the cassette via `tools.cassette_to_corpus`.
4. Re-run in default simulate mode to confirm everything still works offline.

After the subagent returns, run a final synchronous live-mode pass yourself to confirm:

```bash
CONNECTOR_TEST_MODE=live \
  CONNECTOR_TEST_CONFIG_PATH={TESTS}/configs/dev_config.json \
  pytest {TESTS}/ -v --tb=short
```

Use a synchronous Bash call. Never run pytest in background.

If tests fail or the validator still reports drift, do NOT proceed — report to the developer.

Gate: confirm all tests pass and validator drift is resolved.

---

## Step 3 — Version and Prebuilt Wheel

If Step 2 changed any packaged file under `{SRC}/` (`*.py`, `connector_spec.yaml`, `pyproject.toml`), follow "Choose the version" and "Build the prebuilt wheel" in `.claude/skills/build_connector_package/SKILL.md`. A connector that isn't on `master` yet keeps `0.1.0` and only needs the rebuild. Always finish with:

```bash
python tools/scripts/build_wheelhouse.py {source_name} --check --base origin/master
```

Gate: the check passes, which includes the change log matching the new version. Commit `{SRC}/` (including `version-change-log.md`) and `wheelhouse/{source_name}/` changes together, with the bump in the commit message.

---

## Step 4 — Deployment (Optional)

Use `AskUserQuestion`: "Live tests pass. Proceed to deploy a pipeline?"
Options: "Yes, deploy now" / "No, stop here".

If yes: run the `/deploy-connector` skill. Read and follow `.claude/skills/deploy-connector/SKILL.md`.
Pass `source_name` with `use_local_source=true`. This is interactive — ask the developer for input at each step.

---

## Final Output

```
Connector:  {source_name}
Auth:       ✓ validated
Tests:      ✓ all passed
Version:    <x.y.z> (<unchanged | MAJOR | MINOR | PATCH>), wheel ✓ in sync
Deployment: <deployed to <pipeline_name> | skipped>
```

If the connector was developed from a PR branch, remind the developer to merge it:
```
git checkout master && gh pr merge feat/connector-{source_name}
```
