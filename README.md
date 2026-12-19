# Lakeflow Community Connectors

Lakeflow community connectors are built on top of the [Spark Python Data Source API](https://spark.apache.org/docs/latest/api/python/tutorial/sql/python_data_source.html) and [Spark Declarative Pipeline (SDP)](https://www.databricks.com/product/data-engineering/spark-declarative-pipelines). These connectors enable users to ingest data from various source systems.

> **Note**: Lakeflow community connectors provide access to additional data sources beyond Databricks managed connectors. They are maintained by community contributors and are not subject to official Databricks SLAs, certifications, or guaranteed compatibility.

## Interface and Testing

Two implementation approaches (see [interface README](src/databricks/labs/community_connector/interface/README.md)):

- **[`LakeflowConnect`](src/databricks/labs/community_connector/interface/lakeflow_connect.py) (recommended)** — Define methods for listing tables, schemas, and reading records. Shared libraries handle Spark PDS, streaming, and offset management automatically.

  > **Note**: All built-in AI-assisted development workflows (commands, skills, agents) apply exclusively to this approach.
- **Direct [Python Data Source API](https://spark.apache.org/docs/latest/api/python/tutorial/sql/python_data_source.html)** — Full control over partitioning, schemas, and read logic; requires manual Spark API contract implementation.

Tests run against live source environments (no mocks):
- **Generic test suite** — End-to-end validation using real credentials
- **Unit tests** — For complex connector-specific logic
- **Write-back testing** *(recommended)* — Write data, read it back, verify incremental reads and deletes

## Reusable incremental-read helpers

A connector that pages a keyset- or continuation-paginated endpoint while filtering incrementally on a modified-since cursor can reuse the **resumable CDC** helper in [`libs/resumable.py`](src/databricks/labs/community_connector/libs/resumable.py) instead of hand-rolling the offset state machine. A run killed partway through a long scan (commonly an m2m OAuth token expiring) then **resumes** from the last completed batch on the next run instead of restarting. Resume points are only set where a cap (`max_records` or `max_pages`) ends a batch, so set a cap that keeps one batch well inside the token lifetime. Pass `snapshot_ts` in the cursor's type and units (e.g. epoch ms for epoch-ms cursors). A connector that uses the helper must require `lakeflow-community-connectors>=0.3.0` in its `pyproject.toml`. If Spark replays a batch after a driver restart and that batch started a fresh pass, the replay can read past the logged end offset; nothing is lost, and the CDC merge on the primary key dedupes the overlap.

```python
from databricks.labs.community_connector.libs.resumable import resumable_cdc_read

records, end_offset = resumable_cdc_read(
    start_offset=start_offset,   # framework-checkpointed offset (may be None)
    snapshot_ts=self._init_ts,   # frozen upper bound so the microbatch terminates
    paginate=lambda token: ...,  # token -> Iterator[(batch, next_token)]
    cursor_of=lambda raw: ...,   # raw -> comparable cursor (or None)
    shape=self._shape_row,       # raw -> output row
    max_records=...,             # page-granular cap on records emitted, or None
    max_pages=...,               # cap on pages scanned per batch, or None
    lookback=...,                # re-read window below the watermark, or None
    offset_keys=...,             # optional: map to key names you already save
)
```

The watermark advances **only after a complete pass**, to the pass's snapshot bound, so truncation never skips a record. That's safe only if every record stamped at or below the bound was visible when its page was read, i.e. the source stamps a record no earlier than it becomes visible and the clock that sets the bound doesn't run ahead of the source's. Use `lookback` to re-read a window below the watermark when either may not hold (the CDC merge dedupes the re-read rows), and `max_pages` when the source has no server-side modified-since filter, so a long scan still saves resume points. Cursor values are compared with plain ordering, so the order must match time order: numeric cursors such as int epoch ms always work, while string cursors are safe only in one fixed-width format (ISO-8601 strings with varying fractional digits or offsets sort wrongly and would skip records; parse them to a number in `cursor_of`); `lookback` additionally needs cursors that support subtraction, such as epoch ms, and raises `ValueError` otherwise. The offset keys (`watermark`, `resume_token`, `snapshot_ts`, exported as `RESUMABLE_WATERMARK` and so on) are the saved checkpoint format and are stable; a connector that already saves the same state under other names maps them with `offset_keys`. See the Collibra `assets` reader for a reference use.

Because SDP forbids imports, a shared lib is *inlined* into the merged source at build time. To add one: create `libs/<name>.py` and list `<name>` in `OPTIONAL_SHARED_LIBS` in [`tools/scripts/merge_python_source.py`](tools/scripts/merge_python_source.py). The merged-source workflow, the connector-test trigger in `.github/workflows/tests.yml` and the `merge-python-source` pre-commit hook already match every top-level `libs/*.py`. Import it only as `from databricks.labs.community_connector.libs.<name> import ...`, with the other imports at the top of the file; the merge stops on any other form or position. A shared lib is inlined into the same scope as the connector's code, so give every top-level name in it a unique prefix (as `resumable.py` does with `Resumable`, `RESUMABLE_` and `_resumable_`), and don't import one shared lib from another. It is then inlined only into connectors that import it (`libs/utils.py` is the exception — always inlined).

## Build a Connector with Genie Code in Your Workspace

You can build a connector without leaving your Databricks workspace. Genie Code in the Lakeflow Pipelines Editor (the Spark Declarative Pipelines editor) has a built-in community connectors skill. It takes a source from "I want to ingest this" to data in Unity Catalog tables.

1. Click **Jobs & Pipelines** > **Create** > **ETL pipeline**. The pipeline opens in the Lakeflow Pipelines Editor.
2. Open the **Genie Code** panel and describe the source, for example: `Build a community connector for the Pipedrive API that ingests deals and persons incrementally into main.default`. Name the tables you need, whether they load incrementally or as a snapshot, and how the API authenticates.
3. Answer Genie Code's questions and approve its steps. Genie Code first checks that no connector for the source exists in **Add data**. Then it:
   - probes the live API to confirm authentication, pagination and the cursor,
   - creates a new Git folder from this repository and writes the connector and its `connector_spec.yaml` there,
   - creates a Unity Catalog connection to hold the credentials (the credentials are never written into the code),
   - writes an `ingest.py` and runs the pipeline to confirm that rows land in the destination tables.
4. When Genie Code asks, set the pipeline's root folder to the new Git folder's `src/` folder (pipeline **Settings** > **Configure paths** > **Pipeline root folder**). Genie Code can't change the root folder itself.
5. (Optional) Ask Genie Code to publish the connector. It then appears as a **Custom** tile under **Add data** > **Community and custom connectors**, so other people in the workspace can use it.

![Genie Code in the Lakeflow Pipelines Editor, building a community connector for the Pipedrive API and asking how to authenticate.](docs/images/genie-code-build-connector.png)

Genie Code doesn't edit an existing connector folder. Each connector it builds gets its own new Git folder.

A connector that you build in the workspace runs there whether or not you contribute it. To share it with the community, open a pull request in this repository (see [CONTRIBUTING.md](CONTRIBUTING.md)).

## Develop a New Connector Locally

Build connectors on your own machine with AI-assisted workflows using [Claude Code](https://docs.anthropic.com/en/docs/claude-code) or [Cursor](https://www.cursor.com/). All commands and skills are defined under `.claude/` and auto-discovered by both tools.

```bash
git clone https://github.com/databrickslabs/lakeflow-community-connectors.git
```

### Recommended developer flow

Two commands, split at the credential boundary. Phase 1 is fully automatable; Phase 2 needs a developer with credentials.

```
# Phase 1: research, implement, simulator spec, simulate-mode tests, PR (no credentials)
/develop-connector <source_name> [tables=t1,t2,...] [doc=<url_or_path>]

# Phase 2: authenticate, run record-mode tests, optionally deploy
/validate-connector <source_name>
```

To develop multiple connectors back-to-back without supervision:

```
/batch-develop-connectors source1 source2 source3 ...
```

Each connector lands as a separate PR; failures don't abort the rest of the batch.

### Self-review checkpoint (optional)

Before requesting human review, run the self-review skill for a scored audit of the connector — implementation, test coverage, simulator validation, security smells, doc consistency:

```
/self-review-connector for {source}
```

The skill writes a `SELF_REVIEW.md` next to the connector's tests, posts it as a sticky comment on the open PR, and adds the `connector-self-reviewed` label. The repo's CI requires that label to merge. The skill does **not** modify connector code.

### One-shot flow (experimental)

> **Not recommended for developers.** `/create-connector` blocks on credential collection between research and implementation, which prevents batch automation and forces the developer to be present throughout. It exists as a single-command option for end users who want to build, authenticate, validate, and deploy a connector in one continuous interactive session. For most development work, use `/develop-connector` + `/validate-connector` instead.

```
/create-connector <source_name> [tables=t1,t2,...] [doc=<url_or_path>]
```

### Individual skills

The skills below are the building blocks the commands above orchestrate. Invoke them individually when you want manual control over a single step. Replace `{source}` with your connector name.

| Skill | Description |
|-------|-------------|
| `/research-source-api for {source}` | Research the source system's READ APIs and produce the API doc |
| `/authenticate-source for {source}` | Collect credentials via a browser form and write `dev_config.json` |
| `/implement-connector for {source}` | Implement the connector against the `LakeflowConnect` interface |
| `/test-and-fix-connector for {source}` | Run the connector's pytest suite and fix failures (simulate or record mode) |
| `/create-connector-document for {source}` | Generate the public-facing connector documentation |
| `/generate-connector-spec for {source}` | Finalize the connector spec YAML |
| `/deploy-connector for {source}` | Build and deploy the connector as a pipeline |
| `/research-write-api-of-source for {source}` | Research the source's write APIs (for write-back testing) |
| `/write-back-testing for {source}` | Implement write-back tests against a real source |
| `/collect-credentials for {source}` | Run the authenticate script to collect credentials via a browser form |
| `/implement-partitioned-connector for {source}` | Single step only: add partitioned reads (`SupportsPartitionedStream` or `SupportsPartition`) to a connector; not for full connector creation |
| `/validate-connector-auth for {source}` | Generate and run an auth verification test to confirm that collected credentials are valid |
| `/validate-incremental-sync for {source}` | Validate that a connector's CDC or incremental sync tracks offsets and filters records correctly |
| `/build_connector_package for {source}` | Create a `pyproject.toml` for a connector, bump its version, and build its prebuilt wheel into `wheelhouse/` |
| `/migrate-legacy-implementation for {source}` | Migrate a legacy connector from the old `sources/` directory to the new package structure |

## Deploy and Run

Each connector runs as an SDP pipeline.

- **Databricks UI** — Click **+New** > **Add or upload data**, then select the source under **Community and custom connectors**. The ingestion wizard installs the connector's prebuilt wheels from [`wheelhouse/`](wheelhouse) and walks you through the connection, the tables, the destination and the schedule. To add a connector that isn't in this repository yet, click **Add Custom Connector**, or publish it with the CLI (`community-connector publish`).
- **CLI tool** — Run `/deploy-connector` in Cursor or Claude Code for guided deployment, or use the CLI directly. See [tools/community_connector](tools/community_connector/README.md).

### Run a connector from a Git folder

You can also run a connector straight from its source code, without the ingestion wizard. Use this path to try changes to a connector, or to run a connector that isn't published. You edit the pipeline spec yourself in `ingest.py`.

1. Add this repository (or your fork) to your workspace as a Git folder. In **Workspace**, click **Create** > **Git folder**, enter the repository URL, then click **Create Git folder**.

   ![The Create Git folder dialog with the lakeflow-community-connectors repository URL.](docs/images/create-git-folder.png)

2. Create a Unity Catalog connection for the source. Its options are the connection parameters in the connector's `connector_spec.yaml`. If the connector takes table-specific options, also set `externalOptionsAllowList` to the spec's `external_options_allowlist`. You can create the connection on the **Connection** step of the source's tile in **Add data**, or with SQL:

   ```sql
   CREATE CONNECTION my_github_connection TYPE COMMUNITY
   OPTIONS (
     sourceName 'github',
     token '<token>',
     externalOptionsAllowList 'owner,repo,state,per_page,lookback_seconds,start_date,org,pull_number,max_records_per_batch,window_seconds'
   );
   ```

3. In the Git folder, copy [`pipeline-spec/example_ingest.py`](pipeline-spec/example_ingest.py) to `src/ingest.py`. Set `source_name`, the `connection_name` and the tables in `pipeline_spec`. Each connector's README lists its tables and options.
4. Click **Jobs & Pipelines** > **Create** > **ETL pipeline**. In the Lakeflow Pipelines Editor, click **Settings** > **Configure paths**:
   - Set **Pipeline root folder** to the Git folder's `src/` folder, so that the pipeline can import `databricks.labs.community_connector`.
   - Set **Source code paths** to `src/ingest.py` only.

   If the connector imports third-party libraries, add them under **Settings** > **Environment**.
5. Click **Run pipeline**.

![The Lakeflow Pipelines Editor with the Git folder's src folder as the pipeline root and ingest.py open.](docs/images/pipeline-editor-git-folder.png)

To pick up connector changes, pull the Git folder and run the pipeline again.

## Project Structure

```
lakeflow-community-connectors/
|
|___ src/databricks/labs/community_connector/   # Core modules
|       |___ interface/          # The interface each source connector needs to implement 
|       |___ sources/            # Source connectors
|       |       |___ github/     
|       |       |___ zendesk/
|       |       |___ stripe/
|       |       |___ ...         # Each connector: python code, docs, spec and etc. 
|       |___ sparkpds/           # PySpark Data Source implementation and registry
|       |___ libs/               # Shared utilities (spec parsing, data types, module loading)
|       |___ pipeline/           # SDP ingestion orchestration
|
|___ tests/                      # Test suites
|       |___ unit/
|               |___ sources/    # Per-connector tests + generic test harness
|               |___ libs/       # Shared library tests
|               |___ pipeline/   # Pipeline tests
|
|___ tools/                      # Build and deployment tooling
|       |___ community_connector/  # CLI tool for workspace setup and deployment
|       |___ scripts/              # Build scripts (e.g., merge_python_source.py)
|
|___ templates/                  # Templates and guide for AI-assisted development
|
|___ .claude/                    # AI-assisted development (auto-discovered by Claude Code and Cursor)
        |___ skills/             # Skill files for each workflow step
        |___ agents/             # Subagents for different development phases
        |___ commands/           # Slash commands (e.g., /develop-connector, /validate-connector)
```
