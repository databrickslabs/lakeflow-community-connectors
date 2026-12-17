# Scripts

This directory contains utility scripts for the Lakeflow Community Connectors project.

## build_wheelhouse.py

Builds the prebuilt wheels under `wheelhouse/` that the Databricks managed ingestion wizard installs, and checks that they match the source. See `CONTRIBUTING.md` (Prebuilt connector wheels, Versioning).

```bash
python3 tools/scripts/build_wheelhouse.py <source_name>     # rebuild one connector
python3 tools/scripts/build_wheelhouse.py --framework       # rebuild the framework
python3 tools/scripts/build_wheelhouse.py all               # every connector and the framework

# Don't write; fail if a wheel is missing, stale, changed without a version bump vs master,
# or if a connector's framework range excludes the framework version
python3 tools/scripts/build_wheelhouse.py <source_name> --check --base origin/master
```

Every run also checks each target's `version-change-log.md`: the newest entry must be for the `pyproject.toml` version (see `CONTRIBUTING.md`, Change log).

A committed wheel is kept when nothing that affects pipelines changed (docs, the README text in `METADATA`, the build tool version, and the test-only source simulator are ignored), so rebuilding unchanged code doesn't churn binaries.

## connector_overview.py

Prints a Markdown overview of a connector for its PR: a Mermaid diagram of the source and its
tables grouped by sync mode, a table with each table's sync mode, primary key, cursor, delete
support and column count, and the connection parameters, auth methods and allowed table options.

```bash
python tools/scripts/connector_overview.py <source_name>                  # to stdout
python tools/scripts/connector_overview.py <source_name> --output overview.md
```

Everything comes from the connector itself: `list_tables()`, `read_table_metadata()` and
`get_table_schema()`, called on a connector created the way its test class creates it (against
the source simulator, with the class's stand-in credentials), plus `connector_spec.yaml`. It
makes no network calls and never runs in live mode, so a connector needs a simulator spec.
`CONNECTOR_TEST_MODE`, `CONNECTOR_TEST_CONFIG_JSON` and `CONNECTOR_TEST_CONFIG_PATH` are
ignored, so real credentials in your shell are never used. Anything the connector prints goes
to stderr, so stdout is only the overview and can be pasted as is. A connector with more than
40 tables shows a sample per sync mode in the diagram and folds the full table.

On failure (no simulator spec, or a connector call that fails in simulate mode) it prints a
one-line error to stderr and exits 1.

Every connector PR carries the overview: it starts the PR description (see
[CONTRIBUTING.md](../../CONTRIBUTING.md#connector-pr-descriptions)) and the
`/self-review-connector` report.

## merge_python_source.py

Merges multiple source files into a single deployable Python file. This is useful for creating standalone source connectors that can be deployed without the full project structure.

By default, the merged file is saved as `_generated_{source_name}_python_source.py` in the same directory as the source implementation.

### What it does

The script combines three essential components into one file:

1. **src/databricks/labs/community_connector/libs/utils.py** - Parsing utilities for converting JSON data to PySpark types
2. **src/databricks/labs/community_connector/sources/{source_name}/{source_name}.py** - The source connector implementation (LakeflowConnect class)
3. **src/databricks/labs/community_connector/sparkpds/lakeflow_datasource.py** - PySpark DataSource registration code

### Usage

```bash
# Basic usage - saves to src/databricks/labs/community_connector/sources/{source_name}/_generated_{source_name}_python_source.py
python3 tools/scripts/merge_python_source.py <source_name>

# Regenerate all sources at once (saves to default location, -o is not supported)
python3 tools/scripts/merge_python_source.py all

# Save to a custom file location
python3 tools/scripts/merge_python_source.py <source_name> -o <output_file>
```

### Examples

```bash
# Merge Zendesk source (saves to src/databricks/labs/community_connector/sources/zendesk/_generated_zendesk_python_source.py)
python3 tools/scripts/merge_python_source.py zendesk

# Merge Example source (saves to src/databricks/labs/community_connector/sources/example/_generated_example_python_source.py)
python3 tools/scripts/merge_python_source.py example

# Regenerate all sources (auto-discovers connectors, saves to default locations)
python3 tools/scripts/merge_python_source.py all

# Merge Zendesk source and save to custom location
python3 tools/scripts/merge_python_source.py zendesk -o output/zendesk_merged.py
```

### Requirements

- Python 3.6 or higher (use `python3` command if your system has both Python 2 and 3)
- The source must exist in `src/databricks/labs/community_connector/sources/{source_name}/{source_name}.py`

### Output Format

The merged file has the following structure:
- All imports are extracted and placed at the top (deduplicated)
- `register_lakeflow_source(spark)` registers the class returned by `_build_lakeflow_source()`. The builder takes no Spark session, so the generated classes cannot capture the driver argument.
- Three sections with clear headers showing the source files

```python
# ==============================================================================
# Merged Lakeflow Source: {source_name}
# ==============================================================================
# This file is auto-generated by tools/scripts/merge_python_source.py
# ==============================================================================

# All imports at the top
from typing import Iterator
from pyspark.sql import Row
from pyspark.sql.datasource import DataSource
# ... other imports ...


def register_lakeflow_source(spark):
    """Register the Lakeflow Python source with Spark."""
    spark.dataSource.register(_build_lakeflow_source())


def _build_lakeflow_source():

    ########################################################
    # src/databricks/labs/community_connector/libs/utils.py
    ########################################################

    def parse_value(value, field_type):
        # ... content from libs/utils.py ...
    
    ########################################################
    # src/databricks/labs/community_connector/sources/{source_name}/{source_name}.py
    ########################################################

    class LakeflowConnect:
        # ... content from sources/{source_name}/{source_name}.py ...

    ########################################################
    # src/databricks/labs/community_connector/sparkpds/lakeflow_datasource.py
    ########################################################

    class LakeflowSource(DataSource):
        # ... content from sparkpds/lakeflow_datasource.py ...
    
    return LakeflowSource
```

### Help

```bash
python3 tools/scripts/merge_python_source.py --help
```

