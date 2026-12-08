"""Print a Markdown overview of a connector: a Mermaid diagram plus a table summary.

The overview is built from the connector itself, not from its docs: the tables come from
``list_tables()`` and each table's sync mode, primary key and cursor from
``read_table_metadata()``. The connector is created the way its test class does it, against the
source simulator with the class's stand-in credentials, so no network and no real credentials
are used: the credential overrides the test harness reads (``CONNECTOR_TEST_CONFIG_JSON`` and
``CONNECTOR_TEST_CONFIG_PATH``) are cleared while it runs. Anything the connector prints goes to
stderr, so stdout holds only the overview. Connection parameters, auth methods and table
options come from ``connector_spec.yaml``.

The output goes into the connector's PR (the self-review report and the PR description), so
reviewers see the shape of the source at a glance.

Usage::

    python tools/scripts/connector_overview.py <source_name> [--output PATH]
"""

import argparse
import contextlib
import importlib.util
import inspect
import os
import re
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
SOURCES = REPO_ROOT / "src" / "databricks" / "labs" / "community_connector" / "sources"
TESTS = REPO_ROOT / "tests" / "unit" / "sources"

# How each ingestion type syncs, in the order the diagram shows them.
SYNC_MODES = {
    "cdc": "Incremental (upserts by cursor)",
    "cdc_with_deletes": "Incremental with deletes",
    "append": "Incremental (append only)",
    "snapshot": "Full refresh (snapshot)",
}
_NODE_ID = re.compile(r"[^A-Za-z0-9_]")
# Credential overrides the harness's _load_config reads before replay_config, in every mode.
CREDENTIAL_OVERRIDES = ("CONNECTOR_TEST_CONFIG_JSON", "CONNECTOR_TEST_CONFIG_PATH")
# Above this many tables the diagram shows a sample per sync mode, and the table folds away.
LARGE = 40
SAMPLE_PER_MODE = 10


class OverviewError(RuntimeError):
    pass


# --------------------------------------------------------------------------- reading


def load_test_class(source: str):
    """The connector's test class (a LakeflowConnectTests subclass with a connector_class)."""
    if str(REPO_ROOT) not in sys.path:
        sys.path.insert(0, str(REPO_ROOT))
    # The shared suite lives under tests/, which is not an installed package.
    suite = importlib.import_module("tests.unit.sources.test_suite")
    LakeflowConnectTests = suite.LakeflowConnectTests  # pylint: disable=invalid-name

    candidates = sorted(TESTS.joinpath(source).glob("test_*lakeflow_connect.py"))
    if not candidates:
        raise OverviewError(f"no tests/unit/sources/{source}/test_*lakeflow_connect.py")
    module_name = f"tests.unit.sources.{source}.{candidates[0].stem}"
    spec = importlib.util.spec_from_file_location(module_name, candidates[0])
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    for _, obj in inspect.getmembers(module, inspect.isclass):
        if (
            issubclass(obj, LakeflowConnectTests)
            and getattr(obj, "connector_class", None) is not None
        ):
            return obj
    raise OverviewError(
        f"{candidates[0].name} has no LakeflowConnectTests subclass with a connector_class"
    )


def table_metadata(test_class) -> List[Dict[str, Any]]:
    """One entry per table, read from the connector in simulate mode with its stand-in
    credentials. Never live: a test class without a simulator spec is refused, and the mode is
    set here whatever the shell says."""
    if not getattr(test_class, "simulator_source", None):
        raise OverviewError(
            f"{test_class.__name__} has no simulator_source; "
            "the overview runs only in simulate mode"
        )
    saved = {k: os.environ.pop(k, None) for k in ("CONNECTOR_TEST_MODE", *CREDENTIAL_OVERRIDES)}
    os.environ["CONNECTOR_TEST_MODE"] = "simulate"
    try:
        with contextlib.redirect_stdout(sys.stderr):
            try:
                test_class.setup_class()
            except Exception as err:  # pylint: disable=broad-except
                raise OverviewError(
                    f"could not create the connector in simulate mode: {type(err).__name__}: {err}"
                ) from err
            try:
                return _read_tables(test_class)
            finally:
                test_class.teardown_class()
    finally:
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def _read_tables(test_class) -> List[Dict[str, Any]]:
    connector = test_class.connector
    configs = test_class.table_configs or {}
    # The harness's own rule for which tables use partitioned reads.
    is_partitioned = test_class()._is_partitioned  # pylint: disable=protected-access
    rows = []
    for table in _call("list_tables()", connector.list_tables):
        options = configs.get(table, {})
        metadata = _call(
            f"read_table_metadata({table!r})", connector.read_table_metadata, table, options
        )
        metadata = metadata or {}
        rows.append(
            {
                "table": table,
                "ingestion_type": metadata.get("ingestion_type", "unknown"),
                "primary_keys": list(metadata.get("primary_keys") or []),
                "cursor_field": metadata.get("cursor_field"),
                "partitioned": bool(_call(f"is_partitioned({table!r})", is_partitioned, table)),
                "columns": _column_count(connector, table, options),
            }
        )
    return rows


def _call(what: str, func, *args):
    """func(*args), with any failure as a one-line OverviewError naming the call."""
    try:
        return func(*args)
    except Exception as err:  # pylint: disable=broad-except
        raise OverviewError(f"{what} failed in simulate mode: {type(err).__name__}: {err}") from err


def _column_count(connector, table: str, options: dict) -> Optional[int]:
    try:
        return len(connector.get_table_schema(table, options).fields)
    except Exception:  # pylint: disable=broad-except
        # The schema is a nice-to-have in an overview; a table whose schema needs live data
        # still gets the rest of its row.
        return None


def spec_summary(source: str) -> Dict[str, Any]:
    """Connection parameters, auth methods and allowed table options from connector_spec.yaml."""
    path = SOURCES / source / "connector_spec.yaml"
    if not path.is_file():
        return {"parameters": [], "auth_methods": [], "table_options": []}
    spec = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    connection = spec.get("connection") or {}
    methods = [
        {"name": m.get("name", "?"), "parameters": _parameters(m.get("parameters"))}
        for m in connection.get("auth_methods") or []
    ]
    allowlist = spec.get("external_options_allowlist") or ""
    if isinstance(allowlist, list):
        allowlist = ",".join(str(o) for o in allowlist)
    return {
        "parameters": _parameters(connection.get("parameters")),
        "auth_methods": methods,
        "table_options": [o.strip() for o in str(allowlist).split(",") if o.strip()],
    }


def _parameters(items) -> List[Dict[str, Any]]:
    return [
        {
            "name": p.get("name", "?"),
            "required": bool(p.get("required")),
            "secret": bool(p.get("secret")),
        }
        for p in items or []
        if isinstance(p, dict)
    ]


# --------------------------------------------------------------------------- rendering


def _label(text: str) -> str:
    """Text safe inside a Mermaid quoted label."""
    return (
        str(text)
        .replace("&", "#amp;")
        .replace('"', "#quot;")
        .replace("<", "#lt;")
        .replace(">", "#gt;")
    )


def _param(p: Dict[str, Any]) -> str:
    flags = [f for f, on in (("required", p["required"]), ("secret", p["secret"])) if on]
    return f"{p['name']} ({', '.join(flags)})" if flags else p["name"]


def auth_line(spec: Dict[str, Any]) -> str:
    if spec["auth_methods"]:
        return "auth methods: " + ", ".join(m["name"] for m in spec["auth_methods"])
    secrets = [p["name"] for p in spec["parameters"] if p["secret"]]
    return "credentials: " + (", ".join(secrets) if secrets else "none declared")


def _modes_present(rows: List[Dict[str, Any]]) -> List[str]:
    """Every ingestion type in rows: the known ones in SYNC_MODES order, then any others."""
    present = {r["ingestion_type"] for r in rows}
    return [m for m in SYNC_MODES if m in present] + sorted(present - set(SYNC_MODES))


def _node_ids(rows: List[Dict[str, Any]]) -> Dict[str, str]:
    """A distinct Mermaid node id per table; names that sanitize alike get a numeric suffix."""
    ids: Dict[str, str] = {}
    used = set()
    for row in rows:
        base = f"t_{_NODE_ID.sub('_', row['table'])}"
        node, n = base, 1
        while node in used:
            n += 1
            node = f"{base}_{n}"
        used.add(node)
        ids[row["table"]] = node
    return ids


def render_mermaid(source: str, rows: List[Dict[str, Any]], spec: Dict[str, Any]) -> str:
    lines = ["flowchart LR"]
    node_ids = _node_ids(rows)
    title = f"{source}<br/>{len(rows)} table(s)<br/>{auth_line(spec)}"
    lines.append(f'  src_node["{_label(title).replace("#lt;br/#gt;", "<br/>")}"]')
    for mode in _modes_present(rows):
        members = [r for r in rows if r["ingestion_type"] == mode]
        group = f"mode_{_NODE_ID.sub('_', mode)}"
        lines.append(f'  subgraph {group}["{_label(SYNC_MODES.get(mode, mode))}"]')
        shown = members if len(rows) <= LARGE else members[:SAMPLE_PER_MODE]
        for row in shown:
            parts = [row["table"]]
            if row["primary_keys"]:
                parts.append("PK: " + ", ".join(row["primary_keys"]))
            if row["cursor_field"]:
                parts.append(f"cursor: {row['cursor_field']}")
            if row["partitioned"]:
                parts.append("partitioned reads")
            label = "<br/>".join(_label(p) for p in parts)
            lines.append(f'    {node_ids[row["table"]]}["{label}"]')
        if len(shown) < len(members):
            lines.append(
                f'    more_{group}["+ {len(members) - len(shown)} more {_label(mode)} table(s)"]'
            )
        lines.append("  end")
        lines.append(f"  src_node --> {group}")
    return "\n".join(lines)


def render_markdown(source: str, rows: List[Dict[str, Any]], spec: Dict[str, Any]) -> str:
    out = [
        f"## Connector overview: `{source}`",
        "",
        "```mermaid",
        render_mermaid(source, rows, spec),
        "```",
        "",
    ]
    counts = ", ".join(
        f"{sum(r['ingestion_type'] == m for r in rows)} {m}" for m in _modes_present(rows)
    )
    out += [f"**{len(rows)} table(s):** {counts}", ""]
    if len(rows) > LARGE:
        out += ["<details><summary>Every table</summary>", ""]
    out += [
        "| Table | Sync | Primary key | Cursor | Deletes | Columns |",
        "|---|---|---|---|---|---|",
    ]
    for row in rows:
        mode = row["ingestion_type"]
        deletes = "yes (`read_table_deletes`)" if mode == "cdc_with_deletes" else "no"
        sync = SYNC_MODES.get(mode, mode) + (", partitioned" if row["partitioned"] else "")
        out.append(
            f"| `{row['table']}` | {sync} (`{mode}`) | "
            f"{', '.join(f'`{k}`' for k in row['primary_keys']) or '-'} | "
            f"{'`' + row['cursor_field'] + '`' if row['cursor_field'] else '-'} | {deletes} | "
            f"{row['columns'] if row['columns'] is not None else '-'} |"
        )
    out.append("")
    if len(rows) > LARGE:
        out += ["</details>", ""]
    if spec["auth_methods"]:
        for method in spec["auth_methods"]:
            params = ", ".join(_param(p) for p in method["parameters"]) or "no parameters"
            out.append(f"- **Auth method `{method['name']}`:** {params}")
    if spec["parameters"]:
        out.append(
            "- **Connection parameters:** " + ", ".join(_param(p) for p in spec["parameters"])
        )
    out.append(
        "- **Table options allowed:** "
        + (", ".join(f"`{o}`" for o in spec["table_options"]) if spec["table_options"] else "none")
    )
    out += [
        "",
        f"<sub>Generated by `python tools/scripts/connector_overview.py {source}` from the "
        "connector's own `list_tables()` and `read_table_metadata()` (simulate mode) and "
        "`connector_spec.yaml`.</sub>",
        "",
    ]
    return "\n".join(out)


def overview(source: str) -> str:
    if not SOURCES.joinpath(source).is_dir():
        raise OverviewError(f"no connector at {SOURCES.joinpath(source).relative_to(REPO_ROOT)}")
    try:
        # Importing the test module imports the connector, which may print.
        with contextlib.redirect_stdout(sys.stderr):
            test_class = load_test_class(source)
    except OverviewError:
        raise
    except Exception as err:  # pylint: disable=broad-except
        raise OverviewError(
            f"could not import the {source} test module: {type(err).__name__}: {err}"
        ) from err
    rows = table_metadata(test_class)
    return render_markdown(source, rows, spec_summary(source))


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("source_name")
    parser.add_argument("--output", type=Path, help="write the Markdown here instead of stdout")
    args = parser.parse_args(argv)
    try:
        text = overview(args.source_name)
    except OverviewError as err:
        print(f"connector_overview: {err}", file=sys.stderr)
        return 1
    if args.output:
        args.output.write_text(text, encoding="utf-8")
    else:
        sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
