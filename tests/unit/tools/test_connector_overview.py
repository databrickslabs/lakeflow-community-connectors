"""tools/scripts/connector_overview.py: the diagram and table a connector PR carries."""

import importlib.util
import os
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[3] / "tools" / "scripts" / "connector_overview.py"
_spec = importlib.util.spec_from_file_location("connector_overview", SCRIPT)
overview = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(overview)

SPEC = {
    "parameters": [{"name": "api_token", "required": True, "secret": True}],
    "auth_methods": [],
    "table_options": ["page_size"],
}


def _row(table, mode, keys=("id",), cursor=None, partitioned=False, columns=3):
    return {
        "table": table,
        "ingestion_type": mode,
        "primary_keys": list(keys),
        "cursor_field": cursor,
        "partitioned": partitioned,
        "columns": columns,
    }


def test_tables_are_grouped_by_sync_mode_with_their_keys_and_cursor():
    rows = [
        _row("tickets", "cdc", cursor="updated_at"),
        _row("events", "append", keys=()),
        _row("deals", "cdc_with_deletes", cursor="modified"),
        _row("brands", "snapshot"),
    ]
    diagram = overview.render_mermaid("acme", rows, SPEC)
    assert diagram.startswith("flowchart LR\n")
    assert 'src_node["acme<br/>4 table(s)<br/>credentials: api_token"]' in diagram
    for mode, title in overview.SYNC_MODES.items():
        assert f'subgraph mode_{mode}["{title}"]' in diagram
        assert f"src_node --> mode_{mode}" in diagram
    assert 't_tickets["tickets<br/>PK: id<br/>cursor: updated_at"]' in diagram
    assert 't_events["events"]' in diagram


def test_labels_and_node_ids_are_safe_for_mermaid():
    diagram = overview.render_mermaid("a", [_row('we"ird <name>', "snapshot", keys=("a&b",))], SPEC)
    assert 't_we_ird__name_["we#quot;ird #lt;name#gt;<br/>PK: a#amp;b"]' in diagram


def test_an_unknown_ingestion_type_still_gets_a_group():
    diagram = overview.render_mermaid("a", [_row("x", "mystery")], SPEC)
    assert 'subgraph mode_mystery["mystery"]' in diagram


def test_the_table_shows_deletes_partitioning_and_the_spec():
    rows = [_row("deals", "cdc_with_deletes", cursor="modified", partitioned=True), _row("brands", "snapshot")]
    text = overview.render_markdown("acme", rows, SPEC)
    assert "| `deals` | Incremental with deletes, partitioned (`cdc_with_deletes`) | `id` | `modified` | yes (`read_table_deletes`) | 3 |" in text
    assert "| `brands` | Full refresh (snapshot) (`snapshot`) | `id` | - | no | 3 |" in text
    assert "**2 table(s):** 1 cdc_with_deletes, 1 snapshot" in text
    assert "- **Connection parameters:** api_token (required, secret)" in text
    assert "- **Table options allowed:** `page_size`" in text
    assert text.count("```mermaid") == 1 and "<details>" not in text


def test_auth_methods_are_listed_with_their_parameters():
    spec = {
        "parameters": [],
        "auth_methods": [{"name": "oauth", "parameters": [{"name": "client_id", "required": True, "secret": False}]}],
        "table_options": [],
    }
    text = overview.render_markdown("acme", [_row("t", "snapshot")], spec)
    assert "- **Auth method `oauth`:** client_id (required)" in text
    assert "auth methods: oauth" in text and "- **Table options allowed:** none" in text


def test_a_large_connector_shows_a_sample_per_mode_and_folds_the_table():
    rows = [_row(f"t{i}", "cdc" if i % 2 else "snapshot", cursor="u") for i in range(overview.LARGE + 10)]
    text = overview.render_markdown("big", rows, SPEC)
    diagram = text.split("```mermaid", 1)[1].split("```", 1)[0]
    assert diagram.count('    t_') == 2 * overview.SAMPLE_PER_MODE
    assert '"+ 15 more cdc table(s)"' in diagram and '"+ 15 more snapshot table(s)"' in diagram
    assert "<details><summary>Every table</summary>" in text and text.count("| `t") == len(rows)


def test_the_spec_is_read_from_the_connector():
    zendesk = overview.spec_summary("zendesk")
    assert [p["name"] for p in zendesk["parameters"]] == ["subdomain", "email", "api_token"]
    assert zendesk["parameters"][2]["secret"] is True
    purview = overview.spec_summary("microsoft_purview")
    assert purview["auth_methods"] and purview["auth_methods"][0]["name"] == "token"


def test_the_overview_comes_from_the_connector_in_simulate_mode(monkeypatch):
    # A shell set to live mode must not make the overview call the real source.
    monkeypatch.setenv("CONNECTOR_TEST_MODE", "live")
    text = overview.overview("zendesk")
    assert text.startswith("## Connector overview: `zendesk`")
    assert "| `tickets` | Incremental (upserts by cursor) (`cdc`) | `id` | `updated_at` |" in text
    assert "| `brands` | Full refresh (snapshot) (`snapshot`) | `id` | - |" in text
    assert os.environ["CONNECTOR_TEST_MODE"] == "live"  # restored


def test_a_connector_without_a_simulator_is_refused_not_run_live():
    with pytest.raises(overview.OverviewError, match="no simulator_source"):
        overview.overview("example")


def test_an_unknown_connector_is_refused():
    with pytest.raises(overview.OverviewError, match="no connector at"):
        overview.overview("no_such_connector")


def test_the_cli_writes_the_overview_or_one_line_errors(tmp_path, capsys):
    out = tmp_path / "overview.md"
    assert overview.main(["zendesk", "--output", str(out)]) == 0
    assert out.read_text().startswith("## Connector overview: `zendesk`")
    assert overview.main(["no_such_connector"]) == 1
    assert "connector_overview: no connector at" in capsys.readouterr().err
