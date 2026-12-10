"""tools/scripts/connector_overview.py: the diagram and table a connector PR carries."""

import importlib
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


def test_tables_whose_names_sanitize_alike_get_distinct_nodes():
    diagram = overview.render_mermaid("a", [_row("a-b", "snapshot"), _row("a_b", "snapshot")], SPEC)
    assert 't_a_b["a-b<br/>PK: id"]' in diagram and 't_a_b_2["a_b<br/>PK: id"]' in diagram


def test_an_unknown_ingestion_type_still_gets_a_group_and_a_count():
    rows = [_row("x", "mystery"), _row("y", "cdc", cursor="u")]
    assert 'subgraph mode_mystery["mystery"]' in overview.render_mermaid("a", rows, SPEC)
    assert "**2 table(s):** 1 cdc, 1 mystery" in overview.render_markdown("a", rows, SPEC)


def test_the_table_shows_deletes_partitioning_and_the_spec():
    rows = [
        _row("deals", "cdc_with_deletes", cursor="modified", partitioned=True),
        _row("brands", "snapshot"),
    ]
    text = overview.render_markdown("acme", rows, SPEC)
    assert (
        "| `deals` | Incremental with deletes, partitioned (`cdc_with_deletes`) | `id` "
        "| `modified` | yes (`read_table_deletes`) | 3 |"
    ) in text
    assert "| `brands` | Full refresh (snapshot) (`snapshot`) | `id` | - | no | 3 |" in text
    assert "**2 table(s):** 1 cdc_with_deletes, 1 snapshot" in text
    assert "- **Connection parameters:** api_token (required, secret)" in text
    assert "- **Table options allowed:** `page_size`" in text
    assert text.count("```mermaid") == 1 and "<details>" not in text


def test_auth_methods_are_listed_with_their_parameters():
    spec = {
        "parameters": [],
        "auth_methods": [
            {
                "name": "oauth",
                "parameters": [{"name": "client_id", "required": True, "secret": False}],
            }
        ],
        "table_options": [],
    }
    text = overview.render_markdown("acme", [_row("t", "snapshot")], spec)
    assert "- **Auth method `oauth`:** client_id (required)" in text
    assert "auth methods: oauth" in text and "- **Table options allowed:** none" in text


def test_a_large_connector_shows_a_sample_per_mode_and_folds_the_table():
    rows = [
        _row(f"t{i}", "cdc" if i % 2 else "snapshot", cursor="u")
        for i in range(overview.LARGE + 10)
    ]
    text = overview.render_markdown("big", rows, SPEC)
    diagram = text.split("```mermaid", 1)[1].split("```", 1)[0]
    assert diagram.count("    t_") == 2 * overview.SAMPLE_PER_MODE
    assert '"+ 15 more cdc table(s)"' in diagram and '"+ 15 more snapshot table(s)"' in diagram
    assert "<details><summary>Every table</summary>" in text and text.count("| `t") == len(rows)


def test_the_spec_is_read_from_connector_spec_yaml(tmp_path, monkeypatch):
    (tmp_path / "acme").mkdir()
    (tmp_path / "acme" / "connector_spec.yaml").write_text("""
connection:
  parameters:
    - {name: subdomain, required: true}
    - {name: api_token, required: true, secret: true}
  auth_methods:
    - name: oauth
      parameters:
        - {name: client_secret, required: true, secret: true}
external_options_allowlist: "page_size, start_date"
""")
    monkeypatch.setattr(overview, "SOURCES", tmp_path)
    assert overview.spec_summary("acme") == {
        "parameters": [
            {"name": "subdomain", "required": True, "secret": False},
            {"name": "api_token", "required": True, "secret": True},
        ],
        "auth_methods": [
            {
                "name": "oauth",
                "parameters": [{"name": "client_secret", "required": True, "secret": True}],
            }
        ],
        "table_options": ["page_size", "start_date"],
    }
    assert overview.spec_summary("missing")["parameters"] == []


def _spy_on_simulator(monkeypatch):
    """Record each Simulator the harness creates: its mode and the credential overrides then set."""
    suite = importlib.import_module("tests.unit.sources.test_suite")
    real, seen = suite.Simulator, []

    def spy(**kwargs):
        seen.append(
            {
                "mode": kwargs.get("mode"),
                "overrides": [k for k in overview.CREDENTIAL_OVERRIDES if k in os.environ],
            }
        )
        return real(**kwargs)

    monkeypatch.setattr(suite, "Simulator", spy)
    return seen


def test_the_overview_runs_in_simulate_mode_with_stand_in_credentials(tmp_path, monkeypatch):
    # A shell set up for a live run must not make the overview use it.
    monkeypatch.setenv("CONNECTOR_TEST_MODE", "live")
    monkeypatch.setenv("CONNECTOR_TEST_CONFIG_JSON", '{"subdomain": "real"}')
    monkeypatch.setenv("CONNECTOR_TEST_CONFIG_PATH", str(tmp_path / "real.json"))
    seen = _spy_on_simulator(monkeypatch)
    text = overview.overview("zendesk")
    assert seen == [{"mode": "simulate", "overrides": []}]
    assert text.startswith("## Connector overview: `zendesk`")
    assert (
        "| `tickets` | Incremental (upserts by cursor) (`cdc`) | `id` | `updated_at` | no | 38 |"
        in text
    )
    assert "| `brands` | Full refresh (snapshot) (`snapshot`) | `id` | - | no |" in text
    # restored
    assert os.environ["CONNECTOR_TEST_MODE"] == "live"
    assert os.environ["CONNECTOR_TEST_CONFIG_JSON"] == '{"subdomain": "real"}'
    assert os.environ["CONNECTOR_TEST_CONFIG_PATH"] == str(tmp_path / "real.json")


def test_partitioned_tables_are_marked():
    text = overview.overview("dicomweb")
    assert (
        "| `studies` | Incremental (upserts by cursor), partitioned (`cdc`) "
        "| `study_instance_uid` | `study_date` | no | 11 |"
    ) in text
    assert "| `diagnostics` | Incremental (upserts by cursor) (`cdc`) |" in text
    assert "partitioned reads" in text


class _FakeTestClass:
    """Stands in for a connector's test class, to drive failures the real connectors lack."""

    simulator_source = "fake"
    table_configs = {}
    connector = None
    torn_down = False

    @classmethod
    def setup_class(cls):
        print("[FAKE DEBUG] connector created")

    @classmethod
    def teardown_class(cls):
        cls.torn_down = True

    def _is_partitioned(self, table):
        return False


class _Connector:
    def __init__(self, fail_on=None):
        self.fail_on = fail_on

    def list_tables(self):
        print("[FAKE DEBUG] listing tables")
        if self.fail_on == "list_tables":
            raise KeyError("tables")
        return ["t"]

    def read_table_metadata(self, table, options):
        if self.fail_on == "metadata":
            raise ValueError("bad metadata")
        return {"ingestion_type": "snapshot", "primary_keys": ["id"]}

    def get_table_schema(self, table, options):
        raise RuntimeError("schema needs live data")


def test_connector_output_goes_to_stderr_not_into_the_overview(capsys):
    fake = type("Fake", (_FakeTestClass,), {"connector": _Connector()})
    rows = overview.table_metadata(fake)
    assert rows[0]["table"] == "t" and rows[0]["columns"] is None
    out, err = capsys.readouterr()
    assert out == "" and "[FAKE DEBUG] connector created" in err and "listing tables" in err


@pytest.mark.parametrize(
    "fail_on, message",
    [
        ("list_tables", "list_tables() failed in simulate mode: KeyError: 'tables'"),
        ("metadata", "read_table_metadata('t') failed in simulate mode: ValueError: bad metadata"),
    ],
)
def test_a_failing_connector_call_is_a_one_line_error(fail_on, message):
    fake = type("Fake", (_FakeTestClass,), {"connector": _Connector(fail_on)})
    with pytest.raises(overview.OverviewError) as err:
        overview.table_metadata(fake)
    assert str(err.value) == message
    assert fake.torn_down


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
