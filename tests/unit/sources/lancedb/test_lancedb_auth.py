"""Auth verification for the LanceDB connector (live). Creds come from env path only."""

import json
import os

import pytest

from databricks.labs.community_connector.sources.lancedb.lancedb import LancedbLakeflowConnect


def _load():
    path = os.environ.get("CONNECTOR_TEST_CONFIG_PATH")
    raw = os.environ.get("CONNECTOR_TEST_CONFIG_JSON")
    if raw:
        return json.loads(raw)
    if path and os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    pytest.skip("no live credentials provided")


def test_auth_list_tables_and_schema():
    conn = LancedbLakeflowConnect(_load())
    tables = conn.list_tables()
    print(f"TABLE_COUNT={len(tables)} NAMES={tables}")
    assert isinstance(tables, list)
    if tables:
        schema = conn.get_table_schema(tables[0], {})
        print(f"SCHEMA_FIELDS={len(schema.fields)}")
        assert len(schema.fields) > 0
