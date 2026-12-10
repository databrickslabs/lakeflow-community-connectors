"""The simulator corpus carries a custom object; read it end to end offline.

These tests go through the real connector and the HubSpot simulator spec, not
mocks: discovery, property schema, metadata, the objectTypeId-addressed
listing, and association hydration in both directions.
"""

from pathlib import Path

import pytest
import requests
from pyspark.sql.types import ArrayType, LongType, StringType

from databricks.labs.community_connector import source_simulator
from databricks.labs.community_connector.source_simulator import Simulator
from databricks.labs.community_connector.sources.hubspot.hubspot_non_crm import NON_CRM_TABLES
from tests.unit.sources.hubspot.test_hubspot_custom_objects import _connector_class

SPEC_DIR = Path(source_simulator.__file__).parent / "specs" / "hubspot"
CUSTOM_TABLE = "lfcc_asset"
CUSTOM_TYPE_ID = "2-90000001"


@pytest.fixture(name="simulated")
def _simulated():
    with Simulator(
        mode="simulate",
        spec_path=SPEC_DIR / "endpoints.yaml",
        corpus_dir=SPEC_DIR / "corpus",
    ):
        yield


def _read(conn, table):
    records, _ = conn.read_table(table, {}, {})
    return {record["id"]: record for record in records}


@pytest.mark.usefixtures("simulated")
@pytest.mark.parametrize("generated", [False, True])
def test_custom_object_discovery_schema_and_metadata(generated):
    conn = _connector_class(generated)({"access_token": "simulator-fake-access-token"})

    tables = conn.list_tables()
    assert tables[:9] == list(conn._STANDARD_OBJECT_TYPES)
    # Discovered custom objects follow the standard CRM set; this branch's
    # non-CRM resource tables come after them.
    assert tables[9:] == [CUSTOM_TABLE, *NON_CRM_TABLES]

    schema = conn.get_table_schema(CUSTOM_TABLE, {})
    assert schema["contacts"].dataType == ArrayType(StringType(), True)
    properties = schema["properties"].dataType
    assert properties["asset_name"].dataType == StringType()
    assert properties["asset_value"].dataType == LongType()
    assert properties["hs_lastmodifieddate"].dataType == StringType()
    # The schema's 0-116 postal-mail edge has no table, so it adds no column.
    assert [f.name for f in schema.fields] == [
        "id", "createdAt", "updatedAt", "archived", "contacts", "properties",
    ]
    contacts_schema = conn.get_table_schema("contacts", {})
    assert contacts_schema[CUSTOM_TABLE].dataType == ArrayType(StringType(), True)

    metadata = conn.read_table_metadata(CUSTOM_TABLE, {})
    assert metadata["primary_keys"] == ["id"]
    assert metadata["cursor_field"] == "updatedAt"
    assert metadata["ingestion_type"] == "cdc"


@pytest.mark.usefixtures("simulated")
@pytest.mark.parametrize("generated", [False, True])
def test_custom_object_read_hydrates_associations_both_directions(generated):
    conn = _connector_class(generated)({"access_token": "simulator-fake-access-token"})
    conn.list_tables()

    assets = _read(conn, CUSTOM_TABLE)
    assert set(assets) == {"5001", "5002"}
    assert assets["5001"]["contacts"] == ["1000"]
    assert assets["5002"]["contacts"] == []
    assert assets["5001"]["properties"]["asset_name"] == "SIM-ASSET-01"

    contacts = _read(conn, "contacts")
    assert contacts["1000"][CUSTOM_TABLE] == ["5001"]
    assert all(contacts[i][CUSTOM_TABLE] == [] for i in ("1001", "1002", "1003"))


@pytest.mark.usefixtures("simulated")
def test_undeclared_custom_object_type_is_a_hubspot_400_not_unknown_endpoint():
    base = "https://api.hubapi.com/crm/objects/2026-09/2-123"
    listing = requests.get(base, timeout=5)
    search = requests.post(f"{base}/search", json={"limit": 10}, timeout=5)
    for response in (listing, search):
        assert response.status_code == 400
        assert "Unable to infer object type from: 2-123" in response.json()["message"]
    declared = requests.post(
        f"https://api.hubapi.com/crm/objects/2026-09/{CUSTOM_TYPE_ID}/search",
        json={"limit": 10}, timeout=5,
    )
    assert declared.status_code == 200
    assert {"5001", "5002"} <= {r["id"] for r in declared.json()["results"]}
