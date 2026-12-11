"""The simulator corpus carries a custom object; read it end to end offline.

These tests go through the real connector and the HubSpot simulator spec, not
mocks: discovery, property schema, metadata, the objectTypeId-addressed
listing, and association hydration in both directions.
"""

import json
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock
from urllib.parse import parse_qs, urlparse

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


@pytest.fixture(name="simulator")
def _simulator():
    with Simulator(
        mode="simulate",
        spec_path=SPEC_DIR / "endpoints.yaml",
        corpus_dir=SPEC_DIR / "corpus",
    ) as simulator:
        yield simulator


@pytest.fixture(name="simulated")
def _simulated(simulator):
    yield simulator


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
@pytest.mark.parametrize("generated", [False, True])
def test_default_incremental_reads_keep_master_empty_associations(generated):
    """``legacy`` (default): search reads write [] like master; ``complete``
    hydrates the same records per parent."""
    conn = _connector_class(generated)({"access_token": "simulator-fake-access-token"})
    conn.list_tables()
    start = {"updatedAt": "2024-01-01T00:00:00.000Z"}
    records, _ = conn.read_table("contacts", dict(start), {})
    legacy = {record["id"]: record for record in records}
    assert legacy["1000"][CUSTOM_TABLE] == [] and legacy["1000"]["companies"] == []
    records, _ = conn.read_table(
        "contacts", dict(start), {"association_hydration": "complete"}
    )
    complete = {record["id"]: record for record in records}
    assert complete["1000"][CUSTOM_TABLE] == ["5001"]
    records, _ = conn.read_table(
        CUSTOM_TABLE, dict(start), {"association_hydration": "complete"}
    )
    assert {r["id"]: r["contacts"] for r in records}["5001"] == ["1000"]


@pytest.mark.usefixtures("simulated")
def test_object_listing_embeds_requested_associations_like_hubspot():
    """HubSpot keys an embedded custom target by its fullyQualifiedName."""
    response = requests.get(
        "https://api.hubapi.com/crm/v3/objects/contacts",
        params={"limit": 100, "archived": "false", "associations": f"companies,{CUSTOM_TYPE_ID}"},
        timeout=5,
    )
    contacts = {r["id"]: r for r in response.json()["results"]}
    assert contacts["1000"]["associations"] == {"p00000000_lfcc_asset": {"results": [
        {"id": "5001", "type": f"contact_to_{CUSTOM_TABLE}"}]}}
    assert "associations" not in contacts["1001"]


NAME_ROUTES = [
    ("GET", f"/properties/v2/{CUSTOM_TABLE}/properties", None),
    ("GET", f"/crm/v3/objects/{CUSTOM_TABLE}", None),
    ("GET", f"/crm/v3/objects/{CUSTOM_TABLE}?archived=true", None),
    ("POST", f"/crm/v3/objects/{CUSTOM_TABLE}/search", {"limit": 10}),
    ("GET", f"/crm/v3/objects/contacts?associations=companies,{CUSTOM_TABLE}", None),
    ("POST", f"/crm/v4/associations/contacts/{CUSTOM_TABLE}/batch/read", {"inputs": [{"id": "1000"}]}),
    ("POST", f"/crm/v4/associations/{CUSTOM_TABLE}/contacts/batch/read", {"inputs": [{"id": "5001"}]}),
    ("GET", f"/crm/v4/objects/{CUSTOM_TABLE}/5001/associations/contacts", None),
    ("GET", f"/crm/v4/objects/contacts/1000/associations/{CUSTOM_TABLE}", None),
    ("GET", f"/crm/v3/objects/{CUSTOM_TABLE}/5001", None),
]


@pytest.mark.usefixtures("simulated")
@pytest.mark.parametrize("method,path,body", NAME_ROUTES)
def test_custom_object_name_is_rejected_like_hubspot(method, path, body):
    """HubSpot resolves custom objects only by objectTypeId (live probe)."""
    response = requests.request(method, f"https://api.hubapi.com{path}", json=body, timeout=5)
    assert response.status_code == 400
    assert response.json()["message"] == f"Unable to infer object type from: {CUSTOM_TABLE}"


@pytest.mark.usefixtures("simulated")
def test_custom_object_properties_are_served_by_object_type_id():
    response = requests.get(
        f"https://api.hubapi.com/properties/v2/{CUSTOM_TYPE_ID}/properties", timeout=5
    )
    assert response.status_code == 200
    assert "asset_name" in {prop["name"] for prop in response.json()}


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("hydration", ["legacy", "complete"])
def test_custom_table_schema_and_reads_never_address_it_by_name(
    simulator, generated, hydration
):
    """The lfcc_asset schema and every read path go through the objectTypeId,
    and custom targets never ride on the embedded associations= list."""
    seen = []
    real = requests.Session.send

    def spy(session, prepared, **kwargs):
        seen.append(prepared.url)
        return real(session, prepared, **kwargs)

    conn = _connector_class(generated)({"access_token": "simulator-fake-access-token"})
    options = {"association_hydration": hydration}
    with mock.patch.object(requests.Session, "send", spy):
        conn.list_tables()
        schema = conn.get_table_schema(CUSTOM_TABLE, options)
        assert "asset_name" in schema["properties"].dataType.fieldNames()
        assert set(_read_with(conn, CUSTOM_TABLE, {}, options)) == {"5001", "5002"}
        assert _read_with(conn, CUSTOM_TABLE, {"updatedAt": "2024-01-01T00:00:00.000Z"}, options)
        contacts = _read_with(conn, "contacts", {}, options)
        assert contacts["1000"][CUSTOM_TABLE] == ["5001"]
    assert seen, "simulator traffic was not observed"
    for url in seen:
        parsed = urlparse(url)
        assert CUSTOM_TABLE not in parsed.path, url
        embedded = parse_qs(parsed.query).get("associations", [""])[0].split(",")
        assert CUSTOM_TABLE not in embedded and CUSTOM_TYPE_ID not in embedded, url
    _ = simulator


def _read_with(conn, table, start, options):
    records, _ = conn.read_table(table, dict(start), options)
    return {record["id"]: record for record in records}


@pytest.mark.usefixtures("simulated")
def test_undeclared_custom_object_type_is_a_hubspot_400_not_unknown_endpoint():
    base = "https://api.hubapi.com/crm/v3/objects/2-123"
    listing = requests.get(base, timeout=5)
    search = requests.post(f"{base}/search", json={"limit": 10}, timeout=5)
    for response in (listing, search):
        assert response.status_code == 400
        assert "Unable to infer object type from: 2-123" in response.json()["message"]
    declared = requests.post(
        f"https://api.hubapi.com/crm/v3/objects/{CUSTOM_TYPE_ID}/search",
        json={"limit": 10}, timeout=5,
    )
    assert declared.status_code == 200
    assert {"5001", "5002"} <= {r["id"] for r in declared.json()["results"]}


SEARCH_URL = f"https://api.hubapi.com/crm/v3/objects/{CUSTOM_TYPE_ID}/search"
NOW_MS = str(int(datetime.now(timezone.utc).timestamp() * 1000))


def _search(**body):
    response = requests.post(SEARCH_URL, json=body, timeout=5)
    assert response.status_code == 200
    return response.json()


def _filters(*filters):
    return [{"filters": [
        {"propertyName": name, "operator": operator, "value": value}
        for name, operator, value in filters
    ]}]


@pytest.mark.usefixtures("simulated")
def test_custom_object_search_honors_filters():
    impossible = _search(filterGroups=_filters(("hs_object_id", "EQ", "99999999")), limit=1)
    assert impossible == {"results": [], "paging": {}, "total": 0}

    after_first = _search(
        filterGroups=_filters(
            ("hs_lastmodifieddate", "GT", "1707091200000"),  # 2024-02-05T00:00:00Z
            ("hs_lastmodifieddate", "LTE", NOW_MS),
        ),
        limit=10,
    )
    assert [r["id"] for r in after_first["results"]] == ["5002"]
    assert after_first["total"] == 1

    before_second = _search(
        filterGroups=_filters(("hs_lastmodifieddate", "LT", "1707177600000")),  # 02-06
        limit=10,
    )
    assert [r["id"] for r in before_second["results"]] == ["5001"]
    # Without an upper bound the synthesized future versions are visible too.
    unbounded = _search(filterGroups=_filters(("hs_object_id", "GTE", "5002")), limit=10)
    assert unbounded["total"] == 4
    assert all(r["id"] == "5002" for r in unbounded["results"])


@pytest.mark.usefixtures("simulated")
def test_custom_object_search_pages_with_after_and_total():
    body = {
        "filterGroups": _filters(("hs_lastmodifieddate", "LTE", NOW_MS)),
        "sorts": [{"propertyName": "hs_object_id", "direction": "DESCENDING"}],
        "limit": 1,
    }
    first = _search(**body)
    assert [r["id"] for r in first["results"]] == ["5002"]
    assert first["total"] == 2
    second = _search(**body, after=first["paging"]["next"]["after"])
    assert [r["id"] for r in second["results"]] == ["5001"]
    assert second["paging"] == {} and second["total"] == 2


def _incremental(conn, offset):
    records, next_offset = conn.read_table(CUSTOM_TABLE, offset, {})
    records = list(records)
    ids = [record["id"] for record in records]
    assert len(ids) == len(set(ids)), f"duplicate ids within one read: {ids}"
    return set(ids), next_offset


@pytest.mark.parametrize("generated", [False, True])
def test_custom_object_incremental_read_advances_without_skips(simulator, generated):
    # Drop the synthesize_future_records clones (the generic suite's cap probe)
    # so this test isolates cursor movement over authored records.
    assets = simulator.corpus.tables[CUSTOM_TABLE]
    assets[:] = [asset for asset in assets if asset["updatedAt"] < "2025"]
    conn = _connector_class(generated)({"access_token": "simulator-fake-access-token"})
    conn.list_tables()

    first, offset = _incremental(conn, {"updatedAt": "2024-01-01T00:00:00.000Z"})
    assert first == {"5001", "5002"}
    assert offset == {"updatedAt": "2024-02-06T00:00:00.000Z"}

    # Caught up: nothing new, the offset holds, so the stream can stop. Only
    # the boundary record may repeat (an inclusive cursor re-reads it).
    repeat, same = _incremental(conn, offset)
    assert repeat <= {"5002"} and same == offset

    # A later modification is picked up and the cursor moves past it.
    assets[0]["updatedAt"] = "2024-03-01T00:00:00.000Z"
    assets[0]["properties"]["hs_lastmodifieddate"] = "2024-03-01T00:00:00.000Z"
    later, advanced = _incremental(conn, offset)
    assert "5001" in later and later <= {"5001", "5002"}
    assert advanced == {"updatedAt": "2024-03-01T00:00:00.000Z"}


def _batch_read(from_type, to_type, *parent_ids):
    url = f"https://api.hubapi.com/crm/v4/associations/{from_type}/{to_type}/batch/read"
    return requests.post(url, json={"inputs": [{"id": i} for i in parent_ids]}, timeout=5)


def _no_associations(to_name, from_name, parent_id):
    return {
        "status": "error",
        "category": "OBJECT_NOT_FOUND",
        "subCategory": "crm.associations.NO_ASSOCIATIONS_FOUND",
        "message": f"No {to_name} is associated with {from_name} {parent_id}.",
        "context": {"fromObjectId": [parent_id], "fromObjectType": [from_name],
                    "toObjectType": [to_name]},
    }


def _user_defined(type_id):
    return [{"category": "USER_DEFINED", "typeId": type_id, "label": None,
             "fromObjectTypeId": None, "toObjectTypeId": None}]


@pytest.mark.usefixtures("simulated")
def test_association_batches_match_hubspot_207_shapes():
    mixed = _batch_read("contacts", CUSTOM_TYPE_ID, "1000", "1001")
    assert mixed.status_code == 207
    body = mixed.json()
    assert body["status"] == "COMPLETE"
    assert body["results"] == [{"from": {"id": "1000"}, "to": [
        {"toObjectId": 5001, "associationTypes": _user_defined(2)}]}]
    assert body["errors"] == [_no_associations("lfcc_asset", "contact", "1001")]
    assert body["numErrors"] == 1

    reverse = _batch_read(CUSTOM_TYPE_ID, "contacts", "5001", "5002").json()
    assert reverse["results"][0]["to"] == [
        {"toObjectId": 1000, "associationTypes": _user_defined(1)}]
    assert reverse["errors"] == [_no_associations("contact", "lfcc_asset", "5002")]

    unassociated = _batch_read("contacts", CUSTOM_TYPE_ID, "1001", "1002")
    assert unassociated.status_code == 207
    body = unassociated.json()
    assert body["results"] == [] and body["numErrors"] == 2
    assert [e["context"]["fromObjectId"] for e in body["errors"]] == [["1001"], ["1002"]]

    linked = _batch_read(CUSTOM_TYPE_ID, "contacts", "5001")
    assert linked.status_code == 200
    assert "errors" not in linked.json() and "numErrors" not in linked.json()


@pytest.mark.usefixtures("simulated")
@pytest.mark.parametrize("generated", [False, True])
def test_typed_associations_read_through_207_batches(generated):
    conn = _connector_class(generated)({"access_token": "simulator-fake-access-token"})
    conn.list_tables()
    typed = {"association_value_mode": "typed"}
    records, _ = conn.read_table(CUSTOM_TABLE, {}, typed)
    assets = {record["id"]: record for record in records}
    assert assets["5001"]["contacts"] == [
        {"id": "1000", "typeId": 1, "category": "USER_DEFINED", "label": None}]
    assert assets["5002"]["contacts"] == []
    records, _ = conn.read_table("contacts", {}, typed)
    contacts = {record["id"]: record for record in records}
    assert contacts["1000"][CUSTOM_TABLE] == [
        {"id": "5001", "typeId": 2, "category": "USER_DEFINED", "label": None}]
    assert contacts["1001"][CUSTOM_TABLE] == []


# Singular object-type names HubSpot puts in NO_ASSOCIATIONS_FOUND errors, as
# recorded from a live portal. Meetings are "meeting_event", not "meeting".
LIVE_CONTEXT_NAMES = {
    "contacts": "contact", "companies": "company", "deals": "deal",
    "tickets": "ticket", "calls": "call", "emails": "email",
    "meetings": "meeting_event", "tasks": "task", "notes": "note",
}


@pytest.mark.usefixtures("simulated")
@pytest.mark.parametrize("table", sorted(LIVE_CONTEXT_NAMES))
def test_no_associations_error_context_uses_live_type_names(table):
    corpus = json.loads((SPEC_DIR / "corpus" / f"{table}.json").read_text())
    parent = next(r["id"] for r in corpus if not r.get(CUSTOM_TABLE))
    name = LIVE_CONTEXT_NAMES[table]
    outbound = _batch_read(table, CUSTOM_TYPE_ID, parent).json()
    assert outbound["errors"] == [_no_associations(CUSTOM_TABLE, name, parent)]
    inbound = _batch_read(CUSTOM_TYPE_ID, table, "5002").json()  # 5002 has no links
    assert inbound["errors"] == [_no_associations(name, CUSTOM_TABLE, "5002")]
