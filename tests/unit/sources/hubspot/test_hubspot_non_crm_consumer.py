"""Exercise each snapshot through the batch reader using source and generated connectors."""

import json
from pathlib import Path
from unittest.mock import Mock, patch

import pytest
from pyspark.sql.datasource import InputPartition
from pyspark.sql.types import _make_type_verifier

from databricks.labs.community_connector.sources.hubspot import hubspot as source_module
from databricks.labs.community_connector.sources.hubspot.hubspot_non_crm import HubspotNonCrm
from databricks.labs.community_connector.sparkpds.lakeflow_datasource import LakeflowBatchReader
from tests.unit.sources.hubspot.test_hubspot_custom_objects import _connector_class


@pytest.fixture(autouse=True)
def empty_custom_schema_discovery():
    """Table routing performs one contained custom-schema discovery."""
    discovery = Mock(status_code=200, json=lambda: {"results": []})

    def get(url, **_kwargs):
        assert url.endswith("/crm-object-schemas/2026-09/schemas"), url
        return discovery

    with patch("requests.get", side_effect=get):
        yield


TABLES = (
    "owners", "pipelines", "forms", "contact_lists",
    "contact_list_memberships", "form_submissions",
)


def test_resource_options_are_available_through_managed_ingestion():
    spec = Path(source_module.__file__).with_name("connector_spec.yaml").read_text()
    for option in (
        "legacy_list_id_required", "membership_processing_max_polls",
        "membership_processing_poll_seconds", "calls_deletes",
        "meetings_sync_mode", "custom_object_deletes",
    ):
        assert option in spec


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("table", TABLES)
def test_snapshot_consumer_nested_rows_and_empty_rescan(generated, table):
    corpus = Path(source_module.__file__).parents[2] / "source_simulator/specs/hubspot/corpus"
    fixtures = {name: json.loads((corpus / f"{name}.json").read_text()) for name in TABLES}
    empty = False

    def response_for(url, **_kwargs):
        if url.endswith("/contacts/v1/lists"):
            rows = [] if empty else [
                {"listId": row["listId"]} for row in fixtures["contact_lists"]
            ]
            return Mock(status_code=200, json=lambda: {"lists": rows, "has-more": False})
        if url.endswith("/crm/lists/2026-09/idmapping"):
            pairs = [] if empty else [
                {"listId": row["listId"], "legacyListId": row["listId"]}
                for row in fixtures["contact_lists"]
            ]
            return Mock(status_code=200, json=lambda: {
                "legacyListIdsToIdsMapping": pairs, "missingLegacyListIds": [],
            })
        if "/memberships" in url:
            name = "contact_list_memberships"
        elif "/submissions/forms/" in url:
            name = "form_submissions"
        elif "/pipelines/" in url:
            name = "pipelines"
        elif "/owners/" in url:
            name = "owners"
        elif "/lists/" in url:
            name = "contact_lists"
        else:
            assert url.endswith("/marketing/v3/forms"), url
            name = "forms"
        key = "lists" if name == "contact_lists" else "results"
        payload = {key: [] if empty else fixtures[name]}
        if name == "contact_lists":
            payload.update({"hasMore": False, "offset": 0, "total": len(payload[key])})
        return Mock(status_code=200, json=lambda: payload)

    conn = _connector_class(generated)({"access_token": "offline"})
    conn._non_crm._sleep = lambda _: None
    conn._non_crm._sleep = lambda _: None
    options = {"tableName": table, "pipeline_object_types": "0-3"}
    schema = conn.get_table_schema(table, options)
    metadata = conn.read_table_metadata(table, options)
    assert metadata["ingestion_type"] == "snapshot"
    assert metadata["cursor_field"] is None
    # The framework reader converts connector dictionaries to Spark tuples.
    reader = LakeflowBatchReader(options, schema, conn)
    with patch("requests.get", side_effect=response_for), patch("requests.post", side_effect=response_for):
        rows = list(reader.read(InputPartition(None)))
        assert len(rows) == 1
        _make_type_verifier(schema)(rows[0])
        payload = json.loads(rows[0][schema.fieldNames().index("payload")])
        assert all(payload[key] == value for key, value in fixtures[table][0].items())
        for key in metadata["primary_keys"]:
            assert rows[0][schema.fieldNames().index(key)] is not None
        if table == "contact_lists":
            assert rows[0][schema.fieldNames().index("legacyListId")] == fixtures[table][0]["listId"]
        empty = True
        assert list(reader.read(InputPartition(None))) == []


@pytest.mark.parametrize("generated", [False, True])
def test_membership_batch_reader_lazily_drains_every_page(generated):
    list_row = {
        "listId": "list-1", "objectTypeId": "0-1", "processingType": "MANUAL",
        "processingStatus": "COMPLETE",
    }
    membership_calls = 0

    def post(url, **_kwargs):
        assert url.endswith("/crm/lists/2026-09/search")
        return Mock(status_code=200, json=lambda: {
            "lists": [list_row], "hasMore": False, "offset": 0, "total": 1,
        })

    def get(url, **kwargs):
        nonlocal membership_calls
        assert url.endswith("/crm/lists/2026-09/list-1/memberships")
        membership_calls += 1
        start = (membership_calls - 1) * 100
        count = 100 if membership_calls < 3 else 5
        payload = {"results": [
            {"recordId": str(index)} for index in range(start, start + count)
        ]}
        if membership_calls < 3:
            payload["paging"] = {"next": {"after": f"page-{membership_calls}"}}
        if membership_calls > 1:
            assert kwargs["params"]["after"] == f"page-{membership_calls - 1}"
        return Mock(status_code=200, json=lambda: payload)

    options = {
        "tableName": "contact_list_memberships", "max_records_per_batch": "1",
    }
    conn = _connector_class(generated)({"access_token": "offline"})
    conn._non_crm._sleep = lambda _: None
    schema = conn.get_table_schema("contact_list_memberships", options)
    reader = LakeflowBatchReader(options, schema, conn)
    with patch("requests.get", side_effect=get), patch("requests.post", side_effect=post):
        rows = reader.read(InputPartition(None))
        assert membership_calls == 0
        first = next(rows)
        assert first.listId == "list-1" and first.recordId == "0"
        assert membership_calls == 1
        assert 1 + sum(1 for _ in rows) == 205
        assert membership_calls == 3


@pytest.mark.parametrize("generated", [False, True])
def test_membership_snapshot_has_one_shared_page_budget(generated):
    options = {"tableName": "contact_list_memberships"}
    conn = _connector_class(generated)({"access_token": "offline"})
    conn._non_crm._sleep = lambda _: None
    inventory_calls = 0
    membership_calls = 0

    def post(_url, **_kwargs):
        nonlocal inventory_calls
        inventory_calls += 1
        return Mock(status_code=200, json=lambda: {
            "lists": [{
                "listId": str(inventory_calls), "objectTypeId": "0-1",
                "processingType": "MANUAL", "processingStatus": "COMPLETE",
            }],
            "hasMore": True,
            "offset": inventory_calls,
            "total": 100,
        })

    def get(_url, **_kwargs):
        nonlocal membership_calls
        membership_calls += 1
        return Mock(status_code=200, json=lambda: {
            "results": [{"recordId": str(membership_calls)}],
            "paging": {"next": {"after": f"member-{membership_calls}"}},
        })

    schema = conn.get_table_schema("contact_list_memberships", options)
    reader = LakeflowBatchReader(options, schema, conn)
    with patch.object(conn._non_crm, "_MAX_PAGES", 2), patch(
        "requests.get", side_effect=get
    ), patch("requests.post", side_effect=post):
        with pytest.raises(RuntimeError, match="page limit"):
            list(reader.read(InputPartition(None)))
    assert inventory_calls + membership_calls == 2


@pytest.mark.parametrize("generated", [False, True])
def test_non_crm_page_state_evicts_old_cursor_hashes(generated):
    conn = _connector_class(generated)({"access_token": "offline"})
    read = conn._non_crm
    assert read._CURSOR_HISTORY == 64
    read._CURSOR_HISTORY = 2
    state = read._page_state()
    calls = 0

    def get(_url, **_kwargs):
        nonlocal calls
        calls += 1
        payload = {"results": [{"id": str(calls)}]}
        if calls < 4:
            payload["paging"] = {"next": {"after": f"cursor-{calls}"}}
        return Mock(status_code=200, json=lambda: payload)

    with patch("requests.get", side_effect=get):
        assert len(list(read._page_batches("/bounded", state=state))) == 4
    assert state["pages"] == 4
    assert len(state["recent_hashes"]) == len(state["recent_set"]) == 2


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("separated", [False, True])
def test_membership_snapshot_deduplicates_identical_rows_across_pages(
    generated, separated
):
    list_row = {
        "listId": "list-1", "objectTypeId": "0-1", "processingType": "MANUAL",
        "processingStatus": "COMPLETE",
    }
    membership_calls = 0

    def post(_url, **_kwargs):
        return Mock(status_code=200, json=lambda: {
            "lists": [list_row], "hasMore": False, "offset": 0, "total": 1,
        })

    def get(_url, **_kwargs):
        nonlocal membership_calls
        membership_calls += 1
        record_id = "other" if separated and membership_calls == 2 else "same"
        payload = {"results": [{"recordId": record_id}]}
        final_call = 3 if separated else 2
        if membership_calls < final_call:
            payload["paging"] = {
                "next": {"after": f"next-{membership_calls}"}
            }
        return Mock(status_code=200, json=lambda: payload)

    options = {"tableName": "contact_list_memberships"}
    conn = _connector_class(generated)({"access_token": "offline"})
    schema = conn.get_table_schema("contact_list_memberships", options)
    reader = LakeflowBatchReader(options, schema, conn)
    with patch("requests.get", side_effect=get), patch("requests.post", side_effect=post):
        rows = list(reader.read(InputPartition(None)))
    assert {row.recordId for row in rows} == ({"same", "other"} if separated else {"same"})


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize(
    "boundary", ["same_page", "adjacent_pages", "separated_pages"]
)
def test_membership_snapshot_deduplicates_identical_list_parent(generated, boundary):
    list_row = {
        "listId": "list-1", "objectTypeId": "0-1", "processingType": "MANUAL",
        "processingStatus": "COMPLETE",
    }
    inventory_calls = 0

    def post(_url, **_kwargs):
        nonlocal inventory_calls
        inventory_calls += 1
        if boundary == "same_page":
            payload = {
                "lists": [list_row, list_row], "hasMore": False,
                "offset": 0, "total": 1,
            }
        elif inventory_calls == 1:
            payload = {
                "lists": [list_row],
                "hasMore": True,
                "offset": 1,
                "total": 2 if boundary == "separated_pages" else 1,
            }
        elif boundary == "separated_pages" and inventory_calls == 2:
            payload = {
                "lists": [{**list_row, "listId": "list-2"}],
                "hasMore": True,
                "offset": 2,
                "total": 2,
            }
        else:
            payload = {
                "lists": [list_row], "hasMore": False,
                "offset": inventory_calls,
                "total": 2 if boundary == "separated_pages" else 1,
            }
        return Mock(status_code=200, json=lambda: payload)

    def get(_url, **_kwargs):
        return Mock(status_code=200, json=lambda: {
            "results": [{"recordId": "same"}],
        })

    options = {"tableName": "contact_list_memberships"}
    conn = _connector_class(generated)({"access_token": "offline"})
    schema = conn.get_table_schema("contact_list_memberships", options)
    reader = LakeflowBatchReader(options, schema, conn)
    with patch("requests.get", side_effect=get), patch(
        "requests.post", side_effect=post
    ):
        rows = list(reader.read(InputPartition(None)))
    expected = {"list-1", "list-2"} if boundary == "separated_pages" else {"list-1"}
    assert {row.listId for row in rows} == expected


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("boundary", ["same_page", "adjacent_pages"])
def test_membership_snapshot_rejects_conflicting_list_parent(generated, boundary):
    first = {
        "listId": "list-1", "objectTypeId": "0-1", "processingType": "MANUAL",
        "processingStatus": "COMPLETE", "name": "before",
    }
    second = {**first, "name": "after"}
    pages = (
        [[first, second]] if boundary == "same_page" else [[first], [second]]
    )

    def post(_url, **_kwargs):
        rows = pages.pop(0)
        return Mock(status_code=200, json=lambda: {
            "lists": rows, "hasMore": bool(pages),
            "offset": 2 - len(pages), "total": 1,
        })

    options = {"tableName": "contact_list_memberships"}
    conn = _connector_class(generated)({"access_token": "offline"})
    schema = conn.get_table_schema("contact_list_memberships", options)
    reader = LakeflowBatchReader(options, schema, conn)
    with patch("requests.post", side_effect=post), patch(
        "requests.get", return_value=Mock(status_code=200, json=lambda: {"results": []})
    ):
        with pytest.raises(RuntimeError, match="Conflicting duplicate HubSpot list"):
            list(reader.read(InputPartition(None)))


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("boundary", ["same_page", "adjacent_pages"])
def test_membership_snapshot_rejects_conflicting_membership(generated, boundary):
    list_row = {
        "listId": "list-1", "objectTypeId": "0-1", "processingType": "MANUAL",
        "processingStatus": "COMPLETE",
    }
    first = {"recordId": "same", "membershipTimestamp": "before"}
    second = {"recordId": "same", "membershipTimestamp": "after"}
    pages = (
        [[first, second]] if boundary == "same_page" else [[first], [second]]
    )

    def post(_url, **_kwargs):
        return Mock(status_code=200, json=lambda: {
            "lists": [list_row], "hasMore": False, "offset": 0, "total": 1,
        })

    def get(_url, **_kwargs):
        rows = pages.pop(0)
        payload = {"results": rows}
        if pages:
            payload["paging"] = {"next": {"after": "next"}}
        return Mock(status_code=200, json=lambda: payload)

    options = {"tableName": "contact_list_memberships"}
    conn = _connector_class(generated)({"access_token": "offline"})
    schema = conn.get_table_schema("contact_list_memberships", options)
    reader = LakeflowBatchReader(options, schema, conn)
    with patch("requests.get", side_effect=get), patch("requests.post", side_effect=post):
        with pytest.raises(RuntimeError, match="Conflicting duplicate HubSpot non-CRM"):
            list(reader.read(InputPartition(None)))


@pytest.mark.parametrize("generated", [False, True])
def test_legacy_list_mapping_posts_in_batches_of_ten_thousand(generated):
    """10,001 legacy IDs map in two idmapping POSTs: 10,000 then 1."""
    legacy_ids = [str(100_000 + index) for index in range(10_001)]
    current = {"listId": "7856", "objectTypeId": "0-1", "processingType": "MANUAL",
               "processingStatus": "COMPLETE", "name": "Synthetic"}
    batches = []

    def get(url, params=None, **_kwargs):
        if url.endswith("/crm-object-schemas/2026-09/schemas"):
            return Mock(status_code=200, json=lambda: {"results": []})
        assert url.endswith("/contacts/v1/lists"), url
        start, count = int(params.get("offset", 0)), int(params["count"])
        page = [{"listId": value} for value in legacy_ids[start:start + count]]
        more = start + count < len(legacy_ids)
        payload = {"lists": page, "has-more": more, **({"offset": start + count} if more else {})}
        return Mock(status_code=200, json=lambda: payload)

    def post(url, **kwargs):
        if url.endswith("/crm/lists/2026-09/idmapping"):
            requested = list(kwargs["json"])
            batches.append(requested)
            pairs = [{"listId": "7856", "legacyListId": value}
                     for value in requested if value == legacy_ids[-1]]
            payload = {"legacyListIdsToIdsMapping": pairs,
                       "missingLegacyListIds": [v for v in requested if v != legacy_ids[-1]]}
            return Mock(status_code=200, json=lambda: payload)
        assert url.endswith("/crm/lists/2026-09/search"), url
        return Mock(status_code=200, json=lambda: {
            "lists": [current], "hasMore": False, "offset": 1, "total": 1})

    conn = _connector_class(generated)({"access_token": "offline"})
    conn._http._sleep = lambda _: None
    conn._non_crm._http._sleep = lambda _: None
    with patch("requests.get", side_effect=get), patch("requests.post", side_effect=post):
        records, _ = conn.read_table("contact_lists", {}, {"legacy_list_id_required": "true"})
        rows = list(records)

    assert [len(batch) for batch in batches] == [10_000, 1]
    assert [value for batch in batches for value in batch] == legacy_ids
    assert [(row["listId"], row["legacyListId"]) for row in rows] == [("7856", legacy_ids[-1])]


@pytest.mark.parametrize("table", TABLES)
def test_readme_documents_every_resource_column_and_type(table):
    """README "Resource table columns" must match the connector schema exactly."""
    readme = Path(source_module.__file__).with_name("README.md").read_text()
    section = readme.split(f"##### `{table}`\n", 1)[1].split("\n#", 1)[0]
    documented = [
        tuple(cell.strip().strip("`") for cell in line.split("|")[1:3])
        for line in section.splitlines() if line.startswith("| `")
    ]
    schema = HubspotNonCrm._build_table_schema(table)
    assert documented == [(f.name, f.dataType.simpleString()) for f in schema.fields]
