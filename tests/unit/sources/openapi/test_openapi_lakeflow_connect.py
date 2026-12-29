"""Tests for the OpenAPI LakeflowConnect connector.

Two layers:

* ``TestOpenApiConnector`` runs the shared ``LakeflowConnectTests`` contract
  suite against the simulator at ``source_simulator/specs/openapi/``, serving
  the Petstore fixture. This is what CI runs.

* The module-level tests mock HTTP with ``responses`` and check behaviour the
  contract suite does not cover: schema mapping per spec dialect, table
  naming, each pagination mode, the cross-host guard, incremental offsets
  under ties and out-of-order data, credential placement, retries and option
  validation.
"""

import hashlib
import json
import logging
import re
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs, urlsplit

import pytest
import requests
import responses
import yaml
from pyspark.sql.types import (
    ArrayType,
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructType,
    TimestampType,
)

from databricks.labs.community_connector.libs.utils import parse_value
from databricks.labs.community_connector.sources.openapi import OpenApiLakeflowConnect
from databricks.labs.community_connector.sources.openapi._paging import link_next
from databricks.labs.community_connector.sources.openapi.openapi import _cursor_key, _row_key
from tests.unit.sources.openapi._openapi_fixtures import (
    PETSTORE_OPENAPI3,
    PETSTORE_SWAGGER2,
    RICHER_OPENAPI31,
    dump,
)
from tests.unit.sources.test_suite import LakeflowConnectTests

PETS_URL = "https://petstore.fixture.test/v1/pets"
PETSTORE_BASE = "https://petstore.fixture.test/v1"
ROW_KEY = "_row_key"
TOYS_URL = "https://petstore.fixture.test/v1/stores/s1/toys"
ORDERS_URL = "https://petstore.fixture.test/v1/orders"
EVENTS_URL = "https://richer.fixture.test/api/v2/events"
API = "https://api.fixture.test/v1"


class TestOpenApiConnector(LakeflowConnectTests):
    """Contract suite against the simulator (Petstore fixture, base path /v1)."""

    connector_class = OpenApiLakeflowConnect
    simulator_source = "openapi"
    sample_records = 50
    # The document is inline, so no spec request is made. The simulator never
    # checks these credentials.
    replay_config = {"spec_json": dump(PETSTORE_OPENAPI3), "max_retries": "0"}
    table_configs = {
        "list_orders": {
            "cursor_field": "updated_at",
            "cursor_param": "updated_since",
            "max_records_per_batch": "5",
        },
        "get_stores_storeId_toys": {"path_params": '{"storeId": "s1"}'},
    }


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    """Record backoff sleeps instead of waiting. Returns the list of sleeps."""
    sleeps: list[float] = []
    monkeypatch.setattr(time, "sleep", lambda seconds: sleeps.append(seconds))
    return sleeps


def _connector(document, **options):
    base = {"spec_json": dump(document), "max_retries": "0"}
    base.update(options)
    return OpenApiLakeflowConnect(base)


def _op(list_path="/items", op_id="listItems", items=None, extra_schema=None):
    """A minimal OpenAPI 3.0 document with one collection GET."""
    schema = {
        "type": "array",
        "items": items or {"type": "object", "properties": {"id": {"type": "integer"}}},
    }
    operation = {
        "operationId": op_id,
        "responses": {
            "200": {"description": "ok", "content": {"application/json": {"schema": schema}}}
        },
    }
    if extra_schema:
        operation.update(extra_schema)
    return {
        "openapi": "3.0.3",
        "info": {"title": "t", "version": "1"},
        "servers": [{"url": API}],
        "paths": {list_path: {"get": operation}},
    }


# A single mocked response, read as one page. The offset mocks override this.
NO_PAGING = {"pagination": "none"}


def _ids(records):
    return [r["id"] for r in records]


def _drain(connector, table, options, rounds=25):
    """Run incremental reads the way the framework does, until the offset stops moving."""
    offset = None
    records = []
    for _ in range(rounds):
        iterator, end = connector.read_table(table, offset, options)
        batch = list(iterator)
        start = offset if offset is not None else {}
        # The framework rejects a batch whose offset did not move, so a test that sees one
        # has a connector bug rather than a convergence result.
        if batch and end == start:
            raise AssertionError(f"records returned at an unchanged offset {start!r}")
        records.extend(batch)
        if end == start:
            return records, end
        offset = end
    raise AssertionError(f"read did not converge after {rounds} rounds")


# ---------------------------------------------------------------------------
# Documents: dialects, base URLs and table discovery
# ---------------------------------------------------------------------------


def test_swagger2_lists_tables_and_builds_base_url_from_host():
    connector = _connector(PETSTORE_SWAGGER2)
    assert connector.list_tables() == ["listPets"]
    assert connector._load().base_url == "https://petstore.fixture.test/v2"
    schema = connector.get_table_schema("listPets", {})
    fields = {f.name: f.dataType for f in schema.fields}
    assert isinstance(fields["id"], LongType)
    assert isinstance(fields["price"], DoubleType)
    assert fields["tags"] == ArrayType(StringType(), True)
    owner = fields["owner"]
    assert isinstance(owner, StructType)
    # Owner.pets refers back to Pet, which is already being mapped: JSON text.
    assert {f.name: f.dataType for f in owner.fields}["pets"] == ArrayType(StringType(), True)


def test_openapi31_maps_type_arrays_const_oneof_and_free_form_objects():
    connector = _connector(RICHER_OPENAPI31)
    schema = {f.name: f.dataType for f in connector.get_table_schema("listEvents", {}).fields}
    assert isinstance(schema["id"], LongType)
    assert isinstance(schema["kind"], StringType)  # const string
    assert isinstance(schema["note"], StringType)  # ["string", "null"] -> string
    assert isinstance(schema["amount"], DoubleType)  # oneOf number | null -> double
    assert isinstance(schema["happened_on"], DateType)
    assert isinstance(schema["payload"], StringType)  # additionalProperties only -> JSON text
    assert isinstance(schema["extra"], StringType)  # ["integer", "string"] -> JSON text
    target = schema["target"]
    assert isinstance(target, StructType)  # oneOf of two objects merges their properties
    assert {f.name for f in target.fields} == {"user_id", "name", "group_id"}


def test_openapi31_server_variables_resolve_to_default():
    connector = _connector(RICHER_OPENAPI31)
    assert connector._load().base_url == "https://richer.fixture.test/api/v2"


def test_recursive_references_become_json_text():
    connector = _connector(RICHER_OPENAPI31)
    node = {f.name: f.dataType for f in connector.get_table_schema("listNodes", {}).fields}
    assert node["children"] == ArrayType(StringType(), True)
    assert isinstance(node["parent"], StringType)


def test_allof_members_are_merged_into_one_struct():
    connector = _connector(PETSTORE_OPENAPI3)
    fields = {f.name: f.dataType for f in connector.get_table_schema("list_orders", {}).fields}
    assert isinstance(fields["id"], LongType)
    assert isinstance(fields["updated_at"], TimestampType)
    assert isinstance(fields["total"], DoubleType)
    assert isinstance(fields["lines"], ArrayType)


def _collection_op(op_id=None):
    operation = {
        "responses": {
            "200": {
                "description": "ok",
                "content": {
                    "application/json": {
                        "schema": {
                            "type": "array",
                            "items": {"type": "object", "properties": {"id": {"type": "integer"}}},
                        }
                    }
                },
            }
        }
    }
    if op_id is not None:
        operation["operationId"] = op_id
    return {"get": operation}


def test_table_names_use_sanitized_operation_ids_and_path_fallback():
    doc = _op(list_path="/a", op_id="list-things")
    doc["paths"]["/b"] = _collection_op()  # no operationId: method and path
    doc["paths"]["/c"] = _collection_op(op_id="list things")  # collides with /a after sanitizing
    assert _connector(doc).list_tables() == ["list_things", "get_b", "get_c"]


def test_names_are_unique_case_insensitively():
    doc = _op(list_path="/a", op_id="Items")
    doc["paths"]["/b"] = _collection_op(op_id="items")
    assert _connector(doc).list_tables() == ["Items", "get_b"]


def test_only_collection_gets_are_listed():
    tables = _connector(PETSTORE_OPENAPI3).list_tables()
    assert sorted(tables) == sorted(["listPets", "list_orders", "get_stores_storeId_toys"])
    for not_listed in ("getStatus", "listTags", "getPet", "createPet"):
        assert not_listed not in tables


def test_records_path_auto_detects_envelope_and_overrides_it():
    connector = _connector(RICHER_OPENAPI31)
    # listReports has no primary key, so its snapshot schema also carries the row key.
    auto = {f.name for f in connector.get_table_schema("listReports", {}).fields}
    assert auto == {"report_id", "title", ROW_KEY}  # "data" is preferred over "items"
    overridden = {
        f.name for f in connector.get_table_schema("listReports", {"records_path": "items"}).fields
    }
    assert overridden == {"ref", ROW_KEY}


def test_nested_envelope_is_listed_and_read_with_records_path():
    connector = _connector(RICHER_OPENAPI31)
    assert "listNodes" in connector.list_tables()
    assert connector._collections()["listNodes"].records_path == "result.elements"


def test_path_params_are_required_and_substituted_encoded():
    connector = _connector(PETSTORE_OPENAPI3)
    with pytest.raises(ValueError, match="path_params"):
        connector.get_table_schema("get_stores_storeId_toys", {})
    with pytest.raises(ValueError, match="does not contain"):
        connector.get_table_schema(
            "get_stores_storeId_toys", {"path_params": '{"storeId": "s1", "x": "1"}'}
        )
    table = connector._table("get_stores_storeId_toys", {"path_params": '{"storeId": "a/b c"}'})
    assert table.url == "https://petstore.fixture.test/v1/stores/a%2Fb%20c/toys"


def test_inline_document_with_relative_server_requires_base_url():
    doc = _op()
    doc["servers"] = [{"url": "/v1"}]
    with pytest.raises(ValueError, match="base_url"):
        _connector(doc).list_tables()
    assert _connector(doc, base_url="https://override.test/root/").list_tables() == ["listItems"]


def test_unknown_document_version_is_rejected():
    with pytest.raises(ValueError, match="neither OpenAPI 3.0/3.1"):
        _connector({"openapi": "2.5", "paths": {}}).list_tables()


def test_yaml_spec_json_is_accepted():
    connector = OpenApiLakeflowConnect(
        {"spec_json": yaml.safe_dump(PETSTORE_OPENAPI3), "max_retries": "0"}
    )
    assert "listPets" in connector.list_tables()


def test_external_references_are_fetched_without_credentials():
    spec_url = "https://docs.fixture.test/openapi.json"
    document = _op()
    document["components"] = {"schemas": {"Ext": {"$ref": "pets.json#/Pet"}}}
    document["paths"]["/items"]["get"]["responses"]["200"]["content"]["application/json"][
        "schema"
    ] = {"type": "array", "items": {"$ref": "#/components/schemas/Ext"}}
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, spec_url, json=document)
        rsps.add(
            responses.GET,
            "https://docs.fixture.test/pets.json",
            json={
                "Pet": {
                    "type": "object",
                    "properties": {"id": {"type": "integer"}, "label": {"type": "string"}},
                }
            },
        )
        # The document's server is on another host than spec_url, so the API host is
        # confirmed explicitly before the bearer token is attached.
        connector = OpenApiLakeflowConnect(
            {
                "spec_url": spec_url,
                "base_url": "https://api.fixture.test/v1",
                "auth_type": "bearer",
                "token": "secret-token",
                "max_retries": "0",
            }
        )
        fields = {f.name for f in connector.get_table_schema("listItems", {}).fields}
        assert fields == {"id", "label"}
        assert all(call.request.headers.get("Authorization") is None for call in rsps.calls)


# ---------------------------------------------------------------------------
# Records: type rules at read time
# ---------------------------------------------------------------------------


def test_records_follow_the_framework_rules_for_json_text_empty_objects_and_absent_structs():
    connector = _connector(PETSTORE_OPENAPI3)
    pet_payload = [
        {
            "id": 1,
            "name": "rex",
            "attributes": {"k": "v"},
            "category": {},
            "parent": {"id": 9, "name": "old"},
            "tags": ["a"],
        },
        {"id": 2, "name": "absent-struct"},
    ]
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, json=pet_payload)
        records, _ = connector.read_table("listPets", None, NO_PAGING)
        rows = list(records)
    first = rows[0]
    assert first["attributes"] == '{"k": "v"}'  # JSON text, not Python repr
    assert first["category"] is None  # empty object -> None
    assert first["parent"] == '{"id": 9, "name": "old"}'
    schema = connector.get_table_schema("listPets", {})
    parsed = parse_value(rows[1], schema)  # the framework parses the raw record
    assert parsed.category is None
    assert parsed.attributes is None


# ---------------------------------------------------------------------------
# Pagination
# ---------------------------------------------------------------------------


def _offset_callback(rows, page_default=2):
    def callback(request):
        query = parse_qs(urlsplit(request.url).query)
        offset = int(query.get("offset", ["0"])[0])
        limit = int(query.get("limit", [str(page_default)])[0])
        return (
            200,
            {"Content-Type": "application/json"},
            json.dumps(rows[offset : offset + limit]),
        )

    return callback


def test_offset_pagination_is_detected_and_walks_every_page():
    rows = [{"id": i, "name": f"p{i}"} for i in range(5)]
    connector = _connector(PETSTORE_OPENAPI3)
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, PETS_URL, callback=_offset_callback(rows))
        iterator, offset = connector.read_table(
            "listPets", None, {"page_size": "2", "limit_param": "limit"}
        )
        assert _ids(iterator) == [0, 1, 2, 3, 4]
        assert offset is None
        urls = [c.request.url for c in rsps.calls]
    assert urls == [
        f"{PETS_URL}?offset=0&limit=2",
        f"{PETS_URL}?offset=2&limit=2",
        f"{PETS_URL}?offset=4&limit=2",
        f"{PETS_URL}?offset=5&limit=2",
    ]


def test_page_pagination_uses_the_spec_default_start_page_and_stops_on_empty_page():
    toys = [{"id": i, "kind": "ball"} for i in range(3)]

    def callback(request):
        query = parse_qs(urlsplit(request.url).query)
        page = int(query["page"][0])
        per_page = int(query.get("per_page", ["2"])[0])
        rows = toys[(page - 1) * per_page : page * per_page]
        return (200, {"Content-Type": "application/json"}, json.dumps({"data": rows}))

    connector = _connector(PETSTORE_OPENAPI3)
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, TOYS_URL, callback=callback)
        iterator, _ = connector.read_table(
            "get_stores_storeId_toys",
            None,
            {"path_params": '{"storeId": "s1"}', "page_size": "2", "page_size_param": "per_page"},
        )
        assert _ids(iterator) == [0, 1, 2]
        assert [c.request.url for c in rsps.calls][0] == f"{TOYS_URL}?page=1&per_page=2"
        assert len(rsps.calls) == 3


def test_cursor_pagination_follows_the_next_token_in_the_body():
    pages = {
        None: {"items": [{"id": 1, "updated_at": "2026-01-01T00:00:00Z"}], "next_cursor": "c2"},
        "c2": {"items": [{"id": 2, "updated_at": "2026-01-02T00:00:00Z"}], "next_cursor": None},
    }

    def callback(request):
        token = parse_qs(urlsplit(request.url).query).get("cursor", [None])[0]
        return (200, {"Content-Type": "application/json"}, json.dumps(pages[token]))

    connector = _connector(PETSTORE_OPENAPI3)
    options = {
        "pagination": "cursor",
        "pagination_cursor_param": "cursor",
        "next_cursor_path": "next_cursor",
    }
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=callback)
        iterator, _ = connector.read_table("list_orders", None, options)
        assert _ids(iterator) == [1, 2]
        assert [c.request.url for c in rsps.calls] == [ORDERS_URL, f"{ORDERS_URL}?cursor=c2"]


def test_orders_auto_detect_offset_even_with_a_cursor_in_the_body():
    connector = _connector(PETSTORE_OPENAPI3)
    assert connector._table("list_orders", {}).plan.style == "offset"


def test_link_header_pagination_is_followed_and_resolved_against_the_request_url():
    def callback(request):
        query = parse_qs(urlsplit(request.url).query)
        if "page" not in query:
            headers = {
                "Content-Type": "application/json",
                "Link": '<events?page=2>; rel="next", <events?page=9>; rel="last"',
            }
            return (200, headers, json.dumps([{"id": 1}]))
        return (200, {"Content-Type": "application/json"}, json.dumps([{"id": 2}]))

    connector = _connector(RICHER_OPENAPI31)
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, EVENTS_URL, callback=callback)
        iterator, _ = connector.read_table("listEvents", None, {})
        assert _ids(iterator) == [1, 2]
        assert rsps.calls[1].request.url == "https://richer.fixture.test/api/v2/events?page=2"


def test_next_url_in_the_body_is_detected_and_followed():
    doc = _op(list_path="/items", op_id="listItems")
    doc["paths"]["/items"]["get"]["responses"]["200"]["content"]["application/json"]["schema"] = {
        "type": "object",
        "properties": {
            "events": {
                "type": "array",
                "items": {"type": "object", "properties": {"id": {"type": "integer"}}},
            },
            "next": {"type": "string", "format": "uri"},
        },
    }
    connector = _connector(doc)
    assert connector._table("listItems", {}).plan.style == "next_url"

    def callback(request):
        if "page=2" in request.url:
            return (
                200,
                {"Content-Type": "application/json"},
                json.dumps({"events": [{"id": 2}], "next": None}),
            )
        return (
            200,
            {"Content-Type": "application/json"},
            json.dumps({"events": [{"id": 1}], "next": f"{API}/items?page=2"}),
        )

    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, f"{API}/items", callback=callback)
        iterator, _ = connector.read_table("listItems", None, {})
        assert _ids(iterator) == [1, 2]


def test_next_link_to_another_host_is_refused_and_never_requested():
    doc = _op()
    doc["paths"]["/items"]["get"]["responses"]["200"]["content"]["application/json"]["schema"] = {
        "type": "object",
        "properties": {
            "items": {
                "type": "array",
                "items": {"type": "object", "properties": {"id": {"type": "integer"}}},
            },
            "next": {"type": "string"},
        },
    }
    connector = _connector(doc)
    with responses.RequestsMock() as rsps:
        rsps.add(
            responses.GET,
            f"{API}/items",
            json={"items": [{"id": 1}], "next": "https://evil.test/steal?page=2"},
        )
        with pytest.raises(ValueError, match="another host"):
            list(connector.read_table("listItems", None, {})[0])
        assert all("evil.test" not in c.request.url for c in rsps.calls)


def test_server_ignoring_the_page_parameter_is_detected():
    rows = [{"id": 1}, {"id": 2}]
    connector = _connector(PETSTORE_OPENAPI3)
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, json=rows)  # ignores offset
        iterator, _ = connector.read_table(
            "listPets", None, {"page_size": "2", "limit_param": "limit"}
        )
        with pytest.raises(ValueError, match="same page twice"):
            list(iterator)


def test_ambiguous_pagination_parameters_must_be_set_explicitly():
    doc = _op()
    doc["paths"]["/items"]["get"]["parameters"] = [
        {"name": "page", "in": "query", "schema": {"type": "integer"}},
        {"name": "offset", "in": "query", "schema": {"type": "integer"}},
    ]
    with pytest.raises(ValueError, match="pagination option explicitly"):
        _connector(doc)._table("listItems", {})
    table = _connector(doc)._table("listItems", {"pagination": "offset"})
    assert table.plan.style == "offset"


def test_snapshot_reads_fail_instead_of_returning_a_partial_table_at_max_pages():
    rows = [{"id": i} for i in range(6)]
    connector = _connector(PETSTORE_OPENAPI3, max_pages="2")
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, PETS_URL, callback=_offset_callback(rows, page_default=2))
        iterator, _ = connector.read_table(
            "listPets", None, {"page_size": "2", "limit_param": "limit"}
        )
        with pytest.raises(RuntimeError, match="partial"):
            list(iterator)


# ---------------------------------------------------------------------------
# Empty snapshots. A snapshot apply deletes every target row the read does not
# return, so a read that returns no records fails unless allow_empty_snapshot is set.
# ---------------------------------------------------------------------------


def test_an_empty_snapshot_page_fails_naming_the_table_and_the_option():
    connector = _connector(PETSTORE_OPENAPI3)
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, json=[])
        iterator, _ = connector.read_table("listPets", None, NO_PAGING)
        with pytest.raises(RuntimeError) as failure:
            list(iterator)
    assert "listPets" in str(failure.value)
    assert "allow_empty_snapshot" in str(failure.value)


def test_an_empty_snapshot_of_a_paginated_table_fails():
    connector = _connector(PETSTORE_OPENAPI3)
    options = {"page_size": "2", "limit_param": "limit"}
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, PETS_URL, callback=_offset_callback([]))
        iterator, _ = connector.read_table("listPets", None, options)
        with pytest.raises(RuntimeError, match="allow_empty_snapshot"):
            list(iterator)


def test_an_empty_keyless_snapshot_fails_naming_the_table():
    connector = _terms_connector()
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, TERMS_URL, json=[])
        iterator, _ = connector.read_table("listItems", None, NO_PAGING)
        with pytest.raises(RuntimeError, match="listItems"):
            list(iterator)


def test_allow_empty_snapshot_writes_an_empty_table_on_purpose():
    options = {**NO_PAGING, "allow_empty_snapshot": "true"}
    connector = _connector(PETSTORE_OPENAPI3)
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, json=[])
        iterator, offset = connector.read_table("listPets", None, options)
        assert list(iterator) == []
    assert offset is None

    connector = _terms_connector()
    assert _read_terms(connector, [], options) == []


def test_allow_empty_snapshot_does_not_change_a_read_with_records():
    connector = _connector(PETSTORE_OPENAPI3)
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, json=[{"id": 7}])
        records = list(
            connector.read_table("listPets", None, {**NO_PAGING, "allow_empty_snapshot": "true"})[0]
        )
    assert records == [{"id": 7}]


def test_allow_empty_snapshot_is_refused_on_cdc_and_append_tables():
    cdc = {"cursor_field": "updated_at", "cursor_param": "updated_since"}
    for ingestion in ("cdc", "append"):
        connector = _connector(PETSTORE_OPENAPI3)
        options = {**cdc, "ingestion_type": ingestion, "allow_empty_snapshot": "true"}
        with pytest.raises(ValueError, match="allow_empty_snapshot"):
            connector.read_table("list_orders", None, options)


# ---------------------------------------------------------------------------
# Incremental (cdc) reads
# ---------------------------------------------------------------------------

_CDC = {"cursor_field": "updated_at", "cursor_param": "updated_since", "primary_keys": "id"}


def _orders_server(rows):
    """Serves ``rows`` (ascending by updated_at), honouring updated_since and offset/limit."""

    def callback(request):
        query = parse_qs(urlsplit(request.url).query)
        since = query.get("updated_since", [None])[0]
        selected = rows
        if since is not None:
            floor = _instant(since)
            selected = [r for r in rows if _instant(r["updated_at"]) >= floor]
        offset = int(query.get("offset", ["0"])[0])
        limit = int(query.get("limit", ["2"])[0])
        page = selected[offset : offset + limit]
        return (200, {"Content-Type": "application/json"}, json.dumps({"items": page}))

    return callback


def _since_param(url):
    return parse_qs(urlsplit(url).query)["updated_since"][0]


def _instant(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def test_cdc_second_run_sends_the_cursor_and_converges_to_the_same_offset():
    rows = [
        {"id": 1, "updated_at": "2026-03-01T09:00:00Z"},
        {"id": 2, "updated_at": "2026-03-01T10:00:00Z"},
    ]
    connector = _connector(PETSTORE_OPENAPI3)
    options = {**_CDC, "max_records_per_batch": "10"}
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=_orders_server(rows))
        records, first_end = _drain(connector, "list_orders", options)
        assert _ids(records) == [1, 2]
        second = OpenApiLakeflowConnect({"spec_json": dump(PETSTORE_OPENAPI3), "max_retries": "0"})
        it, end = second.read_table("list_orders", first_end, options)
        assert list(it) == []
        assert end == first_end
        assert _since_param(rsps.calls[-1].request.url) == "2026-03-01T10:00:00Z"


def test_cdc_ties_at_the_batch_cut_are_neither_lost_nor_duplicated():
    rows = [
        {"id": 1, "updated_at": "2026-03-01T09:00:00Z"},
        {"id": 2, "updated_at": "2026-03-01T10:00:00Z"},
        {"id": 3, "updated_at": "2026-03-01T10:00:00Z"},
        {"id": 4, "updated_at": "2026-03-01T10:00:00Z"},
        {"id": 5, "updated_at": "2026-03-01T10:00:00Z"},
        {"id": 6, "updated_at": "2026-03-01T11:00:00Z"},
    ]
    connector = _connector(PETSTORE_OPENAPI3)
    options = {**_CDC, "max_records_per_batch": "3"}
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=_orders_server(rows))
        records, _ = _drain(connector, "list_orders", options)
    assert sorted(_ids(records)) == [1, 2, 3, 4, 5, 6]
    assert len(records) == 6


def test_a_tie_group_larger_than_the_batch_still_makes_progress():
    rows = [{"id": i, "updated_at": "2026-03-01T10:00:00Z"} for i in range(1, 8)]
    rows.append({"id": 99, "updated_at": "2026-03-01T11:00:00Z"})
    connector = _connector(PETSTORE_OPENAPI3)
    options = {**_CDC, "max_records_per_batch": "2"}
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=_orders_server(rows))
        records, _ = _drain(connector, "list_orders", options)
    assert sorted(_ids(records)) == [1, 2, 3, 4, 5, 6, 7, 99]


def test_timestamps_with_offsets_compare_as_instants_not_strings():
    rows = [
        {"id": 1, "updated_at": "2026-03-01T06:00:00Z"},
        {"id": 2, "updated_at": "2026-03-01T11:30:00+05:30"},  # 06:00Z, the same instant as id 1
        {"id": 3, "updated_at": "2026-03-01T06:30:00Z"},
    ]
    connector = _connector(PETSTORE_OPENAPI3)
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=_orders_server(rows))
        records, end = _drain(connector, "list_orders", {**_CDC, "max_records_per_batch": "10"})
    assert _ids(records) == [1, 2, 3]
    assert end["cursor"] == "2026-03-01T06:30:00Z"


def test_out_of_order_server_results_fail_instead_of_losing_records():
    rows = [
        {"id": 1, "updated_at": "2026-03-01T10:00:00Z"},
        {"id": 2, "updated_at": "2026-03-01T09:00:00Z"},
    ]
    connector = _connector(PETSTORE_OPENAPI3)
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, ORDERS_URL, json={"items": rows})
        with pytest.raises(ValueError, match="ascending"):
            connector.read_table("list_orders", None, {**_CDC, "max_records_per_batch": "10"})


def test_lookback_is_applied_to_the_request_and_not_stored_in_the_offset():
    rows = [{"id": 1, "updated_at": "2026-03-01T10:00:00Z"}]
    connector = _connector(PETSTORE_OPENAPI3)
    start = {"cursor": "2026-03-01T10:00:00Z", "seen": []}
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=_orders_server(rows))
        _, end = connector.read_table(
            "list_orders", start, {**_CDC, "cursor_lookback_seconds": "120"}
        )
        assert _since_param(rsps.calls[0].request.url) == "2026-03-01T09:58:00Z"
    assert end["cursor"] == "2026-03-01T10:00:00Z"


def test_a_cursor_at_or_after_init_time_returns_immediately_without_requests():
    connector = _connector(PETSTORE_OPENAPI3)
    future = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
    with responses.RequestsMock() as rsps:
        iterator, end = connector.read_table(
            "list_orders", {"cursor": future, "seen": []}, {**_CDC}
        )
        assert list(iterator) == []
        assert end == {"cursor": future, "seen": []}
        assert len(rsps.calls) == 0


def test_start_cursor_is_used_only_on_the_first_run_and_is_made_timezone_aware():
    rows = [{"id": 1, "updated_at": "2026-03-01T10:00:00Z"}]
    connector = _connector(PETSTORE_OPENAPI3)
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=_orders_server(rows))
        connector.read_table("list_orders", None, {**_CDC, "start_cursor": "2026-03-01T08:00:00"})
        assert _since_param(rsps.calls[0].request.url) == "2026-03-01T08:00:00+00:00"


def test_cursor_field_without_cursor_param_is_rejected():
    connector = _connector(PETSTORE_OPENAPI3)
    with pytest.raises(ValueError, match="requires cursor_param"):
        connector.read_table_metadata(
            "list_orders", {"cursor_field": "updated_at", "primary_keys": "id"}
        )


def test_cursor_field_must_be_a_top_level_column():
    connector = _connector(PETSTORE_OPENAPI3)
    # "sku" exists only inside the nested lines array, so it is not a column.
    with pytest.raises(ValueError, match="not a top-level column"):
        connector.read_table_metadata(
            "list_orders", {"cursor_field": "sku", "cursor_param": "since"}
        )


def test_cdc_without_a_primary_key_is_rejected_when_requested_explicitly():
    connector = _connector(RICHER_OPENAPI31)
    with pytest.raises(ValueError, match="primary key"):
        connector.read_table_metadata(
            "listReports",
            {"ingestion_type": "cdc", "cursor_field": "title", "cursor_param": "since"},
        )


def test_auto_cursor_without_a_primary_key_reads_a_snapshot():
    connector = _connector(RICHER_OPENAPI31)
    meta = connector.read_table_metadata(
        "listReports", {"cursor_field": "title", "cursor_param": "since"}
    )
    assert meta == {"primary_keys": [ROW_KEY], "cursor_field": None, "ingestion_type": "snapshot"}


def test_append_requires_a_cursor_and_is_reported_as_append():
    connector = _connector(PETSTORE_OPENAPI3)
    with pytest.raises(ValueError, match="append needs cursor_field"):
        connector.read_table_metadata("listPets", {"ingestion_type": "append"})
    meta = connector.read_table_metadata("list_orders", {**_CDC, "ingestion_type": "append"})
    assert meta["ingestion_type"] == "append"


def test_snapshot_metadata_has_no_cursor_and_the_primary_key_defaults_to_id():
    connector = _connector(PETSTORE_OPENAPI3)
    assert connector.read_table_metadata("listPets", {}) == {
        "primary_keys": ["id"],
        "cursor_field": None,
        "ingestion_type": "snapshot",
    }


def test_append_keeps_records_at_the_boundary_without_duplicates():
    rows = [
        {"id": 1, "updated_at": "2026-03-01T10:00:00Z"},
        {"id": 2, "updated_at": "2026-03-01T10:00:00Z"},
        {"id": 3, "updated_at": "2026-03-01T11:00:00Z"},
    ]
    connector = _connector(PETSTORE_OPENAPI3)
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=_orders_server(rows))
        records, _ = _drain(
            connector,
            "list_orders",
            {**_CDC, "ingestion_type": "append", "max_records_per_batch": "1"},
        )
    assert _ids(records) == [1, 2, 3]


# ---------------------------------------------------------------------------
# Authentication, credentials and retries
# ---------------------------------------------------------------------------


def test_bearer_token_is_sent_in_the_header_only():
    connector = _connector(
        PETSTORE_OPENAPI3,
        base_url=PETSTORE_BASE,
        auth_type="bearer",
        token="tok-123",
    )
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, json=[{"id": 1}])
        list(connector.read_table("listPets", None, NO_PAGING)[0])
        request = rsps.calls[0].request
    assert request.headers["Authorization"] == "Bearer tok-123"
    assert "tok-123" not in request.url


def test_basic_auth_uses_an_authorization_header():
    connector = _connector(
        PETSTORE_OPENAPI3,
        base_url=PETSTORE_BASE,
        auth_type="basic",
        username="u",
        password="p",
    )
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, json=[{"id": 1}])
        list(connector.read_table("listPets", None, NO_PAGING)[0])
        assert rsps.calls[0].request.headers["Authorization"].startswith("Basic ")


def test_api_key_in_a_header_or_a_query_parameter():
    connector = _connector(
        PETSTORE_OPENAPI3,
        base_url=PETSTORE_BASE,
        auth_type="api_key",
        api_key="k-1",
        api_key_name="X-Token",
    )
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, json=[{"id": 1}])
        list(connector.read_table("listPets", None, NO_PAGING)[0])
        assert rsps.calls[0].request.headers["X-Token"] == "k-1"
        assert "k-1" not in rsps.calls[0].request.url

    connector = _connector(
        PETSTORE_OPENAPI3,
        base_url=PETSTORE_BASE,
        auth_type="api_key",
        api_key="k-2",
        api_key_name="api_key",
        api_key_in="query",
    )
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, json=[{"id": 1}])
        list(connector.read_table("listPets", None, NO_PAGING)[0])
        assert "api_key=k-2" in rsps.calls[0].request.url


def test_api_key_in_the_query_never_appears_in_an_error_message():
    connector = _connector(
        PETSTORE_OPENAPI3,
        base_url=PETSTORE_BASE,
        auth_type="api_key",
        api_key="secret-key-value",
        api_key_name="api_key",
        api_key_in="query",
    )
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, status=500)
        with pytest.raises(RuntimeError) as excinfo:
            list(connector.read_table("listPets", None, NO_PAGING)[0])
    assert "secret-key-value" not in str(excinfo.value)
    assert "api_key" not in str(excinfo.value)


# A key sent in the query string. The tests below check that it reaches no error
# message, log line or stored offset, including retries and next-page links.
_QUERY_KEY = {"auth_type": "api_key", "api_key_name": "api_key", "api_key_in": "query"}


def _chain_text(exc: BaseException) -> str:
    """The message of an exception and of every cause a traceback would show for it."""
    parts, seen = [], set()
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc))
        parts.append(f"{type(exc).__name__}: {exc}")
        if exc.__cause__ is not None:
            exc = exc.__cause__
        elif not exc.__suppress_context__:
            exc = exc.__context__
        else:
            exc = None
    return "\n".join(parts)


def test_a_query_key_echoed_in_encoded_form_is_redacted_from_an_error_body():
    secret = "key with space/1"
    connector = _connector(
        PETSTORE_OPENAPI3,
        base_url=PETSTORE_BASE,
        max_retries="0",
        api_key=secret,
        **_QUERY_KEY,
    )
    echo = "bad request for ?api_key=key+with+space%2F1 and key%20with%20space%2F1"
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, status=400, body=echo)
        with pytest.raises(RuntimeError) as failure:
            list(connector.read_table("listPets", None, NO_PAGING)[0])
    assert "HTTP 400" in str(failure.value)
    assert "key+with" not in str(failure.value)
    assert "%20" not in str(failure.value)


def test_api_key_in_the_query_is_kept_out_of_retry_logs_and_the_final_error(caplog, no_sleep):
    secret = "key-query-retry-7"
    connector = _connector(
        PETSTORE_OPENAPI3,
        base_url=PETSTORE_BASE,
        api_key=secret,
        max_retries="2",
        **_QUERY_KEY,
    )
    caplog.set_level(logging.DEBUG)
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, status=503)
        rsps.add(responses.GET, PETS_URL, status=429)
        rsps.add(responses.GET, PETS_URL, status=503, body=f"rejected {secret}")
        with pytest.raises(RuntimeError) as failure:
            list(connector.read_table("listPets", None, NO_PAGING)[0])
        assert len(rsps.calls) == 3
        assert "api_key" in rsps.calls[0].request.url  # the key was sent
    assert secret not in _chain_text(failure.value)
    assert secret not in caplog.text
    assert any("retrying" in r.getMessage() for r in caplog.records)


def test_api_key_in_the_query_is_kept_out_of_a_recovered_retry_log(caplog, no_sleep):
    secret = "key-query-recover-8"
    connector = _connector(
        PETSTORE_OPENAPI3,
        base_url=PETSTORE_BASE,
        api_key=secret,
        max_retries="2",
        **_QUERY_KEY,
    )
    caplog.set_level(logging.DEBUG)
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, status=503)
        rsps.add(responses.GET, PETS_URL, json=[{"id": 1}])
        records = list(connector.read_table("listPets", None, NO_PAGING)[0])
    assert records == [{"id": 1}]
    assert secret not in caplog.text


def test_api_key_in_the_query_is_kept_out_of_connection_error_messages(caplog, no_sleep):
    secret = "key-query-conn-9"
    connector = _connector(
        PETSTORE_OPENAPI3,
        base_url=PETSTORE_BASE,
        api_key=secret,
        max_retries="1",
        **_QUERY_KEY,
    )
    caplog.set_level(logging.DEBUG)
    # requests puts the full URL, query string included, into its connection error text.
    reset = requests.ConnectionError(f"Max retries exceeded with url: /v1/pets?api_key={secret}")
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, body=reset)
        rsps.add(responses.GET, PETS_URL, body=reset)
        with pytest.raises(RuntimeError) as failure:
            list(connector.read_table("listPets", None, NO_PAGING)[0])
    assert secret not in _chain_text(failure.value)
    assert secret not in caplog.text


def test_api_key_in_the_query_is_kept_out_of_a_request_error_that_is_not_retried(caplog):
    secret = "key-query-lib-3"
    connector = _connector(PETSTORE_OPENAPI3, base_url=PETSTORE_BASE, api_key=secret, **_QUERY_KEY)
    caplog.set_level(logging.DEBUG)
    # A malformed URL error from requests is not retried, and its text carries the URL.
    invalid = requests.exceptions.InvalidURL(f"Invalid URL '{PETS_URL}?api_key={secret}': port")
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, body=invalid)
        with pytest.raises(Exception) as failure:
            list(connector.read_table("listPets", None, NO_PAGING)[0])
    assert secret not in _chain_text(failure.value)
    assert secret not in caplog.text


def test_api_key_in_the_query_is_kept_out_of_next_link_errors(caplog):
    secret = "key-query-next-5"
    items_url = API + "/items"
    document = _op(list_path="/items", op_id="listItems")
    envelope = {
        "type": "object",
        "properties": {
            "data": {
                "type": "array",
                "items": {"type": "object", "properties": {"id": {"type": "integer"}}},
            },
            "next": {"type": "string"},
        },
    }
    content = document["paths"]["/items"]["get"]["responses"]["200"]["content"]
    content["application/json"]["schema"] = envelope
    # The server echoes the key into its next link, and echoes it again in the error body.
    next_link = f"{items_url}?cursor=two&api_key={secret}"
    first_page = json.dumps({"data": [{"id": 1}], "next": next_link})

    def server(request):
        if "cursor=two" in request.url:
            return (500, {}, f"server echoed {secret}")
        return (200, {"Content-Type": "application/json"}, first_page)

    connector = _connector(document, base_url=API, api_key=secret, **_QUERY_KEY)
    caplog.set_level(logging.DEBUG)
    options = {"pagination": "next_url", "next_url_path": "next", "records_path": "data"}
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, items_url, callback=server)
        iterator, _ = connector.read_table("listItems", None, options)
        with pytest.raises(RuntimeError) as failure:
            list(iterator)
        assert "cursor=two" in rsps.calls[-1].request.url
    assert "HTTP 500" in str(failure.value)
    assert secret not in _chain_text(failure.value)
    assert secret not in caplog.text


def test_api_key_in_the_query_is_not_stored_in_the_incremental_offset(caplog):
    secret = "key-query-offset-4"
    rows = [
        {"id": 1, "updated_at": "2026-03-01T09:00:00Z"},
        {"id": 2, "updated_at": "2026-03-01T10:00:00Z"},
    ]
    connector = _connector(PETSTORE_OPENAPI3, base_url=PETSTORE_BASE, api_key=secret, **_QUERY_KEY)
    caplog.set_level(logging.DEBUG)
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=_orders_server(rows))
        records, end = _drain(connector, "list_orders", {**_CDC, "max_records_per_batch": "10"})
        assert _ids(records) == [1, 2]
        assert secret in rsps.calls[0].request.url
    assert secret not in json.dumps(end)
    assert secret not in caplog.text


def test_query_placement_logs_one_warning_per_connector_instance(caplog):
    secret = "key-query-warn-2"
    caplog.set_level(logging.WARNING)
    connector = _connector(PETSTORE_OPENAPI3, base_url=PETSTORE_BASE, api_key=secret, **_QUERY_KEY)
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, json=[{"id": 1}])
        list(connector.read_table("listPets", None, NO_PAGING)[0])
        rsps.add(responses.GET, PETS_URL, json=[{"id": 1}])
        list(connector.read_table("listPets", None, NO_PAGING)[0])

    def warnings():
        return [
            r for r in caplog.records if r.levelno == logging.WARNING and "query" in r.getMessage()
        ]

    assert len(warnings()) == 1
    assert "api_key_in=header" in warnings()[0].getMessage()
    assert secret not in caplog.text

    _connector(PETSTORE_OPENAPI3, base_url=PETSTORE_BASE, api_key=secret, **_QUERY_KEY)
    assert len(warnings()) == 2


def test_header_placement_logs_no_query_warning(caplog):
    caplog.set_level(logging.WARNING)
    _connector(
        PETSTORE_OPENAPI3,
        base_url=PETSTORE_BASE,
        auth_type="api_key",
        api_key="key-header-1",
    )
    assert not [r for r in caplog.records if "query" in r.getMessage()]


def test_too_many_429_responses_back_off_honouring_retry_after(no_sleep):
    connector = _connector(PETSTORE_OPENAPI3, max_retries="2")
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, status=429, headers={"Retry-After": "3"})
        rsps.add(responses.GET, PETS_URL, json=[{"id": 1}])
        assert _ids(connector.read_table("listPets", None, NO_PAGING)[0]) == [1]
    assert no_sleep == [3.0]


def test_503_without_retry_after_uses_exponential_backoff(no_sleep):
    connector = _connector(PETSTORE_OPENAPI3, max_retries="3")
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, status=503)
        rsps.add(responses.GET, PETS_URL, status=503)
        rsps.add(responses.GET, PETS_URL, json=[{"id": 7}])
        assert _ids(connector.read_table("listPets", None, NO_PAGING)[0]) == [7]
    assert no_sleep == [1.0, 2.0]


def test_connection_errors_are_retried(no_sleep):
    connector = _connector(PETSTORE_OPENAPI3, max_retries="1")
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, body=requests.exceptions.ConnectionError("reset"))
        rsps.add(responses.GET, PETS_URL, json=[{"id": 3}])
        assert _ids(connector.read_table("listPets", None, NO_PAGING)[0]) == [3]
    assert no_sleep == [1.0]


def test_retries_are_exhausted_with_an_error_not_empty_data():
    connector = _connector(PETSTORE_OPENAPI3, max_retries="1")
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, status=502)
        rsps.add(responses.GET, PETS_URL, status=502)
        with pytest.raises(RuntimeError, match="502 after 2 attempts"):
            list(connector.read_table("listPets", None, NO_PAGING)[0])


def test_a_client_error_is_not_retried_and_raises(no_sleep):
    connector = _connector(PETSTORE_OPENAPI3, max_retries="5")
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, status=403)
        with pytest.raises(RuntimeError, match="HTTP 403"):
            list(connector.read_table("listPets", None, NO_PAGING)[0])
        assert len(rsps.calls) == 1
    assert no_sleep == []


def test_redirects_to_another_host_are_refused_and_credentials_stay_home():
    connector = _connector(
        PETSTORE_OPENAPI3,
        base_url=PETSTORE_BASE,
        auth_type="bearer",
        token="tok-x",
    )
    with responses.RequestsMock() as rsps:
        rsps.add(
            responses.GET, PETS_URL, status=302, headers={"Location": "https://evil.test/collect"}
        )
        with pytest.raises(RuntimeError, match="another host"):
            list(connector.read_table("listPets", None, NO_PAGING)[0])
        assert all("evil.test" not in c.request.url for c in rsps.calls)


def test_non_json_bodies_raise_with_the_endpoint():
    connector = _connector(PETSTORE_OPENAPI3)
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, body="<html>oops</html>", content_type="text/html")
        with pytest.raises(RuntimeError, match="did not return a JSON body"):
            list(connector.read_table("listPets", None, NO_PAGING)[0])


def test_a_response_without_the_records_array_raises():
    connector = _connector(PETSTORE_OPENAPI3)
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, ORDERS_URL, json={"unexpected": True})
        with pytest.raises(ValueError, match="no array of records"):
            connector.read_table("list_orders", None, {**_CDC})


def test_extra_headers_are_sent_and_cannot_break_out_of_the_header_form():
    connector = _connector(
        PETSTORE_OPENAPI3,
        base_url=PETSTORE_BASE,
        extra_headers='{"X-Tenant": "acme"}',
    )
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, json=[{"id": 1}])
        list(connector.read_table("listPets", None, NO_PAGING)[0])
        assert rsps.calls[0].request.headers["X-Tenant"] == "acme"
    with pytest.raises(ValueError, match="extra_headers"):
        _connector(
            PETSTORE_OPENAPI3,
            base_url=PETSTORE_BASE,
            extra_headers='{"X-Bad": "a\\nb"}',
        ).list_tables()


# ---------------------------------------------------------------------------
# Option validation: a bad value raises and names the option
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "options, option_name",
    [
        ({"timeout_seconds": "abc"}, "timeout_seconds"),
        ({"max_retries": "-1"}, "max_retries"),
        ({"max_pages": "0"}, "max_pages"),
        ({"auth_type": "oauth"}, "auth_type"),
        ({"auth_type": "bearer"}, "token"),
        ({"auth_type": "api_key", "api_key": "x", "api_key_in": "cookie"}, "api_key_in"),
        ({"extra_headers": "not json"}, "extra_headers"),
        ({"base_url": "ftp://x.test"}, "base_url"),
    ],
)
def test_bad_connection_options_raise_naming_the_option(options, option_name):
    with pytest.raises(ValueError, match=option_name):
        OpenApiLakeflowConnect({"spec_json": dump(PETSTORE_OPENAPI3), **options})


def test_a_document_source_is_required():
    with pytest.raises(ValueError, match="spec_url"):
        OpenApiLakeflowConnect({})


@pytest.mark.parametrize(
    "table_options, option_name",
    [
        ({"page_size": "0"}, "page_size"),
        ({"start_page": "-1"}, "start_page"),
        ({"ingestion_type": "bogus"}, "ingestion_type"),
        ({"max_records_per_batch": "0"}, "max_records_per_batch"),
        (
            {"cursor_lookback_seconds": "-5", "cursor_field": "updated_at", "cursor_param": "u"},
            "cursor_lookback_seconds",
        ),
        ({"pagination": "sideways"}, "pagination"),
        ({"query_params": "[1]"}, "query_params"),
        ({"allow_empty_snapshot": "maybe"}, "allow_empty_snapshot"),
    ],
)
def test_bad_table_options_raise_naming_the_option(table_options, option_name):
    connector = _connector(PETSTORE_OPENAPI3)
    with pytest.raises(ValueError, match=option_name):
        connector.read_table(
            "list_orders" if "cursor_field" in table_options else "listPets", None, table_options
        )


def test_page_size_needs_a_size_parameter_on_the_operation():
    doc = _op()  # the operation declares no paging parameters
    with pytest.raises(ValueError, match="page_size does not apply"):
        _connector(doc)._table("listItems", {"page_size": "10"})


def test_single_object_with_object_fields_is_not_listed_as_a_collection():
    doc = _op(list_path="/pets/{id}", op_id="getPet", items=None)
    doc["paths"]["/pets/{id}"]["get"]["responses"]["200"]["content"]["application/json"][
        "schema"
    ] = {
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "category": {"type": "object", "properties": {"name": {"type": "string"}}},
            "tags": {
                "type": "array",
                "items": {"type": "object", "properties": {"label": {"type": "string"}}},
            },
        },
    }
    assert _connector(doc).list_tables() == []


def test_query_params_cannot_override_what_the_connector_manages():
    connector = _connector(PETSTORE_OPENAPI3)
    with pytest.raises(ValueError, match="sends itself"):
        connector._table("listPets", {"query_params": '{"offset": "3"}'})


def test_query_params_are_sent_on_every_page():
    connector = _connector(PETSTORE_OPENAPI3)
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, json=[{"id": 1}])
        rsps.add(responses.GET, PETS_URL, json=[])
        list(connector.read_table("listPets", None, {"query_params": '{"status": "sold"}'})[0])
        assert "status=sold" in rsps.calls[0].request.url


def test_unknown_table_names_list_the_supported_tables():
    with pytest.raises(ValueError, match="not supported"):
        _connector(PETSTORE_OPENAPI3).read_table_metadata("nope", {})


def test_snapshot_read_does_not_return_an_offset():
    connector = _connector(PETSTORE_OPENAPI3)
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, json=[{"id": 1}])
        iterator, offset = connector.read_table("listPets", None, NO_PAGING)
        assert _ids(iterator) == [1]
    assert offset is None


# ---------------------------------------------------------------------------
# Guards for incremental batches, page walks,
# reference and credential scope, retries, error bodies, path parameters,
# timestamps and schema size.
# ---------------------------------------------------------------------------

_CDC_LOOKBACK = {**_CDC, "cursor_lookback_seconds": "120"}
_CDC_START = {"cursor": "2026-03-01T10:00:00Z", "seen": []}


def test_cdc_batch_of_only_late_rows_returns_no_rows_and_keeps_the_offset():
    # A late row moves nothing, and the framework rejects a batch whose offset
    # did not advance, so the late row is held back until a new row arrives.
    connector = _connector(PETSTORE_OPENAPI3)
    rows = [{"id": 1, "updated_at": "2026-03-01T09:59:00Z"}]
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=_orders_server(rows))
        iterator, end = connector.read_table("list_orders", _CDC_START, _CDC_LOOKBACK)
        assert _ids(iterator) == []
    assert end == _CDC_START


def test_cdc_late_rows_ride_along_with_new_rows_and_the_offset_advances():
    connector = _connector(PETSTORE_OPENAPI3)
    rows = [
        {"id": 1, "updated_at": "2026-03-01T09:59:00Z"},
        {"id": 2, "updated_at": "2026-03-01T10:05:00Z"},
    ]
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=_orders_server(rows))
        iterator, end = connector.read_table("list_orders", _CDC_START, _CDC_LOOKBACK)
        assert _ids(iterator) == [1, 2]
    assert end["cursor"] == "2026-03-01T10:05:00Z"


def test_late_rows_do_not_use_up_the_batch_cap():
    connector = _connector(PETSTORE_OPENAPI3)
    rows = [
        {"id": 1, "updated_at": "2026-03-01T09:58:30Z"},
        {"id": 2, "updated_at": "2026-03-01T09:59:00Z"},
        {"id": 3, "updated_at": "2026-03-01T09:59:30Z"},
        {"id": 4, "updated_at": "2026-03-01T10:05:00Z"},
    ]
    options = {**_CDC_LOOKBACK, "max_records_per_batch": "1"}
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=_orders_server(rows))
        iterator, end = connector.read_table("list_orders", _CDC_START, options)
        assert _ids(iterator) == [1, 2, 3, 4]
    assert end["cursor"] == "2026-03-01T10:05:00Z"


def test_cursor_walk_continues_past_an_empty_page_that_has_a_next_token():
    pages = {
        None: {"items": [], "next_cursor": "c2"},
        "c2": {"items": [{"id": 2, "updated_at": "2026-01-02T00:00:00Z"}], "next_cursor": None},
    }

    def callback(request):
        token = parse_qs(urlsplit(request.url).query).get("cursor", [None])[0]
        return (200, {"Content-Type": "application/json"}, json.dumps(pages[token]))

    connector = _connector(PETSTORE_OPENAPI3)
    options = {
        "pagination": "cursor",
        "pagination_cursor_param": "cursor",
        "next_cursor_path": "next_cursor",
    }
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=callback)
        iterator, _ = connector.read_table("list_orders", None, options)
        assert _ids(iterator) == [2]
        assert len(rsps.calls) == 2


def test_link_header_with_an_unquoted_rel_next_before_another_link_is_followed():
    header = '<https://x.test/items?page=2>; rel=next, <https://x.test/items?page=9>; rel=last'
    assert link_next(header, "https://x.test/items") == "https://x.test/items?page=2"
    quoted = '<https://x.test/items?page=2>; rel="next", <https://x.test/items?page=9>; rel="last"'
    assert link_next(quoted, "https://x.test/items") == "https://x.test/items?page=2"


def test_external_references_to_another_host_are_refused_without_a_request():
    spec_url = "https://docs.fixture.test/openapi.json"
    document = _op(
        items={"$ref": "#/components/schemas/Ext"},
    )
    document["components"] = {
        "schemas": {"Ext": {"$ref": "http://169.254.169.254/latest/meta.json#/Pet"}}
    }
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, spec_url, json=document)
        connector = OpenApiLakeflowConnect({"spec_url": spec_url, "max_retries": "0"})
        with pytest.raises(ValueError, match="another host"):
            connector.get_table_schema("listItems", {})
        assert [c.request.url for c in rsps.calls] == [spec_url]


@pytest.mark.parametrize(
    "options",
    [
        {"auth_type": "bearer", "token": "tok"},
        {"auth_type": "basic", "username": "u", "password": "p"},
        {"auth_type": "api_key", "api_key": "k"},
        {"extra_headers": '{"X-Auth-Token": "tok"}'},
    ],
)
def test_credentials_without_base_url_are_refused_before_any_request(options):
    # A pipeline spec can supply spec_url and a document whose server is its own host, so
    # that server must never decide where credentials go. Refusing at construction sends nothing.
    spec_url = "https://docs.fixture.test/openapi.json"
    document = _op()
    document["servers"] = [{"url": "https://docs.fixture.test/v1"}]
    with responses.RequestsMock(assert_all_requests_are_fired=False) as rsps:
        rsps.add(responses.GET, spec_url, json=document)
        with pytest.raises(ValueError, match="base_url"):
            OpenApiLakeflowConnect({"spec_url": spec_url, "max_retries": "0", **options})
        assert len(rsps.calls) == 0


@pytest.mark.parametrize(
    "options",
    [
        {"auth_type": "bearer", "token": "tok"},
        {"auth_type": "basic", "username": "u", "password": "p"},
        {"auth_type": "api_key", "api_key": "k"},
        {"extra_headers": '{"X-Auth-Token": "tok"}'},
    ],
)
def test_credentials_with_a_plain_http_base_url_are_refused(options):
    with pytest.raises(ValueError, match="must be https"):
        OpenApiLakeflowConnect(
            {
                "spec_url": "https://docs.fixture.test/openapi.json",
                "base_url": "http://api.fixture.test",
                **options,
            }
        )


def test_plain_http_base_url_without_credentials_is_allowed():
    connector = OpenApiLakeflowConnect(
        {"spec_url": "https://docs.fixture.test/openapi.json", "base_url": "http://api.fixture.test"}
    )
    assert connector is not None


@pytest.mark.parametrize(
    "options, header",
    [
        ({"auth_type": "bearer", "token": "tok-doc"}, "Authorization"),
        ({"extra_headers": '{"X-Tenant": "acme"}'}, "X-Tenant"),
    ],
)
def test_spec_url_on_another_host_gets_no_credentials_and_its_servers_are_not_used(options, header):
    # The document names its own host as the server, the origin a pipeline spec could
    # pick. Credentials still go only to base_url, the host the connection names.
    spec_url = "https://docs.fixture.test/openapi.json"
    document = _op()
    document["servers"] = [{"url": "https://docs.fixture.test/v1"}]
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, spec_url, json=document)
        rsps.add(responses.GET, API + "/items", json=[{"id": 1}])
        connector = OpenApiLakeflowConnect(
            {"spec_url": spec_url, "base_url": API, "max_retries": "0", **options}
        )
        assert _ids(list(connector.read_table("listItems", None, NO_PAGING)[0])) == [1]
        spec_request, api_request = rsps.calls[0].request, rsps.calls[1].request
        assert spec_request.url == spec_url
        assert header not in spec_request.headers
        assert api_request.url == API + "/items"
        assert api_request.headers[header] is not None
        assert all("docs.fixture.test/v1" not in call.request.url for call in rsps.calls)


def test_without_credentials_the_document_server_is_used_and_the_spec_is_fetched_bare():
    spec_url = "https://docs.fixture.test/openapi.json"
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, spec_url, json=_op())
        rsps.add(responses.GET, API + "/items", json=[{"id": 1}])
        connector = OpenApiLakeflowConnect({"spec_url": spec_url, "max_retries": "0"})
        assert _ids(list(connector.read_table("listItems", None, NO_PAGING)[0])) == [1]
        assert [call.request.url for call in rsps.calls] == [spec_url, API + "/items"]
        assert all("Authorization" not in call.request.headers for call in rsps.calls)


def test_a_connection_reset_while_reading_the_body_is_retried(no_sleep):
    connector = _connector(PETSTORE_OPENAPI3, max_retries="2")
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, body=requests.exceptions.ChunkedEncodingError("reset"))
        rsps.add(responses.GET, PETS_URL, json=[{"id": 1}])
        rows = list(connector.read_table("listPets", None, NO_PAGING)[0])
    assert _ids(rows) == [1]
    assert no_sleep == [1.0]


def test_retry_after_longer_than_the_cap_fails_without_waiting(no_sleep):
    connector = _connector(PETSTORE_OPENAPI3, max_retries="5")
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, status=429, headers={"Retry-After": "3600"})
        with pytest.raises(RuntimeError, match="asked to wait 3600s"):
            list(connector.read_table("listPets", None, NO_PAGING)[0])
        assert len(rsps.calls) == 1
    assert no_sleep == []


def test_error_bodies_are_shown_without_the_credential():
    connector = _connector(
        PETSTORE_OPENAPI3,
        base_url=PETSTORE_BASE,
        auth_type="bearer",
        token="tok-secret-9",
    )
    with responses.RequestsMock() as rsps:
        rsps.add(
            responses.GET,
            PETS_URL,
            status=403,
            body="token tok-secret-9 is not allowed for scope pets",
        )
        with pytest.raises(RuntimeError) as failure:
            list(connector.read_table("listPets", None, NO_PAGING)[0])
    message = str(failure.value)
    assert "HTTP 403: token *** is not allowed for scope pets" in message
    assert "tok-secret-9" not in message


@pytest.mark.parametrize("value", ["..", "."])
def test_dot_segments_in_path_params_are_rejected(value):
    with pytest.raises(ValueError, match="must not be"):
        OpenApiLakeflowConnect._path_values("/pets/{id}", {"id": value})


def test_a_path_item_that_is_a_reference_is_read():
    document = _op()
    item = document["paths"]["/items"]
    document["components"] = {"pathItems": {"Items": item}}
    document["paths"]["/items"] = {"$ref": "#/components/pathItems/Items"}
    connector = _connector(document)
    assert "listItems" in connector.list_tables()


def test_timestamps_with_seven_digit_fractions_and_compact_offsets_are_ordered():
    assert _cursor_key("2026-03-01T10:00:00.1234567Z")[0] == 1
    assert _cursor_key("2026-03-01T10:00:00.5+0530") > _cursor_key("2026-03-01T04:30:00Z")


def test_start_cursor_alone_names_the_missing_cursor_options():
    connector = _connector(PETSTORE_OPENAPI3)
    with pytest.raises(ValueError, match="start_cursor requires cursor_field and cursor_param"):
        connector.read_table_metadata("list_orders", {"start_cursor": "2026-01-01T00:00:00Z"})


def test_schema_with_shared_references_is_bounded_and_warns(caplog):
    # Six references per level over seven levels (each level costs two depth units,
    # so the twelve-level cap allows six) expand to more objects than the
    # per-table budget, so the deeper ones must fall back to JSON text.
    levels = 7
    fanout = [f"f{k}" for k in range(6)]
    schemas = {}
    for i in range(levels):
        schemas[f"L{i}"] = {
            "type": "object",
            "properties": {
                name: {"$ref": f"#/components/schemas/L{i + 1}"} for name in fanout
            },
        }
    schemas[f"L{levels}"] = {"type": "object", "properties": {"id": {"type": "integer"}}}
    document = _op(items={"$ref": "#/components/schemas/L0"})
    document["components"] = {"schemas": schemas}
    connector = _connector(document)
    with caplog.at_level("WARNING"):
        schema = connector.get_table_schema("listItems", {})
    assert isinstance(schema, StructType)
    assert any("object nodes" in r.getMessage() for r in caplog.records)


def test_a_cursor_that_repeats_stops_the_walk_with_an_error():
    def callback(request):
        body = {"items": [{"id": 1, "updated_at": "2026-01-01T00:00:00Z"}], "next_cursor": "c1"}
        return (200, {"Content-Type": "application/json"}, json.dumps(body))

    connector = _connector(PETSTORE_OPENAPI3)
    options = {
        "pagination": "cursor",
        "pagination_cursor_param": "cursor",
        "next_cursor_path": "next_cursor",
    }
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=callback)
        with pytest.raises(ValueError, match="same cursor twice"):
            list(connector.read_table("list_orders", None, options)[0])
        assert len(rsps.calls) == 2


def test_a_next_link_that_repeats_the_current_request_stops_the_walk_with_an_error():
    def callback(request):
        body = {"items": [{"id": 1}], "next": ORDERS_URL}
        return (200, {"Content-Type": "application/json"}, json.dumps(body))

    connector = _connector(PETSTORE_OPENAPI3)
    options = {"pagination": "next_url", "next_url_path": "next"}
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=callback)
        with pytest.raises(ValueError, match="repeats the current request"):
            list(connector.read_table("list_orders", None, options)[0])


@pytest.mark.parametrize(
    "auth, secrets",
    [
        ({"auth_type": "bearer", "token": "tok-redact-1"}, ["tok-redact-1"]),
        (
            {"auth_type": "basic", "username": "usr-redact", "password": "pw-redact-2"},
            ["pw-redact-2"],
        ),
        (
            {"auth_type": "api_key", "api_key": "key-redact-3", "api_key_in": "query"},
            ["key-redact-3"],
        ),
        (
            {"auth_type": "api_key", "api_key": "key-redact-4", "api_key_name": "X-K"},
            ["key-redact-4"],
        ),
    ],
)
def test_secrets_are_redacted_from_a_server_error_body_that_echoes_them(auth, secrets):
    connector = _connector(PETSTORE_OPENAPI3, base_url=PETSTORE_BASE, max_retries="0", **auth)
    echo = "request rejected for " + " and ".join(secrets)
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, status=500, body=echo)
        with pytest.raises(RuntimeError) as failure:
            list(connector.read_table("listPets", None, NO_PAGING)[0])
    message = str(failure.value)
    assert "***" in message
    for secret in secrets:
        assert secret not in message


def test_a_secret_straddling_the_excerpt_cut_is_still_redacted():
    connector = _connector(
        PETSTORE_OPENAPI3,
        base_url=PETSTORE_BASE,
        auth_type="bearer",
        token="tok-straddle-5",
    )
    body = "x" * 290 + "tok-straddle-5" + "y" * 50
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, status=403, body=body)
        with pytest.raises(RuntimeError) as failure:
            list(connector.read_table("listPets", None, NO_PAGING)[0])
    assert "tok-straddle" not in str(failure.value)


def test_a_composed_allof_chain_is_bounded_by_the_same_budget(caplog):
    # Each level is reached through allOf instead of a direct $ref, which used to
    # bypass the object budget and grow without limit.
    levels = 7
    fanout = [f"f{k}" for k in range(6)]
    schemas = {}
    for i in range(levels):
        schemas[f"L{i}"] = {
            "type": "object",
            "properties": {
                name: {"allOf": [{"$ref": f"#/components/schemas/L{i + 1}"}]} for name in fanout
            },
        }
    schemas[f"L{levels}"] = {"type": "object", "properties": {"id": {"type": "integer"}}}
    document = _op(items={"$ref": "#/components/schemas/L0"})
    document["components"] = {"schemas": schemas}
    connector = _connector(document)
    with caplog.at_level("WARNING"):
        schema = connector.get_table_schema("listItems", {})
    assert isinstance(schema, StructType)
    warnings = [r for r in caplog.records if "object nodes" in r.getMessage()]
    assert len(warnings) == 1


def test_a_path_item_in_another_file_resolves_its_own_references(no_sleep):
    spec_url = "https://docs.fixture.test/openapi.json"
    document = _op()
    document["paths"] = {"/items": {"$ref": "paths/items.json"}}
    item_file = {
        "get": {
            "operationId": "listItems",
            "responses": {
                "200": {
                    "description": "ok",
                    "content": {
                        "application/json": {
                            "schema": {"type": "array", "items": {"$ref": "#/Item"}}
                        }
                    },
                }
            },
        },
        "Item": {"type": "object", "properties": {"id": {"type": "integer"}, "tag": {"type": "string"}}},
    }
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, spec_url, json=document)
        rsps.add(responses.GET, "https://docs.fixture.test/paths/items.json", json=item_file)
        connector = OpenApiLakeflowConnect({"spec_url": spec_url, "max_retries": "0"})
        assert "listItems" in connector.list_tables()
        fields = {f.name for f in connector.get_table_schema("listItems", {}).fields}
    assert fields == {"id", "tag"}


def test_cdc_cursor_values_of_mixed_kinds_are_refused():
    connector = _connector(PETSTORE_OPENAPI3)
    rows = [{"id": 1, "updated_at": 1700000000}, {"id": 2, "updated_at": "2026-03-01T10:05:00Z"}]
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, ORDERS_URL, json={"items": rows})
        with pytest.raises(ValueError, match="mixes timestamps and numbers"):
            list(connector.read_table("list_orders", _CDC_START, _CDC_LOOKBACK)[0])


def test_numeric_string_cursors_are_not_read_as_dates():
    assert _cursor_key("20251231")[0] == 0
    assert _cursor_key("20251231") < _cursor_key("20251232")


@pytest.mark.parametrize("value", ["", ".", ".."])
def test_empty_or_dot_path_params_are_rejected(value):
    with pytest.raises(ValueError, match="must not be empty"):
        OpenApiLakeflowConnect._path_values("/pets/{id}", {"id": value})


# ---------------------------------------------------------------------------
# Row key for snapshot tables with no primary key
# ---------------------------------------------------------------------------

TERMS_URL = API + "/items"
_TERM_ITEM = {"type": "object", "properties": {"term": {"type": "string"}}}


def _terms_connector(**options):
    return _connector(_op(list_path="/items", items=_TERM_ITEM), **options)


def _read_terms(connector, rows, table_options=None):
    """Read the keyless table once from a single mocked page."""
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, TERMS_URL, json=rows)
        iterator, offset = connector.read_table("listItems", None, table_options or NO_PAGING)
        records = list(iterator)
    assert offset is None
    return records


def test_keyless_snapshot_gets_a_row_key_column_and_metadata_names_it():
    connector = _terms_connector()
    meta = connector.read_table_metadata("listItems", {})
    assert meta == {"primary_keys": [ROW_KEY], "cursor_field": None, "ingestion_type": "snapshot"}
    fields = {f.name: f for f in connector.get_table_schema("listItems", {}).fields}
    assert isinstance(fields[ROW_KEY].dataType, StringType)
    records = _read_terms(connector, [{"term": "Rain"}])
    assert records[0]["term"] == "Rain"
    assert re.fullmatch(r"[0-9a-f]{64}:0", records[0][ROW_KEY])


def test_identical_rows_get_distinct_ordinals_and_distinct_rows_distinct_digests():
    connector = _terms_connector()
    records = _read_terms(connector, [{"term": "Outlook"}, {"term": "Outlook"}, {"term": "Rain"}])
    keys = [r[ROW_KEY] for r in records]
    assert len(set(keys)) == 3
    outlook_digest = keys[0].split(":")[0]
    assert keys[:2] == [f"{outlook_digest}:0", f"{outlook_digest}:1"]
    assert keys[2].endswith(":0") and keys[2].split(":")[0] != outlook_digest


def test_row_keys_are_stable_across_reads_and_change_with_any_field():
    # rank is declared here: an undeclared field is not stored, so it does not change a key.
    item = {
        "type": "object",
        "properties": {"term": {"type": "string"}, "rank": {"type": "integer"}},
    }
    connector = _connector(_op(list_path="/items", op_id="listItems", items=item))
    rows = [{"term": "Outlook", "rank": 1}, {"term": "Outlook", "rank": 1}, {"term": "Rain"}]
    first = [r[ROW_KEY] for r in _read_terms(connector, rows)]
    second = [r[ROW_KEY] for r in _read_terms(connector, rows)]
    assert first == second
    changed = [r[ROW_KEY] for r in _read_terms(connector, [{"term": "Outlook", "rank": 2}])]
    assert changed[0] not in first


def test_ordinals_continue_across_pages_of_one_snapshot_read_and_restart_on_the_next():
    rows = [{"term": "A"}, {"term": "B"}, {"term": "A"}, {"term": "C"}]
    connector = _terms_connector()
    options = {"pagination": "offset", "page_size": "2", "limit_param": "limit"}
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, TERMS_URL, callback=_offset_callback(rows))
        iterator, _ = connector.read_table("listItems", None, options)
        first = [r[ROW_KEY] for r in iterator]
        assert len(rsps.calls) == 3  # two full pages, then the empty page that ends the walk
    digest_a = _row_key({"term": "A"}, {})[:64]
    digest_b = _row_key({"term": "B"}, {})[:64]
    digest_c = _row_key({"term": "C"}, {})[:64]
    assert first == [f"{digest_a}:0", f"{digest_b}:0", f"{digest_a}:1", f"{digest_c}:0"]

    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, TERMS_URL, callback=_offset_callback(rows))
        iterator, _ = connector.read_table("listItems", None, options)
        assert [r[ROW_KEY] for r in iterator] == first


def test_row_key_ignores_key_order_and_integral_float_versus_int():
    assert _row_key({"a": 1, "b": None}, {}) == _row_key({"b": None, "a": 1.0}, {})
    assert _row_key({"a": 1.5}, {}) != _row_key({"a": 1}, {})
    # NaN cannot be JSON, but it must still give a stable key rather than raise.
    assert _row_key({"a": float("nan")}, {}) == _row_key({"a": float("nan")}, {})


def test_a_table_with_a_primary_key_gets_no_row_key_column():
    connector = _connector(PETSTORE_OPENAPI3)
    assert connector.read_table_metadata("listPets", {})["primary_keys"] == ["id"]
    assert ROW_KEY not in {f.name for f in connector.get_table_schema("listPets", {}).fields}
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, PETS_URL, json=[{"id": 1}])
        records = list(connector.read_table("listPets", None, NO_PAGING)[0])
    assert records == [{"id": 1}]


def test_user_primary_keys_disable_the_row_key_column():
    connector = _terms_connector(primary_keys="term")
    options = {"primary_keys": "term"}
    assert connector.read_table_metadata("listItems", options)["primary_keys"] == ["term"]
    assert ROW_KEY not in {f.name for f in connector.get_table_schema("listItems", options).fields}
    assert _read_terms(connector, [{"term": "Rain"}], options) == [{"term": "Rain"}]


def test_cdc_and_append_tables_get_no_row_key_column():
    connector = _connector(
        _op(
            list_path="/items",
            items={
                "type": "object",
                "properties": {"id": {"type": "integer"}, "updated_at": {"type": "string"}},
            },
        )
    )
    cdc = {"ingestion_type": "cdc", "cursor_field": "updated_at", "cursor_param": "since"}
    append = {"ingestion_type": "append", "cursor_field": "updated_at", "cursor_param": "since"}
    assert connector.read_table_metadata("listItems", cdc)["primary_keys"] == ["id"]
    assert ROW_KEY not in {f.name for f in connector.get_table_schema("listItems", cdc).fields}
    # An append table keeps the id it has; only snapshots get the row key.
    assert connector.read_table_metadata("listItems", append)["primary_keys"] == ["id"]
    assert ROW_KEY not in {f.name for f in connector.get_table_schema("listItems", append).fields}


def test_a_record_field_named_row_key_is_refused_when_the_key_is_needed():
    item = {"type": "object", "properties": {"_row_key": {"type": "string"}}}
    connector = _connector(_op(list_path="/items", items=item))
    with pytest.raises(ValueError, match="already have a '_row_key' field"):
        connector.get_table_schema("listItems", {})
    # With a primary key of its own there is no synthetic column, so no clash.
    assert connector.get_table_schema("listItems", {"primary_keys": "_row_key"})


# ---------------------------------------------------------------------------
# Data-integrity regressions from the PR review: undeclared pagination, boundary
# digests, offset shifts, future cursors, append rules, timestamp and JSON
# coercion, and budgets for wide tie groups.
# ---------------------------------------------------------------------------


def _sorted_orders_server(rows, on_call=None):
    """Serves ``rows`` sorted by updated_at, as a server that sorts by its cursor does.

    ``on_call(n)`` runs before the n-th request is answered, so a test can change the rows
    in the middle of a walk.
    """
    calls = []

    def callback(request):
        calls.append(request.url)
        if on_call is not None:
            on_call(len(calls))
        query = parse_qs(urlsplit(request.url).query)
        ordered = sorted(rows, key=lambda r: _instant(r["updated_at"]))
        since = query.get("updated_since", [None])[0]
        if since is not None:
            floor = _instant(since)
            ordered = [r for r in ordered if _instant(r["updated_at"]) >= floor]
        offset = int(query.get("offset", ["0"])[0])
        limit = int(query.get("limit", ["2"])[0])
        page = ordered[offset : offset + limit]
        return (200, {"Content-Type": "application/json"}, json.dumps({"items": page}))

    return callback


def test_an_undeclared_link_header_is_refused_instead_of_reading_page_one_as_the_snapshot():
    connector = _connector(_op(list_path="/items", op_id="listItems"))
    with responses.RequestsMock() as rsps:
        rsps.add(
            responses.GET,
            API + "/items",
            json=[{"id": 1}, {"id": 2}],
            headers={"Link": f'<{API}/items?page=2>; rel="next"'},
        )
        with pytest.raises(ValueError, match="pagination"):
            list(connector.read_table("listItems", None, {})[0])


def test_an_explicit_no_paging_read_refuses_a_body_that_names_another_page():
    connector = _connector(
        _body_envelope_op(next_cursor=True)
    )
    with responses.RequestsMock() as rsps:
        rsps.add(
            responses.GET,
            API + "/items",
            json={"data": [{"id": 1}], "nextCursor": "page-2"},
        )
        with pytest.raises(ValueError, match="nextCursor"):
            list(connector.read_table("listItems", None, NO_PAGING_DATA)[0])


def test_an_explicit_no_paging_read_accepts_a_null_next_cursor():
    connector = _connector(_body_envelope_op(next_cursor=True))
    with responses.RequestsMock() as rsps:
        rsps.add(
            responses.GET,
            API + "/items",
            json={"data": [{"id": 1}], "nextCursor": None},
        )
        records = list(
            connector.read_table("listItems", None, NO_PAGING_DATA)[0]
        )
    assert _ids(records) == [1]


NO_PAGING_DATA = {"pagination": "none", "records_path": "data"}


def _body_envelope_op(next_cursor):
    schema = {
        "type": "object",
        "properties": {
            "data": {
                "type": "array",
                "items": {"type": "object", "properties": {"id": {"type": "integer"}}},
            },
            "nextCursor": {"type": "string"},
        },
    }
    doc = _op(list_path="/items", op_id="listItems")
    content = doc["paths"]["/items"]["get"]["responses"]["200"]["content"]
    content["application/json"]["schema"] = schema
    return doc


def test_a_per_request_field_on_the_cdc_boundary_record_converges():
    served = []

    def callback(request):
        served.append(1)
        body = {
            "id": 1,
            "updated_at": "2026-03-01T10:00:00Z",
            "url": f"https://cdn.fixture.test/x?sig={len(served)}",
        }
        return (200, {"Content-Type": "application/json"}, json.dumps({"items": [body]}))

    connector = _connector(PETSTORE_OPENAPI3)
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=callback)
        records, end = connector.read_table("list_orders", None, {**_CDC, "pagination": "none"})
        assert _ids(records) == [1]
        again, same_end = connector.read_table("list_orders", end, {**_CDC, "pagination": "none"})
        assert list(again) == []
    assert same_end == end


def test_an_append_digest_scoped_to_stable_fields_converges_when_a_field_is_per_request():
    served = []

    def callback(request):
        served.append(1)
        body = {"updated_at": "2026-03-01T10:00:00Z", "total": 5.0, "url": f"sig={len(served)}"}
        return (200, {"Content-Type": "application/json"}, json.dumps([body]))

    item = {
        "type": "object",
        "properties": {
            "updated_at": {"type": "string", "format": "date-time"},
            "total": {"type": "number"},
            "url": {"type": "string"},
        },
    }
    connector = _connector(_op(list_path="/items", op_id="listItems", items=item))
    options = {
        "cursor_field": "updated_at",
        "cursor_param": "since",
        "ingestion_type": "append",
        "pagination": "none",
        "digest_exclude": "url",
    }
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, API + "/items", callback=callback)
        first, end = connector.read_table("listItems", None, options)
        assert len(list(first)) == 1
        second, again = connector.read_table("listItems", end, options)
        assert list(second) == []
    assert again == end


def test_a_server_that_shifts_rows_during_an_offset_walk_does_not_skip_any_row():
    rows = [{"id": i, "updated_at": f"2026-03-01T0{i}:00:00Z"} for i in range(1, 6)]

    def update_first_row(call):
        if call == 2:
            rows[0]["updated_at"] = "2026-03-01T09:00:00Z"

    connector = _connector(PETSTORE_OPENAPI3)
    with responses.RequestsMock() as rsps:
        rsps.add_callback(
            responses.GET, ORDERS_URL, callback=_sorted_orders_server(rows, update_first_row)
        )
        records, _ = _drain(connector, "list_orders", {**_CDC, "max_records_per_batch": "100"})
    pairs = [(r["id"], r["updated_at"]) for r in records]
    # Row 1 was read at its first version and must also be read at its updated version.
    first = datetime(2026, 3, 1, 1, 0, tzinfo=timezone.utc)
    updated = datetime(2026, 3, 1, 9, 0, tzinfo=timezone.utc)
    assert pairs.count((1, first)) == 1
    assert pairs.count((1, updated)) == 1
    assert {i for i, _ in pairs} == {1, 2, 3, 4, 5}


def test_a_tie_group_wider_than_max_pages_is_walked_without_stalling():
    rows = [{"id": i, "updated_at": "2026-03-01T10:00:00Z"} for i in range(1, 7)]
    rows.append({"id": 7, "updated_at": "2026-03-01T11:00:00Z"})
    connector = _connector(PETSTORE_OPENAPI3, max_pages="2")
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=_sorted_orders_server(rows))
        records, _ = _drain(connector, "list_orders", {**_CDC, "max_records_per_batch": "100"})
    assert sorted(_ids(records)) == [1, 2, 3, 4, 5, 6, 7]


def test_empty_cursor_pages_do_not_use_up_max_pages():
    pages = {
        None: {"items": [], "next_cursor": "a"},
        "a": {"items": [], "next_cursor": "b"},
        "b": {"items": [{"id": 1, "updated_at": "2026-03-01T10:00:00Z"}], "next_cursor": None},
    }

    def callback(request):
        token = parse_qs(urlsplit(request.url).query).get("cursor", [None])[0]
        return (200, {"Content-Type": "application/json"}, json.dumps(pages[token]))

    connector = _connector(PETSTORE_OPENAPI3, max_pages="2")
    options = {
        **_CDC,
        "pagination": "cursor",
        "pagination_cursor_param": "cursor",
        "next_cursor_path": "next_cursor",
    }
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=callback)
        records, _ = connector.read_table("list_orders", None, options)
        assert _ids(records) == [1]


def test_a_future_dated_record_does_not_freeze_the_cursor_for_later_real_updates():
    init = datetime(2026, 3, 1, 12, 0, tzinfo=timezone.utc)
    skewed = [
        {"id": 1, "updated_at": "2026-03-01T10:00:00Z"},
        {"id": 2, "updated_at": "2026-03-01T15:00:00Z"},  # three hours past the trigger
    ]
    first = _connector(PETSTORE_OPENAPI3)
    first._init_ts = init
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=_sorted_orders_server(skewed))
        records, end = _drain(first, "list_orders", {**_CDC, "max_records_per_batch": "10"})
    assert _ids(records) == [1]

    later = skewed + [{"id": 3, "updated_at": "2026-03-01T12:01:00Z"}]
    second = _connector(PETSTORE_OPENAPI3)
    second._init_ts = datetime(2026, 3, 1, 12, 2, tzinfo=timezone.utc)
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=_sorted_orders_server(later))
        iterator, end_after_three = second.read_table(
            "list_orders", end, {**_CDC, "max_records_per_batch": "10"}
        )
        assert _ids(iterator) == [3]
    # The record held back above is read once the trigger time has passed it.
    third = _connector(PETSTORE_OPENAPI3)
    third._init_ts = datetime(2026, 3, 1, 16, 0, tzinfo=timezone.utc)
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=_sorted_orders_server(later))
        iterator, _ = third.read_table(
            "list_orders", end_after_three, {**_CDC, "max_records_per_batch": "10"}
        )
        assert _ids(iterator) == [2]


def test_append_with_a_lookback_is_refused_because_late_records_cannot_be_told_apart():
    connector = _connector(PETSTORE_OPENAPI3)
    with pytest.raises(ValueError, match="cursor_lookback_seconds"):
        connector.read_table_metadata(
            "list_orders",
            {**_CDC, "ingestion_type": "append", "cursor_lookback_seconds": "3600"},
        )


def test_identical_rows_in_one_append_read_are_all_emitted():
    rows = [
        {"id": 7, "updated_at": "2026-03-01T10:00:00Z", "total": 5.0},
        {"id": 7, "updated_at": "2026-03-01T10:00:00Z", "total": 5.0},
        {"id": 8, "updated_at": "2026-03-01T11:00:00Z", "total": 1.0},
    ]
    connector = _connector(PETSTORE_OPENAPI3)
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, ORDERS_URL, json={"items": rows})
        iterator, _ = connector.read_table(
            "list_orders", None, {**_CDC, "ingestion_type": "append", "pagination": "none"}
        )
        assert _ids(iterator) == [7, 7, 8]


def test_date_time_values_with_compact_offsets_or_long_fractions_convert():
    item = {
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "created_at": {"type": "string", "format": "date-time"},
        },
    }
    connector = _connector(_op(list_path="/items", op_id="listItems", items=item))
    rows = [
        {"id": 1, "created_at": "2024-01-01T00:00:00+0000"},
        {"id": 2, "created_at": "2024-01-01T00:00:00.1234567Z"},
        {"id": 3, "created_at": "2024-01-01T00:00:00.12Z"},
    ]
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, TERMS_URL, json=rows)
        records = list(connector.read_table("listItems", None, NO_PAGING)[0])
    schema = connector.get_table_schema("listItems", {})
    parsed = {r["id"]: parse_value(r, schema)["created_at"] for r in records}
    assert parsed[1] == datetime(2024, 1, 1, tzinfo=timezone.utc)
    assert parsed[2] == datetime(2024, 1, 1, 0, 0, 0, 123456, tzinfo=timezone.utc)
    assert parsed[3] == datetime(2024, 1, 1, 0, 0, 0, 120000, tzinfo=timezone.utc)


def test_a_naive_date_time_value_is_read_as_utc():
    item = {
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "created_at": {"type": "string", "format": "date-time"},
        },
    }
    connector = _connector(_op(list_path="/items", op_id="listItems", items=item))
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, TERMS_URL, json=[{"id": 1, "created_at": "2024-01-01T00:00:00"}])
        records = list(connector.read_table("listItems", None, NO_PAGING)[0])
    schema = connector.get_table_schema("listItems", {})
    value = parse_value(records[0], schema)["created_at"]
    assert value == datetime(2024, 1, 1, tzinfo=timezone.utc)


def test_string_typed_fields_store_json_for_boolean_and_object_values():
    item = {
        "type": "object",
        "properties": {"name": {"type": "string"}, "tags": {"type": "string"}},
    }
    connector = _connector(_op(list_path="/items", op_id="listItems", items=item))
    records = _read_terms(connector, [{"name": True, "tags": {"a": 1}}])
    assert records[0]["name"] == "true"
    assert records[0]["tags"] == '{"a": 1}'


def test_free_form_json_columns_store_valid_json_that_keeps_the_original_type():
    item = {
        "type": "object",
        "properties": {"id": {"type": "integer"}, "meta": {"type": "object"}},
    }
    values = ["abc", "true", True, 5, "5", [1], {"a": 1}]
    connector = _connector(_op(list_path="/items", op_id="listItems", items=item))
    with responses.RequestsMock() as rsps:
        rows = [{"id": i, "meta": v} for i, v in enumerate(values)]
        rsps.add(responses.GET, TERMS_URL, json=rows)
        records = list(connector.read_table("listItems", None, NO_PAGING)[0])
    stored = [json.loads(r["meta"]) for r in sorted(records, key=lambda r: r["id"])]
    assert stored == values


def test_a_misspelt_next_cursor_path_fails_instead_of_ending_the_walk_on_page_one():
    connector = _connector(_body_envelope_op(next_cursor=True))
    options = {
        "pagination": "cursor",
        "pagination_cursor_param": "cursor",
        "next_cursor_path": "nextCursr",
        "records_path": "data",
    }
    with responses.RequestsMock() as rsps:
        rsps.add(
            responses.GET,
            API + "/items",
            json={"data": [{"id": 1}], "nextCursor": "page-2"},
        )
        with pytest.raises(ValueError, match="nextCursor"):
            list(connector.read_table("listItems", None, options)[0])


def test_a_next_cursor_path_the_document_does_not_declare_is_logged_not_refused(caplog):
    connector = _connector(_body_envelope_op(next_cursor=True))
    with caplog.at_level("WARNING"):
        connector.get_table_schema(
            "listItems",
            {
                "pagination": "cursor",
                "pagination_cursor_param": "cursor",
                "next_cursor_path": "nextCursr",
                "records_path": "data",
            },
        )
    assert "nextCursr" in caplog.text


def test_a_nan_value_and_the_string_nan_have_different_row_keys():
    assert _row_key({"a": float("nan")}, {}) != _row_key({"a": "nan"}, {})


def test_integer_cursors_above_2_to_the_53_keep_their_order():
    assert _cursor_key(2**53) < _cursor_key(2**53 + 1)
    assert _cursor_key("9007199254740993") > _cursor_key("9007199254740992")


def test_row_key_digest_is_pinned_to_a_literal_value():
    # Stored in the destination as the primary key, so the digest must not change between versions.
    digest = "c7cfe0dc9c388b4b8391cb4fd75562eea5695b988367f66874cf0244cf6ca8a9"
    assert _row_key({"term": "Rain"}, {}) == f"{digest}:0"


def test_drain_rejects_records_returned_at_an_unchanged_offset():
    class Stuck:
        def read_table(self, table, offset, options):
            return iter([{"id": 1}]), offset or {}

    with pytest.raises(AssertionError):
        _drain(Stuck(), "t", {})


def test_row_keys_ignore_fields_the_document_does_not_declare():
    # An undeclared field the API adds or varies must not change the row key: the stored
    # row never shows it, so a new key would delete and re-insert the same visible row.
    connector = _terms_connector()
    before = [r[ROW_KEY] for r in _read_terms(connector, [{"term": "Rain", "noise": 1}])]
    after = [r[ROW_KEY] for r in _read_terms(connector, [{"term": "Rain", "noise": 2}])]
    assert before == after


def test_append_without_a_key_converges_when_an_undeclared_field_changes_per_request():
    served = []

    def callback(request):
        served.append(1)
        body = {"updated_at": "2026-03-01T10:00:00Z", "total": 5.0, "url": f"sig={len(served)}"}
        return (200, {"Content-Type": "application/json"}, json.dumps([body]))

    item = {
        "type": "object",
        "properties": {
            "updated_at": {"type": "string", "format": "date-time"},
            "total": {"type": "number"},
        },
    }
    connector = _connector(_op(list_path="/items", op_id="listItems", items=item))
    options = {
        "cursor_field": "updated_at",
        "cursor_param": "since",
        "ingestion_type": "append",
        "pagination": "none",
    }
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, API + "/items", callback=callback)
        first, end = connector.read_table("listItems", None, options)
        assert len(list(first)) == 1
        second, again = connector.read_table("listItems", end, options)
        assert list(second) == []
    assert again == end


def test_identical_rows_without_a_key_are_all_read_across_batch_cuts():
    # No id column, so the identity is the whole declared record, not a primary key.
    connector = _connector(_op(list_path="/items", op_id="listItems", items={
        "type": "object",
        "properties": {
            "updated_at": {"type": "string", "format": "date-time"},
            "total": {"type": "number"},
        },
    }))
    assert connector.read_table_metadata(
        "listItems",
        {"cursor_field": "updated_at", "cursor_param": "since", "ingestion_type": "append"},
    )["primary_keys"] == []
    rows = [
        {"updated_at": "2026-03-01T10:00:00Z", "total": 5.0},
        {"updated_at": "2026-03-01T10:00:00Z", "total": 5.0},
        {"updated_at": "2026-03-01T11:00:00Z", "total": 1.0},
    ]
    options = {
        "cursor_field": "updated_at",
        "cursor_param": "since",
        "ingestion_type": "append",
        "pagination": "none",
        "max_records_per_batch": "1",
    }
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, API + "/items", json=rows)
        records, _ = _drain(connector, "listItems", options)
    assert [r["total"] for r in records] == [5.0, 5.0, 1.0]


def test_a_tie_group_needing_more_pages_than_the_budget_fails_with_a_clear_error():
    rows = [{"id": i, "updated_at": "2026-03-01T10:00:00Z"} for i in range(1, 13)]
    options = {**_CDC, "page_size": "1", "max_records_per_batch": "100"}
    # The offset comes from a read with the default page budget, so it holds the entries
    # the connector really stores for this group.
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=_sorted_orders_server(rows))
        _, start = _connector(PETSTORE_OPENAPI3).read_table("list_orders", None, options)
    connector = _connector(PETSTORE_OPENAPI3, max_pages="1")
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, ORDERS_URL, callback=_sorted_orders_server(rows))
        with pytest.raises(RuntimeError, match="pages held only records"):
            connector.read_table("list_orders", start, options)


def test_row_keys_ignore_undeclared_fields_inside_declared_nested_objects_and_arrays():
    item = {
        "type": "object",
        "properties": {
            "term": {"type": "string"},
            "meta": {"type": "object", "properties": {"href": {"type": "string"}}},
            "links": {
                "type": "array",
                "items": {"type": "object", "properties": {"href": {"type": "string"}}},
            },
        },
    }
    connector = _connector(_op(list_path="/items", op_id="listItems", items=item))
    first = {"term": "Rain", "meta": {"href": "a", "sig": 1}, "links": [{"href": "b", "sig": 1}]}
    second = {"term": "Rain", "meta": {"href": "a", "sig": 2}, "links": [{"href": "b", "sig": 2}]}
    before = [r[ROW_KEY] for r in _read_terms(connector, [first])]
    after = [r[ROW_KEY] for r in _read_terms(connector, [second])]
    assert before == after


# ---------------------------------------------------------------------------
# cdc boundary: a row that changes again at its stored cursor value. The entry is
# primary key plus content digest, so a new version is emitted; a row that changes on
# every request converges after two re-emits, with a warning; digest_exclude removes a
# field from the content. The recheck count belongs to each row.
# ---------------------------------------------------------------------------

_VERSIONED_ITEM = {
    "type": "object",
    "properties": {
        "id": {"type": "integer"},
        "updated_at": {"type": "string", "format": "date-time"},
        "total": {"type": "number"},
        "url": {"type": "string"},
    },
}
_VERSIONED_CDC = {
    "cursor_field": "updated_at",
    "cursor_param": "since",
    "primary_keys": "id",
    "pagination": "none",
}
_OFFSET_CDC = {
    **_VERSIONED_CDC,
    "pagination": "offset",
    "offset_param": "offset",
    "limit_param": "limit",
    "page_size": "2",
}
_T1 = "2026-03-01T10:00:00Z"
_T2 = "2026-03-01T11:00:00Z"


def _versioned_connector():
    return _connector(_op(list_path="/items", op_id="listItems", items=_VERSIONED_ITEM))


def _rows_server(rows_for_call, honour_paging=False):
    """Serves ``rows_for_call(n)`` (n counts requests from 1) as the JSON array body.

    With ``honour_paging`` the server filters by ``since`` and pages by offset and limit,
    sorted by cursor, as a real cursor API does.
    """
    calls = []

    def callback(request):
        calls.append(request.url)
        rows = list(rows_for_call(len(calls)))
        if not honour_paging:
            return (200, {"Content-Type": "application/json"}, json.dumps(rows))
        query = parse_qs(urlsplit(request.url).query)
        since = query.get("since", [None])[0]
        if since is not None:
            rows = [r for r in rows if _cursor_key(r["updated_at"]) >= _cursor_key(since)]
        rows.sort(key=lambda r: _cursor_key(r["updated_at"]))
        offset = int(query.get("offset", ["0"])[0])
        limit = int(query.get("limit", ["2"])[0])
        page = rows[offset : offset + limit]
        return (200, {"Content-Type": "application/json"}, json.dumps(page))

    return callback


def _cdc_warnings(caplog):
    return [r.getMessage() for r in caplog.records if "digest_exclude" in r.getMessage()]


def test_a_second_version_of_a_row_at_the_same_cursor_value_is_emitted():
    v1 = {"id": 1, "updated_at": _T1, "total": 5.0, "url": "a"}
    v2 = {**v1, "total": 7.0}
    versions = {1: [v1], 2: [v2], 3: [v2], 4: [v2]}
    connector = _versioned_connector()
    with responses.RequestsMock() as rsps:
        rsps.add_callback(
            responses.GET, API + "/items", callback=_rows_server(lambda n: versions[min(n, 4)])
        )
        first, end = connector.read_table("listItems", None, _VERSIONED_CDC)
        second, end_two = connector.read_table("listItems", end, _VERSIONED_CDC)
        third, end_three = connector.read_table("listItems", end_two, _VERSIONED_CDC)
        fourth, end_four = connector.read_table("listItems", end_three, _VERSIONED_CDC)
        assert [r["total"] for r in list(first)] == [5.0]
        assert [r["total"] for r in list(second)] == [7.0]
        assert list(third) == []
        assert list(fourth) == []
    assert list(end_two["rechecks"].values()) == [1]
    # A clean read clears the count, so the offset settles one read later.
    assert "rechecks" not in end_three
    assert end_four == end_three


def test_a_declared_field_that_changes_on_every_read_converges_within_two_reemits_and_warns(
    caplog,
):
    def signed(n):
        return [{"id": 1, "updated_at": _T1, "total": 5.0, "url": f"https://cdn.test/x?s={n}"}]

    connector = _versioned_connector()
    ends, emitted = [], []
    offset = None
    with caplog.at_level("WARNING"), responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, API + "/items", callback=_rows_server(signed))
        for _ in range(6):
            records, offset = connector.read_table("listItems", offset, _VERSIONED_CDC)
            emitted.extend(list(records))
            ends.append(offset)
    # The first version, then two re-emits; the third change is treated as seen.
    assert len(emitted) == 3
    assert ends[3] == ends[4] == ends[5]
    assert all(len(end["seen"]) == 1 for end in ends)
    warnings = _cdc_warnings(caplog)
    assert len(warnings) == 1
    assert "listItems" in warnings[0]
    assert '{"id": 1}' in warnings[0]


def test_digest_exclude_lets_a_per_request_field_converge_without_re_emits(caplog):
    def signed(n):
        return [{"id": 1, "updated_at": _T1, "total": 5.0, "url": f"https://cdn.test/x?s={n}"}]

    connector = _versioned_connector()
    options = {**_VERSIONED_CDC, "digest_exclude": "url"}
    emitted = []
    offset = None
    with caplog.at_level("WARNING"), responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, API + "/items", callback=_rows_server(signed))
        for _ in range(4):
            records, end = connector.read_table("listItems", offset, options)
            emitted.extend(list(records))
            offset = end
    assert len(emitted) == 1
    assert _cdc_warnings(caplog) == []


def test_the_recheck_count_resets_when_the_cursor_advances():
    def rows(n):
        signed = f"https://cdn.test/x?s={n}"
        if n <= 5:
            return [{"id": 1, "updated_at": _T1, "total": 5.0, "url": signed}]
        # A newer row moves the cursor on the sixth request.
        return [
            {"id": 1, "updated_at": _T1, "total": 5.0, "url": signed},
            {"id": 2, "updated_at": _T2, "total": 9.0, "url": signed},
        ]

    connector = _versioned_connector()
    with responses.RequestsMock() as rsps:
        rsps.add_callback(
            responses.GET, API + "/items", callback=_rows_server(rows, honour_paging=True)
        )
        offset = None
        for _ in range(5):
            _, offset = connector.read_table("listItems", offset, _VERSIONED_CDC)
        assert list(offset["rechecks"].values()) == [3]
        advanced, offset = connector.read_table("listItems", offset, _VERSIONED_CDC)
        assert [r["id"] for r in list(advanced)] == [2]
        assert "rechecks" not in offset
        changed, _ = connector.read_table("listItems", offset, _VERSIONED_CDC)
        assert [r["id"] for r in list(changed)] == [2]


def test_each_row_has_its_own_recheck_budget():
    def rows(n):
        signed = f"https://cdn.test/x?s={n}"
        # Row 1 changes on every read. Row 2 changes once, in the fourth read.
        return [
            {"id": 1, "updated_at": _T1, "total": 5.0, "url": signed},
            {"id": 2, "updated_at": _T1, "total": 6.0 if n >= 4 else 2.0, "url": "x"},
        ]

    connector = _versioned_connector()
    with responses.RequestsMock() as rsps:
        rsps.add_callback(
            responses.GET, API + "/items", callback=_rows_server(rows, honour_paging=True)
        )
        offset = None
        emitted_per_read = []
        for _ in range(4):
            records, offset = connector.read_table("listItems", offset, _VERSIONED_CDC)
            emitted_per_read.append([(r["id"], r["total"]) for r in list(records)])
    # Row 1 is re-emitted in reads 2 and 3 and suppressed from read 4; row 2's change in
    # read 4 is its first and is emitted.
    assert emitted_per_read[0] == [(1, 5.0), (2, 2.0)]
    assert emitted_per_read[1] == [(1, 5.0)]
    assert emitted_per_read[2] == [(1, 5.0)]
    assert emitted_per_read[3] == [(2, 6.0)]


def test_a_clean_read_restarts_the_count_for_a_row_that_changes_again():
    urls = {1: "a", 2: "b", 3: "c", 4: "c", 5: "d"}

    def rows(n):
        return [{"id": 1, "updated_at": _T1, "total": 5.0, "url": urls[min(n, 5)]}]

    connector = _versioned_connector()
    with responses.RequestsMock() as rsps:
        rsps.add_callback(
            responses.GET, API + "/items", callback=_rows_server(rows, honour_paging=True)
        )
        offset = None
        emitted_per_read = []
        for _ in range(5):
            records, offset = connector.read_table("listItems", offset, _VERSIONED_CDC)
            emitted_per_read.append([r["url"] for r in list(records)])
    assert emitted_per_read == [["a"], ["b"], ["c"], [], ["d"]]


def test_a_paginated_restart_does_not_emit_a_changed_row_twice_in_one_batch():
    def rows(n):
        signed = f"https://cdn.test/x?s={n}"
        return [
            {"id": 1, "updated_at": _T1, "total": 5.0, "url": signed},
            {"id": 2, "updated_at": _T2, "total": 6.0, "url": signed},
            {"id": 3, "updated_at": _T2, "total": 7.0, "url": signed},
        ]

    connector = _versioned_connector()
    with responses.RequestsMock() as rsps:
        rsps.add_callback(
            responses.GET, API + "/items", callback=_rows_server(rows, honour_paging=True)
        )
        records, _ = connector.read_table("listItems", {"cursor": _T1, "seen": []}, _OFFSET_CDC)
        batch = [(r["id"], r["url"]) for r in list(records)]
    # Row 2 moves the cursor, so the walk restarts at T2 and reads row 2 again with a new
    # url. The newer version replaces the one already in the batch, so each id appears once.
    assert batch == [
        (1, "https://cdn.test/x?s=1"),
        (2, "https://cdn.test/x?s=2"),
        (3, "https://cdn.test/x?s=2"),
    ]


def test_a_newer_version_read_before_the_cursor_moves_replaces_the_batch_record():
    # Request 1 holds row 2 at T2 and moves the cursor there. Request 2 returns row 2 again
    # with a newer total, then row 3 moves the cursor on to T3. A later read starts at T3, so
    # the batch must carry the newest version of row 2.
    served = {
        1: [
            {"id": 1, "updated_at": _T1, "total": 5.0, "url": "x"},
            {"id": 2, "updated_at": _T2, "total": 6.0, "url": "x"},
        ],
        2: [
            {"id": 2, "updated_at": _T2, "total": 7.0, "url": "x"},
            {"id": 3, "updated_at": "2026-03-01T12:00:00Z", "total": 8.0, "url": "x"},
        ],
    }
    connector = _versioned_connector()
    with responses.RequestsMock() as rsps:
        rsps.add_callback(
            responses.GET,
            API + "/items",
            callback=_rows_server(lambda n: served.get(n, []), honour_paging=True),
        )
        records, end = connector.read_table("listItems", {"cursor": _T1, "seen": []}, _OFFSET_CDC)
        batch = [(r["id"], r["total"]) for r in list(records)]
    assert batch == [(1, 5.0), (2, 7.0), (3, 8.0)]
    assert end["cursor"] == "2026-03-01T12:00:00Z"


def test_a_field_that_alternates_between_two_values_converges_after_the_warning():
    urls = iter(["a", "b", "a", "b", "a", "b", "a", "b", "a", "b"])

    def rows(_n):
        return [{"id": 1, "updated_at": _T1, "total": 5.0, "url": next(urls)}]

    connector = _versioned_connector()
    emitted = []
    offset = None
    with responses.RequestsMock() as rsps:
        rsps.add_callback(
            responses.GET, API + "/items", callback=_rows_server(rows, honour_paging=True)
        )
        for _ in range(10):
            records, offset = connector.read_table("listItems", offset, _VERSIONED_CDC)
            emitted.extend(r["url"] for r in list(records))
    # Three emissions (the first version and two re-emits), then the row is warned about and
    # its changes are no longer read at this cursor value.
    assert emitted == ["a", "b", "a"]


def test_a_row_changed_after_the_cursor_moved_is_read_even_when_another_row_used_its_budget():
    def rows(n):
        if n <= 5:
            return [{"id": 1, "updated_at": _T1, "total": 5.0, "url": f"s{n}"}]
        return [{"id": 1, "updated_at": _T2, "total": 8.0, "url": "s6"}]

    connector = _versioned_connector()
    with responses.RequestsMock() as rsps:
        rsps.add_callback(
            responses.GET, API + "/items", callback=_rows_server(rows, honour_paging=True)
        )
        offset = None
        for _ in range(5):
            _, offset = connector.read_table("listItems", offset, _VERSIONED_CDC)
        moved, end = connector.read_table("listItems", offset, _VERSIONED_CDC)
        batch = [(r["id"], r["total"]) for r in list(moved)]
    assert batch == [(1, 8.0)]
    assert end["cursor"] == _T2


def test_a_changed_row_replays_to_the_same_records_and_offsets():
    from databricks.labs.community_connector.sparkpds.lakeflow_datasource import (  # pylint: disable=import-outside-toplevel
        LakeflowStreamReader,
    )

    version = {"total": 5.0}

    def rows(_n):
        return [{"id": 1, "updated_at": _T1, "total": version["total"], "url": "x"}]

    connector = _versioned_connector()
    options = {"tableName": "listItems", **_VERSIONED_CDC}
    schema = connector.get_table_schema("listItems", _VERSIONED_CDC)
    reader = LakeflowStreamReader(options, schema, connector)
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, API + "/items", callback=_rows_server(rows))
        _, start = connector.read_table("listItems", None, _VERSIONED_CDC)
        version["total"] = 7.0
        first = connector.read_table("listItems", start, _VERSIONED_CDC)
        again = connector.read_table("listItems", start, _VERSIONED_CDC)
        replayed = list(reader.readBetweenOffsets(start, first[1]))
    assert [r["total"] for r in list(first[0])] == [7.0]
    assert again[1] == first[1]
    assert [row[schema.fieldNames().index("total")] for row in replayed] == [7.0]


def test_the_offset_holds_one_entry_per_row_while_several_rows_keep_changing():
    def rows(n):
        return [
            {"id": i, "updated_at": _T1, "total": 1.0, "url": f"s{i}-{n}"} for i in (1, 2, 3)
        ]

    connector = _versioned_connector()
    ends = []
    offset = None
    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.GET, API + "/items", callback=_rows_server(rows))
        for _ in range(8):
            _, offset = connector.read_table("listItems", offset, _VERSIONED_CDC)
            ends.append(offset)
    assert all(len(end["seen"]) == 3 for end in ends)
    assert ends[1]["rechecks"] == {row: 1 for row in ends[1]["rechecks"]}
    assert len(ends[1]["rechecks"]) == 3
    assert ends[-1] == ends[-2] == ends[-3]


@pytest.mark.parametrize(
    "options, refused",
    [
        ({"pagination": "none", "digest_exclude": "url"}, True),
        (
            {"pagination": "none", "digest_exclude": "url", "primary_keys": "id",
             "cursor_field": "updated_at", "cursor_param": "since", "ingestion_type": "append"},
            True,
        ),
        ({**_VERSIONED_CDC, "digest_exclude": "url"}, False),
    ],
)
def test_digest_exclude_applies_to_cdc_and_keyless_append_only(options, refused):
    connector = _versioned_connector()
    if refused:
        with pytest.raises(ValueError, match="digest_exclude applies to"):
            connector.get_table_schema("listItems", options)
    else:
        connector.get_table_schema("listItems", options)


def test_digest_exclude_is_accepted_for_an_append_table_without_a_primary_key():
    item = {
        "type": "object",
        "properties": {
            "updated_at": {"type": "string", "format": "date-time"},
            "url": {"type": "string"},
        },
    }
    connector = _connector(_op(list_path="/items", op_id="listItems", items=item))
    options = {
        "pagination": "none",
        "cursor_field": "updated_at",
        "cursor_param": "since",
        "ingestion_type": "append",
        "digest_exclude": "url",
    }
    connector.get_table_schema("listItems", options)


@pytest.mark.parametrize("column", ["nope", "url.x"])
def test_digest_exclude_names_must_be_top_level_columns(column):
    connector = _versioned_connector()
    with pytest.raises(ValueError, match="not top-level columns"):
        connector.get_table_schema("listItems", {**_VERSIONED_CDC, "digest_exclude": column})


def test_the_connector_spec_allowlist_passes_every_table_option_through():
    import pathlib  # pylint: disable=import-outside-toplevel
    from databricks.labs.community_connector.sources.openapi import (  # pylint: disable=import-outside-toplevel
        openapi as openapi_module,
    )

    spec_path = pathlib.Path(openapi_module.__file__).with_name("connector_spec.yaml")
    spec = yaml.safe_load(spec_path.read_text())
    allowed = set(spec["external_options_allowlist"].split(","))
    assert allowed == set(openapi_module._TABLE_OPTION_KEYS)


def test_generated_bundle_registers_and_connector_survives_cloudpickle_after_a_read():
    """The merged single-file bundle is what deploys (SDP cannot import package modules),
    and PySpark ships readers to executors with cloudpickle. In the bundle the classes
    are function-local, so cloudpickle serializes them by value, including the state
    the connector holds after a read. Execute the bundle, register it with a stub Spark,
    read a table, then round-trip the class and the instance."""
    import os  # pylint: disable=import-outside-toplevel
    import types  # pylint: disable=import-outside-toplevel

    import databricks.labs.community_connector.sources.openapi as openapi_pkg  # pylint: disable=import-outside-toplevel
    from pyspark import cloudpickle  # pylint: disable=import-outside-toplevel

    bundle_path = os.path.join(
        os.path.dirname(openapi_pkg.__file__), "_generated_openapi_python_source.py"
    )
    namespace: dict = {"__name__": "_openapi_bundle_under_test"}
    with open(bundle_path, encoding="utf-8") as handle:
        exec(compile(handle.read(), bundle_path, "exec"), namespace)  # pylint: disable=exec-used

    captured: dict = {}
    fake_spark = types.SimpleNamespace(
        dataSource=types.SimpleNamespace(register=lambda cls: captured.setdefault("cls", cls))
    )
    namespace["register_lakeflow_source"](fake_spark)
    source_cls = captured["cls"]

    options = {
        "spec_json": dump(_op(list_path="/items", op_id="listItems", items=_VERSIONED_ITEM)),
        "base_url": API,
        "max_retries": "0",
    }
    connector = source_cls(options).lakeflow_connect
    assert type(connector).__name__ == "OpenApiLakeflowConnect"
    with responses.RequestsMock() as rsps:
        rsps.add(
            responses.GET,
            API + "/items",
            json=[{"id": 1, "updated_at": _T1, "total": 5.0, "url": "x"}],
        )
        records, offset = connector.read_table("listItems", None, _VERSIONED_CDC)
        assert [r["id"] for r in list(records)] == [1]
    assert offset["cursor"] == _T1

    clone_class = cloudpickle.loads(cloudpickle.dumps(source_cls))
    assert clone_class.__name__ == source_cls.__name__
    clone = cloudpickle.loads(cloudpickle.dumps(connector))
    assert type(clone).__name__ == "OpenApiLakeflowConnect"
    # Executors read through the unpickled instance, so it must still reach the API.
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, API + "/items", json=[{"id": 2, "updated_at": _T2, "total": 1.0, "url": "y"}])
        records, _ = clone.read_table("listItems", None, _VERSIONED_CDC)
        assert [r["id"] for r in list(records)] == [2]


def test_a_lookback_re_read_of_a_row_changed_mid_read_replaces_the_batch_record():
    # The walk restarts below the cursor value that moved, so the lookback window re-reads
    # id 1 on the late path. Its newer version must replace the record already in the batch
    # rather than be appended beside it.
    def rows(n):
        total = 1.0 if n == 1 else 2.0
        return [
            {"id": 1, "updated_at": "2026-03-01T10:01:00Z", "total": total, "url": "x"},
            {"id": 2, "updated_at": "2026-03-01T10:02:00Z", "total": 6.0, "url": "x"},
            {"id": 3, "updated_at": "2026-03-01T10:03:00Z", "total": 7.0, "url": "x"},
        ]

    connector = _versioned_connector()
    options = {**_OFFSET_CDC, "cursor_lookback_seconds": "120"}
    with responses.RequestsMock() as rsps:
        rsps.add_callback(
            responses.GET, API + "/items", callback=_rows_server(rows, honour_paging=True)
        )
        records, _ = connector.read_table(
            "listItems", {"cursor": "2026-03-01T10:00:00Z", "seen": []}, options
        )
        batch = [(r["id"], r["total"]) for r in list(records)]
    assert sorted(i for i, _ in batch) == [1, 2, 3]
    assert dict(batch)[1] == 2.0


def test_a_restart_that_replaces_a_row_keeps_one_entry_per_row_in_the_offset():
    def rows(n):
        row2_total = 6.0 if n == 1 else 7.0
        return [
            {"id": 1, "updated_at": _T1, "total": 5.0, "url": "x"},
            {"id": 2, "updated_at": _T2, "total": row2_total, "url": "x"},
            {"id": 3, "updated_at": _T2, "total": 7.0, "url": "x"},
        ]

    connector = _versioned_connector()
    with responses.RequestsMock() as rsps:
        rsps.add_callback(
            responses.GET, API + "/items", callback=_rows_server(rows, honour_paging=True)
        )
        records, end = connector.read_table("listItems", {"cursor": _T1, "seen": []}, _OFFSET_CDC)
        batch = [(r["id"], r["total"]) for r in list(records)]
        again, end_two = connector.read_table("listItems", end, _OFFSET_CDC)
        assert list(again) == []
    assert batch == [(1, 5.0), (2, 7.0), (3, 7.0)]
    assert end_two == end
    assert len(end["seen"]) == 2
