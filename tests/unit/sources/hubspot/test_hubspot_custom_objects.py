"""Custom table aliases must resolve to objectTypeId on every API read path."""

import runpy
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlparse
from unittest import mock

import pytest
import requests
import yaml
from pyspark.sql.types import ArrayType, StringType, StructType, _make_type_verifier

from databricks.labs.community_connector.sources.hubspot import hubspot as hubspot_module
from databricks.labs.community_connector.sources.hubspot.hubspot import HubspotLakeflowConnect
from databricks.labs.community_connector.sources.hubspot.hubspot_http import (
    HUBSPOT_MAX_RETRIES,
    HubspotHttpClient,
)


class _Response:
    def __init__(self, payload=None, status_code=200, headers=None):
        self.payload = payload
        self.status_code = status_code
        self.headers = headers or {}

    def json(self):
        return self.payload


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("status", [429, 500, 502, 503])
def test_schema_discovery_retries_transient_statuses(generated, status):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    responses = [
        _Response(status_code=status, headers={"Retry-After": "0"}),
        _Response({"results": []}),
    ]
    with mock.patch("requests.get", side_effect=responses) as get:
        assert "notes" in conn.list_tables()
    assert get.call_count == 2
    conn._http._sleep.assert_called_once_with(0.0)


@pytest.mark.parametrize("generated", [False, True])
def test_schema_discovery_retries_unlisted_5xx_then_surfaces(generated):
    """The shared transport retries every 5xx, then surfaces the status."""
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    with mock.patch("requests.get", return_value=_Response(status_code=599)) as get:
        with pytest.raises(RuntimeError, match="status=599"):
            conn._discover_custom_objects()
    assert get.call_count == HUBSPOT_MAX_RETRIES + 1


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("error_type", [requests.ConnectionError, requests.Timeout])
def test_schema_discovery_retries_transient_network_errors(generated, error_type):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    responses = [
        error_type("transient schema discovery failure"),
        _Response({"results": []}),
    ]
    with mock.patch("requests.get", side_effect=responses) as get:
        assert "notes" in conn.list_tables()
    assert get.call_count == 2
    conn._http._sleep.assert_called_once_with(1.0)


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("error_type", [requests.ConnectionError, requests.Timeout])
def test_schema_discovery_exhausts_network_error_retries(generated, error_type):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    with mock.patch(
        "requests.get",
        side_effect=error_type("persistent schema discovery failure"),
    ) as get:
        with pytest.raises(RuntimeError, match="request error"):
            conn._discover_custom_objects()
    assert get.call_count == 6
    assert conn._http._sleep.call_args_list == [
        mock.call(1.0),
        mock.call(2.0),
        mock.call(4.0),
        mock.call(8.0),
        mock.call(16.0),
    ]


@pytest.mark.parametrize("generated", [False, True])
def test_schema_discovery_exhausts_retries_before_failing(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    with mock.patch(
        "requests.get", return_value=_Response(status_code=500)
    ) as get:
        with pytest.raises(RuntimeError, match="failed after retries"):
            conn._discover_custom_objects()
    assert get.call_count == 6
    assert conn._http._sleep.call_count == 5


@pytest.mark.parametrize("generated", [False, True])
def test_schema_discovery_fails_401_and_caches_403(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    with mock.patch(
        "requests.get", return_value=_Response(status_code=401)
    ) as get:
        with pytest.raises(RuntimeError, match="HTTP 401"):
            conn._discover_custom_objects()
    get.assert_called_once()

    conn = _connector_class(generated)({"access_token": "test-only-token"})
    with mock.patch(
        "requests.get", return_value=_Response(status_code=403)
    ) as get:
        assert conn.list_tables() == conn.list_tables()
        assert conn._custom_api_types() == []
    get.assert_called_once()


@pytest.mark.parametrize("generated", [False, True])
def test_schema_discovery_reads_only_masters_v3_route(generated):
    """Discovery uses master's /crm/v3/schemas; a 404 there fails closed
    instead of falling back to another API version."""
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    with mock.patch("requests.get", return_value=_Response({"results": []})) as get:
        conn.list_tables()
    assert [call.args[0] for call in get.call_args_list] == [
        "https://api.hubapi.com/crm/v3/schemas",
    ]
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    with mock.patch("requests.get", return_value=_Response(status_code=404)) as get:
        with pytest.raises(RuntimeError, match="HTTP 404"):
            conn._discover_custom_objects()
    get.assert_called_once()


def test_retry_delay_accepts_http_date():
    response = _Response(
        status_code=429, headers={"Retry-After": "Wed, 01 Jan 2031 00:00:00 GMT"}
    )
    assert HubspotHttpClient.retry_delay(response, 0) == 30.0


def _empty_associations(url, json, **_kwargs):
    assert "/crm/v4/associations/" in url
    return _Response({"status": "COMPLETE", "results": [
        {"from": {"id": item["id"]}, "to": []} for item in json["inputs"]
    ]})


def _connector_class(generated):
    if not generated:
        return HubspotLakeflowConnect
    path = Path(hubspot_module.__file__).with_name("_generated_hubspot_python_source.py")
    registry = mock.Mock()
    runpy.run_path(str(path))["register_lakeflow_source"](
        SimpleNamespace(dataSource=registry)
    )
    registry.register.assert_called_once()
    source_class = registry.register.call_args.args[0]
    return lambda options: source_class(options).lakeflow_connect


@pytest.mark.parametrize("generated", [False, True])
def test_custom_object_routes_for_properties_snapshot_and_incremental(generated):
    """Every custom-object route uses the objectTypeId: HubSpot answers a
    custom object's name with 400 on properties, objects and search."""
    paths = []
    stamp = "2024-03-01T00:00:00.000Z"
    parent = {"id": "1", "updatedAt": stamp, "properties": {"vin": "example-vin"}}

    def get(url, **_kwargs):
        path = url.split("api.hubapi.com", 1)[1].split("?", 1)[0]
        paths.append(path)
        if path == "/crm/v3/schemas":
            return _Response({"results": [{"name": "Cars", "objectTypeId": "2-12345"}]})
        if path == "/properties/v2/2-12345/properties":
            return _Response([{"name": "vin", "type": "string"}])
        assert path == "/crm/v3/objects/2-12345"
        return _Response({"results": [parent]})

    def post(url, **_kwargs):
        path = url.split("api.hubapi.com", 1)[1].split("?", 1)[0]
        paths.append(path)
        if path == "/crm/v3/objects/2-12345/search":
            return _Response({"results": [parent]})
        raise AssertionError(path)

    with mock.patch("requests.get", side_effect=get), mock.patch("requests.post", side_effect=post):
        conn = _connector_class(generated)({"access_token": "test-only-token"})
        assert "cars" in conn.list_tables()
        schema = conn.get_table_schema("cars", {})
        assert schema["properties"].dataType.fieldNames() == ["vin"]
        rows, _ = conn.read_table("cars", {}, {})
        assert list(rows)[0]["properties"]["vin"] == "example-vin"
        rows, _ = conn.read_table("cars", {"updatedAt": "2023-01-01T00:00:00.000Z"}, {})
        assert list(rows)[0]["id"] == "1"
    assert paths.count("/crm/v3/schemas") == 1
    assert "/properties/v2/2-12345/properties" in paths
    assert "/crm/v3/objects/2-12345" in paths
    assert "/crm/v3/objects/2-12345/search" in paths


@pytest.mark.parametrize("generated", [False, True])
def test_properties_discovery_uses_masters_v2_catalog(generated):
    """Master's bare-array v2 catalog keeps existing tables' columns."""
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    properties = [{"name": "dealstage", "type": "enumeration"}]
    with mock.patch("requests.get", return_value=_Response(properties)) as get:
        assert conn._get_object_properties("deals") == properties
    assert get.call_args.args[0] == "https://api.hubapi.com/properties/v2/deals/properties"
    with mock.patch("requests.get", return_value=_Response({"results": properties})):
        with pytest.raises(RuntimeError, match="Malformed HubSpot properties"):
            conn._get_object_properties("deals")


@pytest.mark.parametrize("generated", [False, True])
def test_custom_association_definitions_are_order_independent(generated):
    schemas = [
        {"name": "Garages", "objectTypeId": "2-200", "associations": [
            {"fromObjectTypeId": "2-200", "toObjectTypeId": "2-100"},
        ]},
        {"name": "Cars", "objectTypeId": "2-100", "associations": [
            {"fromObjectTypeId": "2-100", "toObjectTypeId": "2-200"},
            {"fromObjectTypeId": "2-100", "toObjectTypeId": "2-200"},
            {"fromObjectTypeId": "2-100", "toObjectTypeId": "0-1"},
            {"fromObjectTypeId": "0-1", "toObjectTypeId": "2-100"},
            {"fromObjectTypeId": "2-100", "toObjectTypeId": "2-100"},
        ]},
    ]

    def get(url, **_kwargs):
        return _Response({"results": schemas} if url.endswith("/schemas") else [])

    conn = _connector_class(generated)({"access_token": "test-only-token"})
    with mock.patch("requests.get", side_effect=get):
        assert "cars" in conn.list_tables()
        assert conn.read_table_metadata("cars", {})["associations"] == ["cars", "contacts", "garages"]
        assert conn.read_table_metadata("garages", {})["associations"] == ["cars"]
        assert conn.read_table_metadata("contacts", {})["associations"] == ["companies", "cars"]
        schema = conn.get_table_schema("cars", {})
        assert all(name in schema.fieldNames() for name in ("cars", "contacts", "garages"))


def test_custom_object_deletes_are_opt_in():
    conn = HubspotLakeflowConnect({"access_token": "test-only-token"})
    schemas = [{"name": "Cars", "objectTypeId": "2-100", "associations": []}]
    with mock.patch("requests.get", return_value=_Response({"results": schemas})):
        conn.list_tables()
    with mock.patch("requests.get", return_value=_Response([])):
        assert conn.read_table_metadata("cars", {})["ingestion_type"] == "cdc"
        assert conn.read_table_metadata(
            "cars", {"custom_object_deletes": "true"}
        )["ingestion_type"] == "cdc_with_deletes"


def test_table_options_are_available_through_managed_ingestion():
    spec = yaml.safe_load(
        Path(hubspot_module.__file__).with_name("connector_spec.yaml").read_text()
    )
    allowlist = spec["external_options_allowlist"].split(",")
    for option in (
        "associations",
        "association_sync_mode",
        "association_value_mode",
        "association_hydration",
        "custom_object_deletes",
    ):
        assert option in allowlist


@pytest.mark.parametrize("generated", [False, True])
def test_duplicate_records_in_a_page_hydrate_from_one_parent_read(generated):
    """A duplicated record must not fail the association batch read."""
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    records = [{"id": "1", "properties": {}}, {"id": "1", "properties": {}}]
    with mock.patch.object(
        conn._associations, "read", return_value={"1": ["2"]}
    ) as read:
        conn._hydrate_associations("deals", records, ["contacts"])
    read.assert_called_once_with("deals", "contacts", ["1"])
    assert [record["associations"]["contacts"]["results"] for record in records] == [
        [{"id": "2"}],
        [{"id": "2"}],
    ]


@pytest.mark.parametrize("generated", [False, True])
def test_associations_hydrate_once_across_pages(generated):
    """Parents from every 100-record page share one association read."""
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    stamp = "2024-03-01T00:00:00.000Z"
    page_one = {
        "results": [
            {"id": str(i), "updatedAt": stamp, "properties": {}} for i in range(3)
        ],
        "paging": {"next": {"after": "cursor-1"}},
    }
    page_two = {
        "results": [
            {"id": str(i), "updatedAt": stamp, "properties": {}} for i in range(3, 5)
        ]
    }

    def get(url, **_kwargs):
        if url.endswith("/schemas"):
            return _Response({"results": []})
        if "/properties/" in url:
            return _Response([])
        return _Response(page_two if "after=cursor-1" in url else page_one)

    with mock.patch("requests.get", side_effect=get), mock.patch.object(
        conn._associations, "read", return_value={str(i): [] for i in range(5)}
    ) as read:
        rows, _ = conn.read_table(
            "deals", {}, {"associations": "contacts", "association_hydration": "complete"}
        )
        assert [row["id"] for row in rows] == [str(i) for i in range(5)]
    read.assert_called_once_with("deals", "contacts", [str(i) for i in range(5)])


@pytest.mark.parametrize("generated", [False, True])
def test_typed_association_values_flow_through_read_table(generated):
    """association_value_mode=typed must reach the read, not only _hydrate."""
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    typed_options = {"associations": "contacts", "association_value_mode": "typed"}
    stamp = "2024-03-01T00:00:00.000Z"
    edge = {"id": "2", "typeId": 7, "category": "USER_DEFINED", "label": "Primary"}

    def get(url, **_kwargs):
        if url.endswith("/schemas"):
            return _Response({"results": []})
        if "/properties/" in url:
            return _Response([])
        return _Response(
            {"results": [{"id": "1", "updatedAt": stamp, "properties": {}}]}
        )

    with mock.patch("requests.get", side_effect=get), mock.patch.object(
        conn._associations, "read", return_value={"1": [edge]}
    ) as read:
        schema = conn.get_table_schema("deals", typed_options)
        rows, _ = conn.read_table("deals", {}, typed_options)
    read.assert_called_once_with("deals", "contacts", ["1"], with_types=True)
    row = list(rows)[0]
    _make_type_verifier(schema)(row)
    assert row["contacts"] == [edge]


@pytest.mark.parametrize("schemas", [
    [{"name": "Cars"}],
    [{"name": "Cars", "objectTypeId": "2-100"}, {"name": "cars", "objectTypeId": "2-200"}],
    [{"name": "Cars", "objectTypeId": "2-100", "associations": [
        {"fromObjectTypeId": "2-100", "toObjectTypeId": "2-missing"},
    ]}],
])
def test_invalid_custom_schema_fails_instead_of_dropping_associations(schemas):
    conn = HubspotLakeflowConnect({"access_token": "test-only-token"})
    with mock.patch("requests.get", return_value=_Response({"results": schemas})):
        with pytest.raises(RuntimeError):
            conn._discover_custom_objects()
    assert conn._custom_objects is None


@pytest.mark.parametrize("name", ["contacts", "deals", "notes"])
def test_standard_name_collision_gets_isolated_alias(name):
    conn = HubspotLakeflowConnect({"access_token": "test-only-token"})
    schemas = [{"name": name, "objectTypeId": "2-100", "associations": []}]
    with mock.patch("requests.get", return_value=_Response({"results": schemas})):
        tables = conn.list_tables()
        assert f"custom_{name}" in tables
        assert name in tables
        assert conn._get_api_object_type(f"custom_{name}") == "2-100"


@pytest.mark.parametrize("name", ["forms", "owners", "pipelines"])
def test_resource_name_collision_keeps_the_existing_custom_table(name):
    conn = HubspotLakeflowConnect({"access_token": "test-only-token"})
    schemas = [{"name": name, "objectTypeId": "2-100", "associations": []}]
    with mock.patch("requests.get", return_value=_Response({"results": schemas})):
        tables = conn.list_tables()
        assert name in tables
        assert f"custom_{name}" in tables
        # The existing custom table keeps its name; the built-in resource
        # table takes the prefixed alias.
        assert conn._get_api_object_type(name) == "2-100"
        assert conn._non_crm_route(name) is None
        assert conn._non_crm_route(f"custom_{name}") == name


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("reverse", [False, True])
def test_owned_custom_names_are_preserved_order_independent(generated, reverse):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    schemas = [
        {"name": "forms", "objectTypeId": "2-100", "associations": []},
        {"name": "custom_forms", "objectTypeId": "2-200", "associations": []},
    ]
    if reverse:
        schemas.reverse()
    with mock.patch("requests.get", return_value=_Response({"results": schemas})):
        with pytest.warns(RuntimeWarning, match="resource tables hidden"):
            tables = conn.list_tables()
        # Both custom objects keep the table names they already owned, so an
        # existing pipeline never finds its table reading a different object.
        assert conn._get_api_object_type("forms") == "2-100"
        assert conn._get_api_object_type("custom_forms") == "2-200"
        assert "custom_forms_2_100" not in tables
        assert "custom_forms_2_200" not in tables
        # The built-in forms table has no free alias and stays hidden.
        assert conn._non_crm_route("forms") is None
        assert conn._non_crm_route("custom_forms") is None


@pytest.mark.parametrize("generated", [False, True])
def test_resource_name_collision_routes_each_read_to_its_owner(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    schemas = [{"name": "forms", "objectTypeId": "2-100", "associations": []}]
    stamp = "2024-03-01T00:00:00.000Z"
    parent = {"id": "1", "updatedAt": stamp, "properties": {}}

    def get(url, **kwargs):
        path = urlparse(url).path
        if path == "/crm/v3/schemas":
            return _Response({"results": schemas})
        if path == "/properties/v2/2-100/properties":  # custom: by objectTypeId
            return _Response([])
        if path == "/crm/v3/objects/2-100":
            return _Response({"results": [parent]})
        assert path == "/marketing/v3/forms"
        archived = kwargs.get("params", {}).get("archived")
        return _Response({"results": [] if archived == "true" else [{"id": "f1"}]})

    with mock.patch("requests.get", side_effect=get):
        assert "custom_forms" in conn.list_tables()
        rows, _ = conn.read_table("forms", {}, {})
        assert [row["id"] for row in rows] == ["1"]
        rows, _ = conn.read_table("custom_forms", {}, {})
        assert [row["id"] for row in rows] == ["f1"]


def test_discovery_failure_does_not_disable_standard_tables():
    conn = HubspotLakeflowConnect({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    with mock.patch("requests.get", return_value=_Response(status_code=500)), pytest.warns(
        RuntimeWarning, match="listing built-in tables only"
    ):
        tables = conn.list_tables()
    assert tables[:len(conn._STANDARD_OBJECT_TYPES)] == list(conn._STANDARD_OBJECT_TYPES)
    assert "forms" in tables


@pytest.mark.parametrize("generated", [False, True])
def test_discovery_failure_fails_standard_reads_closed(generated):
    """A degraded CRM schema must fail before it can omit custom columns."""
    schemas = [{"name": "Cars", "objectTypeId": "2-100", "associations": [
        {"fromObjectTypeId": "0-1", "toObjectTypeId": "2-100"},
    ]}]

    def get(url, **_kwargs):
        if url.endswith("/schemas"):
            return _Response(status_code=500)
        return _Response([])

    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    with mock.patch("requests.get", side_effect=get), pytest.warns(
        RuntimeWarning, match="listing built-in tables only"
    ):
        with pytest.raises(RuntimeError, match="Refusing to read contacts"):
            conn.get_table_schema("contacts", {})

    def ok_get(url, **_kwargs):
        if url.endswith("/schemas"):
            return _Response({"results": schemas})
        return _Response([])

    healthy = _connector_class(generated)({"access_token": "test-only-token"})
    with mock.patch("requests.get", side_effect=ok_get):
        assert "cars" in healthy.get_table_schema("contacts", {}).fieldNames()


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("status", [403, 500, 503])
@pytest.mark.parametrize("table, offset", [
    ("calls", {}),  # calls_deletes defaults to false
    ("contacts", "init_ts"),  # checkpoint already at the archive upper bound
])
def test_discovery_rule_covers_standard_delete_early_returns(
    generated, status, table, offset
):
    """Delete short-circuits must not bypass the cached discovery failure."""
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    start = {"updatedAt": conn._init_ts} if offset == "init_ts" else offset

    def get(url, **_kwargs):
        assert url.endswith("/schemas"), url
        return _Response(status_code=status)

    with mock.patch("requests.get", side_effect=get), mock.patch("time.sleep"):
        if status == 403:
            rows, end = conn.read_table_deletes(table, start, {})
            assert list(rows) == [] and end == start
            return
        with pytest.warns(RuntimeWarning, match="tables only"):
            conn.list_tables()
        with pytest.raises(RuntimeError, match=f"Refusing to read {table}"):
            conn.read_table_deletes(table, start, {})


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("status", [200, 403, 500])
def test_read_table_deletes_rejects_unknown_tables(generated, status):
    """An unknown table is a ValueError with a stable prefix, whatever discovery did."""
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()

    def get(url, **_kwargs):
        assert url.endswith("/schemas"), url
        if status == 200:
            return _Response({"results": []})
        return _Response(status_code=status)

    with mock.patch("requests.get", side_effect=get), mock.patch("time.sleep"):
        if status == 500:
            with pytest.warns(RuntimeWarning, match="tables only"):
                conn.list_tables()
        with pytest.raises(ValueError, match=r"^Unsupported table: not_a_table\b") as exc_info:
            conn.read_table_deletes("not_a_table", {}, {})
    assert type(exc_info.value) is ValueError


@pytest.mark.parametrize("generated", [False, True])
def test_unsupported_custom_table_error_names_the_discovery_failure(generated):
    """The pipeline error alone must explain why a custom table is missing."""
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    with mock.patch(
        "requests.get", return_value=_Response(status_code=500)
    ), pytest.warns(RuntimeWarning):
        with pytest.raises(ValueError, match="Unsupported table: cars") as exc_info:
            conn.read_table("cars", {}, {})
    assert "discovery failed" in str(exc_info.value)
    assert "status=500" in str(exc_info.value)


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("failure", [
    requests.exceptions.ChunkedEncodingError("truncated"),
    ValueError("bad json"),
])
def test_discovery_containment_and_failure_cache(generated, failure):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    if isinstance(failure, ValueError):
        response = mock.Mock(status_code=200)
        response.json.side_effect = failure
        conn._get_custom_schemas = mock.Mock(return_value=response)
    else:
        conn._get_custom_schemas = mock.Mock(side_effect=failure)
    expected = list(conn._STANDARD_OBJECT_TYPES) + conn._non_crm.list_tables()
    with pytest.warns(RuntimeWarning, match="listing built-in tables only") as caught:
        assert conn.list_tables() == expected
        assert conn.list_tables() == expected
    assert len(caught) == 1
    assert conn._get_custom_schemas.call_count == 1
    with pytest.raises(RuntimeError, match="HubSpot schema discovery"):
        conn._custom_api_types()
    assert conn._get_custom_schemas.call_count == 1


@pytest.mark.parametrize("generated", [False, True])
def test_cached_discovery_failure_fails_resource_snapshot_reads(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()  # bound at init; time.sleep patching misses it
    stamp = "2024-03-01T00:00:00.000Z"
    parent = {"id": "1", "updatedAt": stamp, "properties": {}}

    def get(url, **_kwargs):
        path = urlparse(url).path
        if path == "/crm/v3/schemas":
            return _Response(status_code=503)
        if path == "/properties/v2/contacts/properties":
            return _Response([])
        assert path == "/crm/v3/objects/contacts"
        return _Response({"results": [parent]})

    with mock.patch("requests.get", side_effect=get), mock.patch(
        "requests.post", side_effect=_empty_associations
    ), mock.patch("time.sleep"):
        with pytest.warns(RuntimeWarning, match="listing built-in tables only"):
            tables = conn.list_tables()
        assert tables[:len(conn._STANDARD_OBJECT_TYPES)] == list(
            conn._STANDARD_OBJECT_TYPES
        )
        assert "pipelines" in tables
        # A transient failure must not publish a "complete" resource snapshot
        # while a hidden custom object may own the table name or pipelines.
        with pytest.raises(RuntimeError, match="status=503"):
            conn.read_table("pipelines", {}, {})
        with pytest.raises(RuntimeError, match="status=503"):
            conn.get_table_schema("owners", {})
        with pytest.raises(RuntimeError, match="status=503"):
            conn.read_table("contacts", {}, {})


@pytest.mark.parametrize("generated", [False, True])
def test_denied_custom_schema_scope_tolerates_resource_snapshot_reads(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    pipeline = {"id": "p1", "label": "Sales", "displayOrder": 1, "stages": []}

    def get(url, **_kwargs):
        path = urlparse(url).path
        if path == "/crm/v3/schemas":
            return _Response(status_code=403)
        assert path.startswith("/crm/v3/pipelines/")
        return _Response({"results": [pipeline]})

    with mock.patch("requests.get", side_effect=get):
        assert "pipelines" in conn.list_tables()
        rows, _ = conn.read_table("pipelines", {}, {})
        assert {row["objectTypeId"] for row in rows} == {"0-3", "0-5", "0-27"}


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("status", [403, 500, 503])
def test_discovery_rule_is_unified_across_standard_and_resource_reads(generated, status):
    """One rule: 403 is tolerated everywhere; any other cached failure fails
    standard CRM reads, deletes and resource snapshot reads closed."""
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    stamp = "2024-03-01T00:00:00.000Z"
    parent = {"id": "1", "updatedAt": stamp, "properties": {}}
    pipeline = {"id": "p1", "label": "Sales", "displayOrder": 1, "stages": []}

    def get(url, **_kwargs):
        path = urlparse(url).path
        if path == "/crm/v3/schemas":
            return _Response(status_code=status)
        if path == "/properties/v2/contacts/properties":
            return _Response([])
        if path == "/crm/v3/objects/contacts":
            # Delete reads scan the (empty) archive before returning.
            archived = "archived=true" in url
            return _Response({"results": [] if archived else [parent]})
        assert path.startswith("/crm/v3/pipelines/")
        return _Response({"results": [pipeline]})

    reads = {
        "standard schema": lambda: conn.get_table_schema("contacts", {}),
        "standard metadata": lambda: conn.read_table_metadata("contacts", {}),
        "standard read": lambda: list(conn.read_table("contacts", {}, {})[0]),
        "standard deletes": lambda: conn.read_table_deletes("contacts", {}, {}),
        # Short-circuits must not bypass the gate: calls deletes are disabled
        # by default, and a checkpoint at _init_ts has nothing left to read.
        "standard deletes disabled": lambda: conn.read_table_deletes("calls", {}, {}),
        "standard deletes caught up": lambda: conn.read_table_deletes(
            "contacts", {"updatedAt": conn._init_ts}, {}
        ),
        "resource deletes": lambda: conn.read_table_deletes("pipelines", {}, {}),
        "resource schema": lambda: conn.get_table_schema("pipelines", {}),
        "resource metadata": lambda: conn.read_table_metadata("pipelines", {}),
        "resource read": lambda: list(conn.read_table("pipelines", {}, {})[0]),
    }
    with mock.patch("requests.get", side_effect=get), mock.patch(
        "requests.post", side_effect=_empty_associations
    ), mock.patch("time.sleep"):
        if status == 403:
            assert "pipelines" in conn.list_tables()
            for name, read in reads.items():
                assert read() is not None, name
            assert conn._custom_objects_failure is None
            return
        with pytest.warns(RuntimeWarning, match="listing built-in tables only"):
            conn.list_tables()
        for name, read in reads.items():
            with pytest.raises(RuntimeError, match=f"status={status}"):
                read()
                pytest.fail(f"{name} read through a cached discovery failure")


@pytest.mark.parametrize("generated", [False, True])
def test_discovery_rejects_non_dict_json_without_breaking_standard_tables(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._get_custom_schemas = mock.Mock(return_value=_Response([]))
    with pytest.warns(RuntimeWarning, match="listing built-in tables only"):
        assert conn.list_tables() == (
            list(conn._STANDARD_OBJECT_TYPES) + conn._non_crm.list_tables()
        )


def test_custom_delete_option_is_validated_for_standard_tables():
    conn = HubspotLakeflowConnect({"access_token": "test-only-token"})
    with pytest.raises(ValueError, match="custom_object_deletes"):
        conn._supports_deletes("contacts", {"custom_object_deletes": "yes"})


@pytest.mark.parametrize("value", ["True", " true ", "FALSE", "false"])
def test_custom_delete_option_parses_case_insensitively(value):
    conn = HubspotLakeflowConnect({"access_token": "test-only-token"})
    schemas = [{"name": "Cars", "objectTypeId": "2-100", "associations": []}]
    with mock.patch("requests.get", return_value=_Response({"results": schemas})):
        conn.list_tables()
    assert conn._supports_deletes("cars", {"custom_object_deletes": value}) == (
        value.strip().lower() == "true"
    )


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("status", [429, 500, 502, 503])
def test_association_transport_retries_transient_statuses(generated, status):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    limited = _Response(status_code=status, headers={"Retry-After": "0"})
    success = _Response({"status": "COMPLETE", "results": []})
    with mock.patch("requests.post", side_effect=[limited, success]) as post:
        result = conn._post_association_read(
            "associations", "https://example.invalid", {"inputs": []}, 0
        )
    assert result["status"] == "COMPLETE"
    assert post.call_count == 2
    conn._http._sleep.assert_called_once_with(0.0)


@pytest.mark.parametrize("generated", [False, True])
def test_association_transport_retries_connection_errors(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    success = _Response({"status": "COMPLETE", "results": []})
    with mock.patch(
        "requests.post",
        side_effect=[requests.ConnectionError("reset by peer"), success],
    ) as post:
        result = conn._post_association_read(
            "associations", "https://example.invalid", {"inputs": []}, 0
        )
    assert result["status"] == "COMPLETE"
    assert post.call_count == 2
    conn._http._sleep.assert_called_once_with(1.0)


@pytest.mark.parametrize("generated", [False, True])
def test_association_transport_throttles_calls_within_min_interval(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    success = _Response({"status": "COMPLETE", "results": []})
    with mock.patch("requests.post", return_value=success), mock.patch(
        "time.monotonic", side_effect=[100.0, 100.0, 100.05, 100.06]
    ):
        for _ in range(2):
            conn._post_association_read(
                "associations", "https://example.invalid", {"inputs": []}, 0.11
            )
    conn._http._sleep.assert_called_once()
    assert conn._http._sleep.call_args.args[0] == pytest.approx(0.06)


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("incremental", [False, True])
@pytest.mark.parametrize("table", ["cars", "garages"])
def test_custom_associations_are_complete_in_snapshot_and_incremental(generated, incremental, table):
    schemas = [
        {"name": "Cars", "objectTypeId": "2-100", "associations": [
            {"fromObjectTypeId": "2-100", "toObjectTypeId": "2-200"},
            {"fromObjectTypeId": "2-200", "toObjectTypeId": "2-100"},
        ]},
        {"name": "Garages", "objectTypeId": "2-200", "associations": []},
    ]
    stamp = "2024-03-01T00:00:00.000Z"
    types = {"cars": "2-100", "garages": "2-200"}
    parents = {
        "2-100": [{"id": i, "updatedAt": stamp, "properties": {}} for i in ("1", "2")],
        "2-200": [{"id": i, "updatedAt": stamp, "properties": {}} for i in ("10", "11")],
    }
    association_calls = []

    def get(url, **_kwargs):
        path = urlparse(url).path
        if path == "/crm/v3/schemas":
            return _Response({"results": schemas})
        if path.startswith("/properties/v2/"):
            return _Response([])
        assert path == f"/crm/v3/objects/{types[table]}"
        assert "associations" not in parse_qs(urlparse(url).query)
        return _Response({"results": parents[types[table]]})

    def post(url, json, **_kwargs):
        if url.endswith("/search"):
            assert url.endswith(f"/{types[table]}/search")
            return _Response({"results": parents[types[table]]})
        association_calls.append((url, json))
        assert url.endswith(f"/{types[table]}/{types['garages' if table == 'cars' else 'cars']}/batch/read")
        results = []
        for item in json["inputs"]:
            if table == "cars" and item["id"] == "1":
                result = {"from": {"id": "1"}, "to": [{"toObjectId": "10"}]}
                if "after" not in item:
                    result["paging"] = {"next": {"after": "next-parent-1"}}
                else:
                    assert item["after"] == "next-parent-1"
                    result["to"].append({"toObjectId": "11"})
            else:
                result = {"from": {"id": item["id"]}, "to": (
                    [{"toObjectId": "1"}] if table == "garages" else []
                )}
            results.append(result)
        return _Response({"status": "COMPLETE", "results": results[::-1]})

    conn = _connector_class(generated)({"access_token": "test-only-token"})
    start = {"updatedAt": "2023-01-01T00:00:00.000Z"} if incremental else {}
    with mock.patch("requests.get", side_effect=get), mock.patch("requests.post", side_effect=post):
        schema = conn.get_table_schema(table, {})
        target = "garages" if table == "cars" else "cars"
        assert target in schema.fieldNames()
        rows, offset = conn.read_table(
            table, start, {"association_hydration": "complete"}
        )
        assert {r["id"]: r[target] for r in rows} == (
            {"1": ["10", "11"], "2": []} if table == "cars" else {"10": ["1"], "11": ["1"]}
        )
        assert offset == {"updatedAt": stamp}
    assert len(association_calls) == (2 if table == "cars" else 1)
    if table == "cars":
        assert association_calls[1][1]["inputs"] == [{"id": "1", "after": "next-parent-1"}]


@pytest.mark.parametrize("generated", [False, True])
def test_incomplete_associations_never_return_a_new_checkpoint(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._associations._sleep = lambda _: None
    stamp = "2024-03-01T00:00:00.000Z"
    start = {"updatedAt": "2023-01-01T00:00:00.000Z"}

    def post(url, json, **_kwargs):
        if url.endswith("/search"):
            return _Response({"results": [{"id": "1", "updatedAt": stamp}]})
        return _Response({"status": "COMPLETE", "results": []})

    def get(url, **_kwargs):
        return _Response({"results": []} if url.endswith("/schemas") else [])

    with mock.patch("requests.get", side_effect=get), \
            mock.patch("requests.post", side_effect=post):
        with pytest.raises(RuntimeError, match="Incomplete HubSpot associations"):
            conn.read_table("deals", start, {"association_hydration": "complete"})
    assert start == {"updatedAt": "2023-01-01T00:00:00.000Z"}


@pytest.mark.parametrize("generated", [False, True])
def test_full_refresh_mode_reconciles_association_removal_without_parent_update(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    schemas = [
        {"name": "Cars", "objectTypeId": "2-100", "associations": [
            {"fromObjectTypeId": "2-100", "toObjectTypeId": "2-200"},
        ]},
        {"name": "Garages", "objectTypeId": "2-200", "associations": []},
    ]
    stamp = "2024-03-01T00:00:00.000Z"

    def get(url, **_kwargs):
        if url.endswith("/schemas"):
            return _Response({"results": schemas})
        if "/properties/" in url:
            return _Response([])
        assert urlparse(url).path == "/crm/v3/objects/2-100"
        return _Response({"results": [{"id": "1", "updatedAt": stamp, "properties": {}}]})

    opts = {"association_sync_mode": "full_refresh"}
    with mock.patch("requests.get", side_effect=get), mock.patch.object(
        conn._associations, "read", side_effect=[{"1": ["10"]}, {"1": []}]
    ) as associations:
        assert conn.read_table_metadata("cars", opts)["ingestion_type"] == "snapshot"
        first, offset = conn.read_table("cars", {}, opts)
        second, next_offset = conn.read_table("cars", offset, opts)
        assert list(first)[0]["garages"] == ["10"]
        assert list(second)[0]["garages"] == []
        assert offset == next_offset == {}
    assert associations.call_args_list == [mock.call("2-100", "2-200", ["1"])] * 2


@pytest.mark.parametrize("generated", [False, True])
def test_association_options_select_columns_and_typed_values(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    with mock.patch.object(conn, "list_tables", return_value=["deals"]), mock.patch.object(
        conn, "_non_crm_route", return_value=None
    ), mock.patch.object(conn, "_get_object_properties", return_value=[]):
        assert not any(
            name in conn.get_table_schema("deals", {"associations": ""}).fieldNames()
            for name in ("contacts", "companies", "tickets")
        )
        ids = conn.get_table_schema(
            "deals", {"associations": "contacts"}
        )["contacts"].dataType
        typed_options = {
            "associations": "contacts",
            "association_value_mode": "typed",
        }
        typed = conn.get_table_schema("deals", typed_options)["contacts"].dataType
        assert isinstance(ids, ArrayType) and isinstance(ids.elementType, StringType)
        assert isinstance(typed, ArrayType) and isinstance(typed.elementType, StructType)
        assert typed.elementType.fieldNames() == ["id", "typeId", "category", "label"]
        assert conn.read_table_metadata("deals", typed_options)[
            "association_value_mode"
        ] == "typed"

        record = {"id": "1", "properties": {}}
        edge = {
            "id": "2",
            "typeId": 7,
            "category": "USER_DEFINED",
            "label": "Primary",
        }
        with mock.patch.object(
            conn._associations, "read", return_value={"1": [edge]}
        ) as read:
            conn._hydrate_associations("deals", [record], ["contacts"], "typed")
        read.assert_called_once_with("deals", "contacts", ["1"], with_types=True)
        row = conn._transform_single_record(
            record, "deals", ["contacts"], "typed"
        )
        _make_type_verifier(conn.get_table_schema("deals", typed_options))(row)
        assert row["contacts"] == [edge]

        with pytest.raises(ValueError, match="Unknown associations"):
            conn.get_table_schema("deals", {"associations": "unknown"})
        with pytest.raises(ValueError, match="association_value_mode"):
            conn.get_table_schema("deals", {"association_value_mode": "unknown"})


@pytest.mark.parametrize("generated", [False, True])
def test_aliased_custom_table_reads_properties_by_object_type_id(generated):
    """custom_<name> tables, like every custom table, read master's v2 catalog
    by objectTypeId (their name would address the standard object, and HubSpot
    rejects custom names anyway). The standard table keeps master's route."""
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    schemas = [{"name": "Contacts", "objectTypeId": "2-123", "associations": []}]
    paths = []

    def get(url, **_kwargs):
        path = urlparse(url).path
        paths.append(path)
        if path == "/crm/v3/schemas":
            return _Response({"results": schemas})
        if path == "/properties/v2/2-123/properties":
            return _Response([{"name": "vin", "type": "string"}])
        assert path == "/properties/v2/contacts/properties", path
        return _Response([{"name": "email", "type": "string"}])

    with mock.patch("requests.get", side_effect=get):
        assert "custom_contacts" in conn.list_tables()
        custom = conn.get_table_schema("custom_contacts", {})
        standard = conn.get_table_schema("contacts", {})
    assert custom["properties"].dataType.fieldNames() == ["vin"]
    assert standard["properties"].dataType.fieldNames() == ["email"]
