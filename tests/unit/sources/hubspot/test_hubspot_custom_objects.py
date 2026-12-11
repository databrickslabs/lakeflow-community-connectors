"""Custom table aliases must resolve to objectTypeId on every API read path."""

import runpy
import threading
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlparse
from unittest import mock

import pytest
import requests
import yaml
from pyspark import cloudpickle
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
@pytest.mark.parametrize("status", [504, 599])
def test_schema_discovery_retries_every_5xx(generated, status):
    """Discovery retries every 5xx (wesley84, 2026-11-20), not a fixed subset."""
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    responses = [_Response(status_code=status), _Response({"results": []})]
    with mock.patch("requests.get", side_effect=responses) as get:
        assert "notes" in conn.list_tables()
    assert get.call_count == 2
    conn._http._sleep.assert_called_once_with(1.0)


@pytest.mark.parametrize("generated", [False, True])
def test_schema_discovery_exhausts_5xx_retries(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    with mock.patch("requests.get", return_value=_Response(status_code=599)) as get:
        with pytest.raises(RuntimeError, match="status=599"):
            conn._discover_custom_objects()
    assert get.call_count == 6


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
    ) as get, pytest.warns(RuntimeWarning, match="HTTP 403") as caught:
        assert conn.list_tables() == conn.list_tables()
        assert conn._custom_api_types() == []
    get.assert_called_once()
    # rahulkhanna-dbl, 2026-12-10: a cached 403 must warn, once per instance.
    assert len([w for w in caught if "HTTP 403" in str(w.message)]) == 1


@pytest.mark.parametrize("generated", [False, True])
def test_schema_discovery_falls_back_when_versioned_route_is_unavailable(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    with mock.patch("requests.get", side_effect=[
        _Response(status_code=404),
        _Response({"results": []}),
    ]) as get:
        conn.list_tables()
    assert [call.args[0] for call in get.call_args_list] == [
        "https://api.hubapi.com/crm-object-schemas/2026-09/schemas",
        "https://api.hubapi.com/crm/v3/schemas",
    ]


def test_retry_delay_accepts_http_date():
    response = _Response(
        status_code=429, headers={"Retry-After": "Wed, 01 Jan 2031 00:00:00 GMT"}
    )
    assert HubspotHttpClient.retry_delay(response, 0) == 30.0


def _empty_associations(url, json, **_kwargs):
    assert "/crm/associations/2026-09/" in url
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
def test_custom_object_id_used_for_properties_snapshot_and_incremental(generated):
    paths = []
    stamp = "2024-03-01T00:00:00.000Z"
    parent = {"id": "1", "updatedAt": stamp, "properties": {"vin": "example-vin"}}

    def get(url, **_kwargs):
        path = url.split("api.hubapi.com", 1)[1].split("?", 1)[0]
        paths.append(path)
        if path == "/crm-object-schemas/2026-09/schemas":
            return _Response({"results": [{"name": "Cars", "objectTypeId": "2-12345"}]})
        if path == "/crm/properties/2026-09/2-12345":
            return _Response({"results": [{"name": "vin", "type": "string"}]})
        assert path == "/crm/objects/2026-09/2-12345"
        return _Response({"results": [parent]})

    def post(url, **_kwargs):
        path = url.split("api.hubapi.com", 1)[1].split("?", 1)[0]
        paths.append(path)
        if path == "/crm/objects/2026-09/2-12345/search":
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
    assert paths.count("/crm-object-schemas/2026-09/schemas") == 1
    assert "/crm/properties/2026-09/2-12345" in paths
    assert "/crm/objects/2026-09/2-12345" in paths
    assert "/crm/objects/2026-09/2-12345/search" in paths


@pytest.mark.parametrize("generated", [False, True])
def test_properties_discovery_uses_versioned_wrapper_for_standard_objects(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    properties = [{"name": "dealstage", "type": "enumeration"}]
    with mock.patch("requests.get", return_value=_Response({"results": properties})) as get:
        assert conn._get_object_properties("deals") == properties
    assert get.call_args.args[0] == "https://api.hubapi.com/crm/properties/2026-09/deals"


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
        return _Response({"results": schemas if url.endswith("/schemas") else []})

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
    with mock.patch("requests.get", return_value=_Response({"results": []})):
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
            return _Response({"results": []})
        return _Response(page_two if "after=cursor-1" in url else page_one)

    with mock.patch("requests.get", side_effect=get), mock.patch.object(
        conn._associations, "read", return_value={str(i): [] for i in range(5)}
    ) as read:
        rows, _ = conn.read_table("deals", {}, {"associations": "contacts"})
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
            return _Response({"results": []})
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
        if path == "/crm-object-schemas/2026-09/schemas":
            return _Response({"results": schemas})
        if path == "/crm/properties/2026-09/2-100":
            return _Response({"results": []})
        if path == "/crm/objects/2026-09/2-100":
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
        return _Response({"results": []})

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
        return _Response({"results": []})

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
            with pytest.warns(RuntimeWarning, match="HTTP 403"):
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
    """An unknown table is a ValueError with a stable prefix unless discovery failed."""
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
            # A cached failure cannot tell a custom table from an unknown
            # name: the name stays listed and fails closed (see
            # test_named_custom_table_stays_listed_after_discovery_failure).
            with pytest.raises(RuntimeError, match="status=500"):
                conn.read_table_deletes("not_a_table", {}, {})
            return
        expected = (
            pytest.warns(RuntimeWarning, match="HTTP 403") if status == 403 else nullcontext()
        )
        with expected, pytest.raises(
            ValueError, match=r"^Unsupported table: not_a_table\b"
        ) as exc_info:
            conn.read_table_deletes("not_a_table", {}, {})
    assert type(exc_info.value) is ValueError


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("read", [
    "get_table_schema", "read_table_metadata", "read_table", "read_table_deletes",
])
def test_named_custom_table_stays_listed_after_discovery_failure(generated, read):
    """rahulkhanna-dbl, 2026-12-10: keep the named custom tables listed.

    A failed discovery cannot list custom tables, but a name the caller has
    requested stays listed, and its read fails closed with the cached
    discovery error rather than "Unsupported table".
    """
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    calls = {
        "get_table_schema": lambda table: conn.get_table_schema(table, {}),
        "read_table_metadata": lambda table: conn.read_table_metadata(table, {}),
        "read_table": lambda table: conn.read_table(table, {}, {}),
        "read_table_deletes": lambda table: conn.read_table_deletes(table, {}, {}),
    }
    standard = list(conn._STANDARD_OBJECT_TYPES)
    resources = conn._non_crm.list_tables()
    with mock.patch("requests.get", return_value=_Response(status_code=500)):
        with pytest.warns(RuntimeWarning, match="tables only"):
            assert conn.list_tables() == standard + resources
        # A resource table name is already listed, so it is never added as a
        # named custom table; like every read, it fails closed too.
        for table in ("cars", "cars", "contacts", "pipelines"):
            with pytest.raises(RuntimeError, match="status=500") as exc_info:
                calls[read](table)
            assert "Unsupported table" not in str(exc_info.value)
        assert conn.list_tables() == standard + ["cars"] + resources


@pytest.mark.parametrize("generated", [False, True])
def test_concurrent_reads_register_a_named_custom_table_once(generated):
    """Two reads naming the same table at once must list it once.

    Codex reproduced ["cars", "cars"]: each read captured the table list,
    saw "cars" missing, then both registered it. The barrier forces that
    interleaving: both threads hold their snapshot before either registers.
    """
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    with mock.patch("requests.get", return_value=_Response(status_code=500)):
        with pytest.warns(RuntimeWarning, match="tables only"):
            baseline = conn.list_tables()
        snapshot = conn.list_tables
        barrier = threading.Barrier(2)

        def racing_list_tables():
            tables = snapshot()
            if threading.current_thread() is not threading.main_thread():
                barrier.wait(timeout=10)
            return tables

        conn.list_tables = racing_list_tables
        errors = []

        def read():
            try:
                conn.read_table_metadata("cars", {})
            except RuntimeError as exc:
                errors.append(str(exc))

        threads = [threading.Thread(target=read) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        assert not any(thread.is_alive() for thread in threads)
        assert len(errors) == 2 and all("status=500" in error for error in errors)
        tables = snapshot()
    assert list(conn._named_custom_tables) == ["cars"]
    assert tables.count("cars") == 1
    # Here named custom tables sit before the exposed resource tables.
    resources = conn._non_crm.list_tables()
    assert baseline == list(conn._STANDARD_OBJECT_TYPES) + resources
    assert tables == list(conn._STANDARD_OBJECT_TYPES) + ["cars"] + resources


@pytest.mark.parametrize("generated", [False, True])
def test_connector_with_named_custom_tables_still_pickles(generated):
    """Spark ships the connector to executors: the lock must not block pickling."""
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = lambda _seconds: None  # a Mock would not pickle
    with mock.patch("requests.get", return_value=_Response(status_code=500)):
        with pytest.warns(RuntimeWarning, match="tables only"):
            conn.list_tables()
        with pytest.raises(RuntimeError, match="status=500"):
            conn.get_table_schema("cars", {})
    copy = cloudpickle.loads(cloudpickle.dumps(conn))
    assert copy.list_tables() == conn.list_tables()
    with copy._named_custom_tables_lock:
        pass


def _generated_source(options):
    path = Path(hubspot_module.__file__).with_name("_generated_hubspot_python_source.py")
    registry = mock.Mock()
    runpy.run_path(str(path))["register_lakeflow_source"](
        SimpleNamespace(dataSource=registry)
    )
    return registry.register.call_args.args[0](options)


@pytest.mark.parametrize("table", ["owners", "pipelines", "contact_list_memberships"])
def test_generated_source_pickles_after_a_resource_schema_is_built(table):
    """The generated DataSource and connector survive cloudpickle.

    HubspotNonCrm.get_table_schema used functools.lru_cache, which cloudpickle
    pickles by qualified name; in the generated single-file source that class
    is local to register_lakeflow_source, so both failed with "Can't get local
    object". The per-instance cache must also survive the round trip.
    """
    source = _generated_source({"access_token": "test-only-token"})
    conn = source.lakeflow_connect
    conn._http._sleep = lambda _seconds: None  # a Mock would not pickle
    with mock.patch("requests.get", return_value=_Response({"results": []})):
        schema = conn.get_table_schema(table, {})
        assert conn._non_crm.get_table_schema(table) is conn._non_crm.get_table_schema(table)
    copied_source = cloudpickle.loads(cloudpickle.dumps(source))
    copied_conn = cloudpickle.loads(cloudpickle.dumps(conn))
    for copy in (copied_source.lakeflow_connect, copied_conn):
        assert copy._non_crm.get_table_schema(table) == schema
        assert copy.list_tables() == conn.list_tables()


@pytest.mark.parametrize("generated", [False, True])
def test_successful_discovery_still_rejects_unknown_tables(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    schemas = [{"name": "Cars", "objectTypeId": "2-100", "associations": []}]
    with mock.patch("requests.get", return_value=_Response({"results": schemas})):
        with pytest.raises(ValueError, match="Unsupported table: trucks"):
            conn.get_table_schema("trucks", {})
        assert conn.list_tables() == (
            list(conn._STANDARD_OBJECT_TYPES) + ["cars"] + conn._non_crm.list_tables()
        )


@pytest.mark.parametrize("generated", [False, True])
def test_discovery_transport_error_is_contained_and_cached(generated):
    """A transport error reaches discovery as the client's RuntimeError."""
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    expected = list(conn._STANDARD_OBJECT_TYPES) + conn._non_crm.list_tables()
    with mock.patch(
        "requests.get", side_effect=requests.exceptions.ChunkedEncodingError("truncated")
    ) as get, pytest.warns(RuntimeWarning, match="listing built-in tables only") as caught:
        assert conn.list_tables() == expected
        assert conn.list_tables() == expected
    assert len(caught) == 1
    assert get.call_count == 6
    with pytest.raises(RuntimeError, match="HubSpot schema discovery"):
        conn._custom_api_types()
    assert get.call_count == 6


@pytest.mark.parametrize("generated", [False, True])
def test_discovery_containment_and_failure_cache(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    response = mock.Mock(status_code=200)
    response.json.side_effect = ValueError("bad json")
    conn._get_custom_schemas = mock.Mock(return_value=response)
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
    stamp = "2024-03-01T00:00:00.000Z"
    parent = {"id": "1", "updatedAt": stamp, "properties": {}}

    def get(url, **_kwargs):
        path = urlparse(url).path
        if path == "/crm-object-schemas/2026-09/schemas":
            return _Response(status_code=503)
        if path == "/crm/properties/2026-09/contacts":
            return _Response({"results": []})
        assert path == "/crm/objects/2026-09/contacts"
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
        if path == "/crm-object-schemas/2026-09/schemas":
            return _Response(status_code=403)
        assert path.startswith("/crm/pipelines/2026-09/")
        return _Response({"results": [pipeline]})

    with mock.patch("requests.get", side_effect=get):
        with pytest.warns(RuntimeWarning, match="HTTP 403"):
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
        if path == "/crm-object-schemas/2026-09/schemas":
            return _Response(status_code=status)
        if path == "/crm/properties/2026-09/contacts":
            return _Response({"results": []})
        if path == "/crm/objects/2026-09/contacts":
            return _Response({"results": [parent]})
        assert path.startswith("/crm/pipelines/2026-09/")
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
            with pytest.warns(RuntimeWarning, match="HTTP 403"):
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


class _NonJsonResponse(_Response):
    def json(self):
        raise ValueError("not JSON")


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("response, error", [
    (_Response({"status": "COMPLETE", "results": []}, status_code=207), None),
    (_Response({"message": "bad request"}, status_code=400), "association POST failed"),
    (_Response({"message": "forbidden"}, status_code=403), "association POST failed"),
    (_NonJsonResponse(status_code=200), "Malformed HubSpot association POST JSON"),
    (_NonJsonResponse(status_code=207), "Malformed HubSpot association POST JSON"),
])
def test_association_transport_accepts_207_and_rejects_permanent_failures(
    generated, response, error
):
    """207 is accepted; permanent 400/403 and non-JSON bodies raise, unretried."""
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    with mock.patch("requests.post", return_value=response) as post:
        if error is None:
            result = conn._post_association_read(
                "associations", "https://example.invalid", {"inputs": []}, 0
            )
            assert result["status"] == "COMPLETE"
        else:
            with pytest.raises(RuntimeError, match=error):
                conn._post_association_read(
                    "associations", "https://example.invalid", {"inputs": []}, 0
                )
    post.assert_called_once()
    conn._http._sleep.assert_not_called()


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
        if path == "/crm-object-schemas/2026-09/schemas":
            return _Response({"results": schemas})
        if path.startswith("/crm/properties/2026-09/"):
            return _Response({"results": []})
        assert path == f"/crm/objects/2026-09/{types[table]}"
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
    start = (
        {"updatedAt": "2023-01-01T00:00:00.000Z", "updatedAtExclusive": True}
        if incremental else {}
    )
    with mock.patch("requests.get", side_effect=get), mock.patch("requests.post", side_effect=post):
        schema = conn.get_table_schema(table, {})
        target = "garages" if table == "cars" else "cars"
        assert target in schema.fieldNames()
        rows, offset = conn.read_table(table, start, {})
        assert {r["id"]: r[target] for r in rows} == (
            {"1": ["10", "11"], "2": []} if table == "cars" else {"10": ["1"], "11": ["1"]}
        )
        assert offset == {"updatedAt": stamp, "updatedAtExclusive": True}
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

    with mock.patch("requests.get", return_value=_Response({"results": []})), \
            mock.patch("requests.post", side_effect=post):
        with pytest.raises(RuntimeError, match="Incomplete HubSpot associations"):
            conn.read_table("deals", start, {})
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
            return _Response({"results": []})
        assert urlparse(url).path == "/crm/objects/2026-09/2-100"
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
        # rahulkhanna-dbl, 2026-12-10: cover the association_sync_mode check too.
        with pytest.raises(ValueError, match="association_sync_mode"):
            conn.get_table_schema("deals", {"association_sync_mode": "unknown"})
        with pytest.raises(ValueError, match="association_sync_mode"):
            conn.read_table_metadata("deals", {"association_sync_mode": "snapshot"})
