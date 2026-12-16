"""Nonempty engagement fields must survive the actual source/generated consumer."""

import copy
import json
import runpy
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlparse

import pytest
from pyspark.sql.types import LongType, _make_type_verifier
from requests import Request

from databricks.labs.community_connector.source_simulator.specs.hubspot.handlers.search import (
    serve_search,
)
from databricks.labs.community_connector.sources.hubspot import hubspot as module
from databricks.labs.community_connector.sources.hubspot.hubspot import HubspotLakeflowConnect
from databricks.labs.community_connector.sources.hubspot.hubspot_cursors import (
    OFFSET_EXCLUSIVE_KEY,
)
from databricks.labs.community_connector.sparkpds.lakeflow_datasource import LakeflowStreamReader
from tests.unit.sources.hubspot.test_hubspot_custom_objects import _connector_class


def checkpoint(updated_at):
    """An offset as 0.3.0 writes it once a timestamp group is complete."""
    return {"updatedAt": updated_at, OFFSET_EXCLUSIVE_KEY: True}


STAMP = "2026-01-02T00:00:00.000Z"
FIELDS = {
    "calls": {"hs_call_body": "Call résumé ☎", "hs_call_duration": "1234",
              "hs_call_disposition": "disposition-guid", "hs_call_recording_url": "https://example.invalid/call"},
    "emails": {"hs_email_text": "Text résumé", "hs_email_html": "<p>HTML résumé</p>",
               "hs_email_headers": json.dumps({"from": {"email": "from@example.invalid"},
                                               "cc": [{"email": "cc@example.invalid"}]})},
    "meetings": {"hs_meeting_body": "Public description", "hs_internal_meeting_notes": "Private notes",
                 "hs_meeting_transcript": "transcript-id", "hs_meeting_summary": "Summary"},
    "tasks": {"hs_task_subject": "Follow up", "hs_task_body": "Task résumé",
              "hs_task_status": "WAITING", "hs_timestamp": "2030-01-01T00:00:00Z"},
    "notes": {"hs_note_body": "Résumé 📝 " * 4096, "hs_attachment_ids": "10;20"},
}


class ActivityAPI:
    def __init__(self, table, number="42.125"):
        self.table = table
        self.properties = {**FIELDS[table], "custom_decimal_metric": number,
                           "custom_boolean": "false", "custom_future_field": "preserve me",
                           "hs_lastmodifieddate": STAMP}
        self.requests = []

    def get(self, url, **kwargs):
        self.requests.append(("GET", url, kwargs))
        if url.endswith("/schemas"):
            payload = {"results": []}
        elif "/crm/properties/2026-09/" in url:
            payload = {"results": [{"name": name, "type": (
                "number" if name in {"custom_decimal_metric", "hs_call_duration"} else
                "bool" if name == "custom_boolean" else "string"
            )} for name in self.properties]}
        else:
            assert urlparse(url).path == f"/crm/objects/2026-09/{self.table}"
            payload = {"results": [self.parent()]}
        return Mock(status_code=200, json=lambda: copy.deepcopy(payload))

    def parent(self):
        return {"id": "1", "createdAt": STAMP, "updatedAt": STAMP,
                "archived": False, "properties": self.properties}

    def post(self, url, **kwargs):
        self.requests.append(("POST", url, kwargs))
        if url.endswith("/search"):
            payload = {"results": [self.parent()]}
        else:
            assert "/crm/associations/2026-09/" in url
            payload = {"status": "COMPLETE", "results": [
                {"from": {"id": item["id"]}, "to": []} for item in kwargs["json"]["inputs"]
            ]}
        return Mock(status_code=200, json=lambda: copy.deepcopy(payload))


def consumer(table, generated, numeric_value_mode="decimal"):
    options = {
        "access_token": "offline",
        "tableName": table,
    }
    if numeric_value_mode is not None:
        options["numeric_value_mode"] = numeric_value_mode
    if generated:
        registry = Mock()
        path = Path(module.__file__).with_name("_generated_hubspot_python_source.py")
        runpy.run_path(str(path))["register_lakeflow_source"](SimpleNamespace(dataSource=registry))
        source = registry.register.call_args.args[0](options)
        conn = source.lakeflow_connect
        schema = conn.get_table_schema(table, options)
        stream = source.simpleStreamReader(schema)
    else:
        conn = HubspotLakeflowConnect(options)
        schema = conn.get_table_schema(table, options)
        stream = LakeflowStreamReader(options, schema, conn)
    return conn, schema, stream


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("incremental", [False, True])
@pytest.mark.parametrize("table", list(FIELDS))
def test_nonempty_activity_fields_survive_reader(table, incremental, generated):
    api = ActivityAPI(table)
    with patch("requests.get", side_effect=api.get), patch("requests.post", side_effect=api.post):
        _, schema, stream = consumer(table, generated)
        start = checkpoint("2026-01-01T00:00:00.000Z") if incremental else {}
        rows, end = stream.read(start)
        rows = list(rows)
    assert len(rows) == 1
    assert end != start
    _make_type_verifier(schema)(rows[0])
    properties = rows[0].properties.asDict()
    assert properties["custom_decimal_metric"] == Decimal("42.125")
    assert properties["custom_boolean"] is False
    assert properties["custom_future_field"] == "preserve me"
    for field, value in FIELDS[table].items():
        assert properties[field] == (Decimal(value) if field == "hs_call_duration" else value)
        if incremental:
            body = next(kwargs["json"] for method, url, kwargs in api.requests if url.endswith("/search"))
            assert set(api.properties) <= set(body["properties"])
            assert all(item["propertyName"] == "hs_lastmodifieddate"
                       for group in body["filterGroups"] for item in group["filters"])
        else:
            url = next(url for method, url, _ in api.requests
                       if urlparse(url).path == f"/crm/objects/2026-09/{table}")
            requested = parse_qs(urlparse(url).query)["properties"][0].split(",")
            assert set(api.properties) <= set(requested)


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("number", ["NaN", "Infinity", "bad", "0.0000000000000000001", "100000000000000000000"])
def test_unrepresentable_numeric_property_fails_before_checkpoint(generated, number):
    api = ActivityAPI("meetings", number=number)
    with patch("requests.get", side_effect=api.get), patch("requests.post", side_effect=api.post):
        conn, _, _ = consumer("meetings", generated)
        start = checkpoint("2026-01-01T00:00:00.000Z")
        with pytest.raises((ValueError, RuntimeError), match="numeric|decimal|number"):
            list(conn.read_table(
                "meetings", start, {"numeric_value_mode": "decimal"}
            )[0])
    assert start == checkpoint("2026-01-01T00:00:00.000Z")


@pytest.mark.parametrize("generated", [False, True])
def test_maximum_decimal_is_exact_at_consumer(generated):
    value = "99999999999999999999.999999999999999999"
    api = ActivityAPI("meetings", value)
    with patch("requests.get", side_effect=api.get), patch("requests.post", side_effect=api.post):
        _, schema, stream = consumer("meetings", generated)
        rows, _ = stream.read({})
        row = list(rows)[0]
    _make_type_verifier(schema)(row)
    assert row.properties.custom_decimal_metric == Decimal(value)


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("value,expected", [
    (
        "0.01000000000000000020816681711721685132943093776702880859375",
        Decimal("0.01"),
    ),
    (
        "0.1000000000000000055511151231257827021181583404541015625",
        Decimal("0.1"),
    ),
])
def test_exact_binary_float_expansion_uses_shortest_decimal(
    generated, value, expected
):
    api = ActivityAPI("meetings", value)
    with patch("requests.get", side_effect=api.get), patch(
        "requests.post", side_effect=api.post
    ):
        _, schema, stream = consumer("meetings", generated)
        rows, _ = stream.read({})
        row = list(rows)[0]
    _make_type_verifier(schema)(row)
    assert row.properties.custom_decimal_metric == expected


@pytest.mark.parametrize("generated", [False, True])
def test_arbitrary_high_precision_decimal_is_not_rounded(generated):
    api = ActivityAPI("meetings", "0.123456789012345678901234567890")
    with patch("requests.get", side_effect=api.get), patch(
        "requests.post", side_effect=api.post
    ):
        conn, _, _ = consumer("meetings", generated)
        with pytest.raises((ValueError, RuntimeError), match="decimal"):
            list(conn.read_table("meetings", {}, {"numeric_value_mode": "decimal"})[0])


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("number", [
    "NaN", "12.5", "0.5", "9223372036854775808", "-9223372036854775809",
])
def test_default_bigint_mode_preserves_legacy_values(generated, number):
    api = ActivityAPI("meetings", number)
    with patch("requests.get", side_effect=api.get), patch("requests.post", side_effect=api.post):
        conn, schema, _ = consumer("meetings", generated, numeric_value_mode=None)
        rows, _ = conn.read_table("meetings", {}, {})
        assert schema["properties"].dataType["custom_decimal_metric"].dataType == LongType()
        assert list(rows)[0]["properties"]["custom_decimal_metric"] == number


@pytest.mark.parametrize("generated", [False, True])
def test_search_cap_replays_boundary_timestamp_in_id_order(generated):
    api = ActivityAPI("meetings")
    with patch("requests.get", side_effect=api.get), patch("requests.post", side_effect=api.post):
        conn, _, _ = consumer("meetings", generated)
    records = [{"id": "7", "updatedAt": STAMP, "properties": {}}]
    fetch = Mock(side_effect=[(records, 10_000, None), (records, None, None), ([], None, None)])
    conn._fetch_incremental_batch = fetch
    conn.read_table_metadata = Mock(return_value={
        "property_names": [], "associations": [], "association_value_mode": "ids",
        "numeric_value_mode": "bigint", "cursor_property_field": "hs_lastmodifieddate",
    })
    rows, _ = conn._read_data(
        "meetings", checkpoint("2026-01-01T00:00:00.000Z"),
        incremental=True, table_options={"associations": ""},
    )
    assert list(rows)[0]["id"] == "7"
    assert fetch.call_args_list[0].args[5] is None
    assert fetch.call_args_list[1].args[5] == (STAMP, None)
    assert fetch.call_args_list[2].args[5] is None


@pytest.mark.parametrize("generated", [False, True])
def test_search_cap_resumes_when_checkpoint_filters_entire_page(generated):
    api = ActivityAPI("meetings")
    with patch("requests.get", side_effect=api.get), patch("requests.post", side_effect=api.post):
        conn, _, _ = consumer("meetings", generated)
    records = [{"id": "7", "updatedAt": STAMP, "properties": {}}]
    fetch = Mock(side_effect=[(records, 10_000, None), (records, None, None), ([], None, None)])
    conn._fetch_incremental_batch = fetch
    conn.read_table_metadata = Mock(return_value={
        "property_names": [], "associations": [], "association_value_mode": "ids",
        "numeric_value_mode": "bigint", "cursor_property_field": "hs_lastmodifieddate",
    })
    rows, _ = conn._read_data(
        "meetings", checkpoint(STAMP), incremental=True,
        table_options={"associations": ""},
    )
    assert list(rows) == []
    assert fetch.call_args_list[1].args[5] == (STAMP, None)
    assert fetch.call_args_list[2].args[5] is None


@pytest.mark.parametrize("generated", [False, True])
def test_record_cap_drains_the_complete_timestamp_group(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._init_ts = "2026-01-03T00:00:00.000Z"
    conn.read_table_metadata = Mock(return_value={
        "property_names": [], "associations": [], "association_value_mode": "ids",
        "numeric_value_mode": "bigint", "cursor_property_field": "hs_lastmodifieddate",
    })
    first_page = [
        {"id": "1", "updatedAt": STAMP, "properties": {}},
        {"id": "2", "updatedAt": STAMP, "properties": {}},
    ]
    second_page = [
        {"id": "3", "updatedAt": STAMP, "properties": {}},
        {"id": "4", "updatedAt": STAMP, "properties": {}},
    ]
    fetch = Mock(side_effect=[(first_page, "next", None), (second_page, None, None)])
    conn._fetch_incremental_batch = fetch

    rows, offset = conn._read_data(
        "meetings", checkpoint("2026-01-01T00:00:00.000Z"), incremental=True,
        table_options={"associations": "", "max_records_per_batch": "2"},
    )

    assert [row["id"] for row in rows] == ["1", "2", "3", "4"]
    assert offset == checkpoint(STAMP)
    assert fetch.call_count == 2


@pytest.mark.parametrize("generated", [False, True])
def test_search_cap_partial_timestamp_replays_from_id_offset(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._init_ts = "2026-01-03T00:00:00.000Z"
    conn.read_table_metadata = Mock(return_value={
        "property_names": [], "associations": [], "association_value_mode": "ids",
        "numeric_value_mode": "bigint", "cursor_property_field": "hs_lastmodifieddate",
    })
    initial_page = [{"id": "99", "updatedAt": STAMP, "properties": {}}]
    first_tie_page = [
        {"id": "1", "updatedAt": STAMP, "properties": {}},
        {"id": "2", "updatedAt": STAMP, "properties": {}},
    ]
    second_tie_page = [{"id": "3", "updatedAt": STAMP, "properties": {}}]
    fetch = Mock(side_effect=[
        (initial_page, 10_000, None),
        (first_tie_page, 10_000, None),
        (second_tie_page, None, None),
        ([], None, None),
    ])
    conn._fetch_incremental_batch = fetch
    start = checkpoint("2026-01-01T00:00:00.000Z")

    first_rows, first_offset = conn._read_data(
        "meetings", start, incremental=True,
        table_options={"associations": "", "max_records_per_batch": "2"},
    )
    second_rows, second_offset = conn._read_data(
        "meetings", first_offset, incremental=True,
        table_options={"associations": "", "max_records_per_batch": "2"},
    )

    assert [row["id"] for row in first_rows] == ["1", "2"]
    assert first_offset == {"updatedAt": STAMP, "updatedAtId": "2"}
    assert [row["id"] for row in second_rows] == ["3"]
    assert second_offset == checkpoint(STAMP)


def test_search_cap_uses_real_simulator_tie_break_and_watermark():
    conn = HubspotLakeflowConnect({"access_token": "test-only-token"})
    conn._init_ts = "2026-01-03T00:00:00.000Z"
    corpus = {"meetings": [
        {
            "id": str(identity),
            "createdAt": STAMP,
            "updatedAt": STAMP,
            "archived": False,
            "properties": {},
        }
        for identity in range(1, 10_002)
    ]}
    bodies = []

    def post(url, **kwargs):
        bodies.append(kwargs["json"])
        prep = Request("POST", url, json=kwargs["json"]).prepare()
        return serve_search(prep, None, corpus)

    conn.read_table_metadata = Mock(return_value={
        "property_names": [], "associations": [], "association_value_mode": "ids",
        "numeric_value_mode": "bigint", "cursor_property_field": "hs_lastmodifieddate",
    })
    with patch("requests.post", side_effect=post), patch("time.sleep"):
        rows, offset = conn._read_data(
            "meetings", checkpoint("2026-01-01T00:00:00.000Z"),
            incremental=True, table_options={"associations": ""},
        )
        rows = list(rows)
    assert len(rows) == 10_001
    assert rows[-1]["id"] == "10001"
    assert len(bodies) == 202
    assert all(len(body["sorts"]) == 1 for body in bodies)
    assert bodies[0]["sorts"][0]["propertyName"] == "hs_lastmodifieddate"
    assert bodies[100]["sorts"][0]["propertyName"] == "hs_object_id"
    assert bodies[200]["filterGroups"][0]["filters"][1]["operator"] == "GT"
    assert all(
        any(item["operator"] == "LTE" for item in group["filters"])
        for body in bodies for group in body["filterGroups"]
    )
    assert offset == checkpoint(STAMP)


@pytest.mark.parametrize("generated", [False, True])
def test_property_fetch_initializes_decimal_sanitization(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    response = Mock(status_code=200, json=lambda: {
        "results": [{"name": "amount", "type": "number"}]
    })
    with patch("requests.get", return_value=response):
        assert conn._get_object_properties("meetings") == [
            {"name": "amount", "type": "number"}
        ]
    assert conn._sanitize_properties(
        {"amount": "42.125"}, "meetings", ["amount"], "decimal"
    ) == {"amount": Decimal("42.125")}


@pytest.mark.parametrize("generated", [False, True])
def test_full_scan_cursor_is_capped_at_start_watermark(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._init_ts = "2026-01-01T00:00:00.000Z"
    future = {"id": "7", "updatedAt": "2027-01-01T00:00:00.000Z", "properties": {}}
    conn.read_table_metadata = Mock(return_value={
        "property_names": [], "associations": [], "association_value_mode": "ids",
        "numeric_value_mode": "bigint",
    })
    conn._fetch_full_refresh_batch = Mock(return_value=([future], None))
    rows, offset = conn._read_data("deals", {}, incremental=False, table_options={})
    assert len(list(rows)) == 1
    assert offset == checkpoint(conn._init_ts)


def test_activity_opt_ins_are_available_through_managed_ingestion():
    spec = Path(module.__file__).with_name("connector_spec.yaml").read_text()
    assert "calls_deletes" in spec
    assert "meetings_sync_mode" in spec
    assert "custom_object_deletes" in spec


def _contacts_reader(generated, options):
    if generated:
        registry = Mock()
        path = Path(module.__file__).with_name("_generated_hubspot_python_source.py")
        runpy.run_path(str(path))["register_lakeflow_source"](SimpleNamespace(dataSource=registry))
        source = registry.register.call_args.args[0](options)
        return source.simpleStreamReader(source.lakeflow_connect.get_table_schema(
            "contacts", options
        ))
    conn = HubspotLakeflowConnect(options)
    return LakeflowStreamReader(options, conn.get_table_schema("contacts", options), conn)


@pytest.mark.parametrize("generated", [False, True])
def test_legacy_checkpoint_inside_a_timestamp_group_resumes_the_group(generated):
    """A 0.2.0 checkpoint written mid-tie must not skip the rest of the tie.

    200 contacts share updatedAt=T. With max_records_per_batch=100, 0.2.0
    returned ids 1-100 and checkpointed {updatedAt: T}. 0.3.0 must re-read T
    by object ID (ids 1-100 once more, merged idempotently by primary key)
    and then read ids 101-200, instead of searching GT T.
    """
    tie = "2026-01-02T00:00:00.000Z"
    corpus = {"contacts": [
        {"id": str(identity), "createdAt": tie, "updatedAt": tie,
         "archived": False, "properties": {"lastmodifieddate": tie}}
        for identity in range(1, 201)
    ]}

    def get(url, **_kwargs):
        if url.endswith("/schemas"):
            return Mock(status_code=200, json=lambda: {"results": []})
        assert "/crm/properties/2026-09/contacts" in url, url
        properties = [{"name": "lastmodifieddate", "type": "datetime"}]
        return Mock(status_code=200, json=lambda: {"results": properties})

    def post(url, **kwargs):
        prep = Request("POST", url, json=kwargs["json"]).prepare()
        return serve_search(prep, None, corpus)

    options = {
        "access_token": "offline", "tableName": "contacts",
        "max_records_per_batch": "100", "associations": "",
    }
    legacy = {"updatedAt": tie}  # what 0.2.0 checkpointed after ids 1-100
    batches, offset = [], legacy
    with patch("requests.get", side_effect=get), patch("requests.post", side_effect=post), \
            patch("time.sleep"):
        stream = _contacts_reader(generated, options)
        for _ in range(5):
            rows, end = stream.read(offset)
            batches.append([row["id"] for row in rows])
            if end == offset:
                break
            offset = end
    read = [identity for batch in batches for identity in batch]
    assert set(map(int, read)) >= set(range(101, 201)), "0.3.0 skipped the rest of the tie"
    # The only repeat is the one idempotent re-read of ids 1-100.
    assert sorted(map(int, read)) == list(range(1, 201))
    assert [list(map(int, batch)) for batch in batches[:2]] == [
        list(range(1, 101)), list(range(101, 201)),
    ]
    assert offset == checkpoint(tie)
