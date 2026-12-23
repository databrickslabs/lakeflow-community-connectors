"""Tests for the ArcGIS Feature Service connector.

Two layers:

* ``TestArcgisConnector`` runs the shared ``LakeflowConnectTests`` contract
  suite against the simulator at ``source_simulator/specs/arcgis/`` (a city
  parks service with a cdc layer, an append layer and a cdc table), plus
  multi-batch reads on each cursor path. This is what CI runs.

* The module-level ``@responses.activate`` tests drive edge cases the fixed
  corpus can't: thousands of rows with one edit date, a server that caps pages
  below what the connector asked for, token handling, and option parsing.
  They reuse the simulator's ``run_query`` so the fake server has the same
  where / orderByFields semantics.
"""

import http.server
import json
import re
import threading
import time
from urllib.parse import parse_qs, urlsplit

from types import SimpleNamespace

import pytest
import requests
import responses

from databricks.labs.community_connector.source_simulator.specs.arcgis.handlers.feature_service import (  # noqa: E501
    run_query,
)
from databricks.labs.community_connector.source_simulator.modes import MODE_SIMULATE
from databricks.labs.community_connector.sources.arcgis import ArcgisLakeflowConnect
from databricks.labs.community_connector.sources.arcgis.arcgis import _sql_timestamp
from tests.unit.sources.test_suite import LakeflowConnectTests, _resolve_env_mode_for_simulator

SERVICE_URL = "https://services.example.com/arcgis/rest/services/Parks/FeatureServer"
BULK_EDIT_MS = 1736899200123  # shared by Park Assets rows 3-14 in the corpus


def _drain(connector, table, options, max_calls=50, start=None):
    """Call read_table until the offset stops changing. Returns (rows, offsets)."""
    offset, rows, offsets = start or {}, [], []
    for _ in range(max_calls):
        records, new_offset = connector.read_table(table, offset, options)
        rows.extend(records)
        if new_offset == offset:
            return rows, offsets
        offsets.append(new_offset)
        offset = new_offset
    raise AssertionError(f"{table} did not converge; offsets: {offsets}")


class TestArcgisConnector(LakeflowConnectTests):
    connector_class = ArcgisLakeflowConnect
    simulator_source = "arcgis"
    # The simulator never validates these. Keys match the connection
    # parameters in connector_spec.yaml.
    replay_config = {
        "service_url": SERVICE_URL,
        "token": "simulator-fake-token",
        "timeout": "30",
        "max_retries": "5",
    }

    _CORPUS_TESTS = frozenset({
        "test_lists_layers_and_tables_but_not_group_layers",
        "test_ingestion_type_follows_editor_tracking",
        "test_cdc_bulk_edit_reads_every_row_in_small_batches",
        "test_cdc_sub_millisecond_dates_read_every_row",
        "test_append_reads_server_capped_pages",
        "test_start_date_skips_older_rows_and_null_edit_dates",
        "test_dates_are_emitted_as_iso_utc",
        "test_geometry_as_geojson_or_esri",
    })

    @pytest.fixture(autouse=True)
    def _corpus_tests_run_in_simulate_mode(self, request):
        if (request.function.__name__ in self._CORPUS_TESTS
                and _resolve_env_mode_for_simulator(self.simulator_source) != MODE_SIMULATE):
            pytest.skip("asserts the simulator corpus; a live service holds other data")

    def test_lists_layers_and_tables_but_not_group_layers(self):
        assert self.connector.list_tables() == [
            "layer_0_park_assets",
            "layer_1_trails",
            "table_2_inspections",
        ]

    def test_ingestion_type_follows_editor_tracking(self):
        meta = {t: self.connector.read_table_metadata(t, {}) for t in self.connector.list_tables()}
        assert meta["layer_0_park_assets"] == {
            "primary_keys": ["OBJECTID"],
            "cursor_field": "last_edited_date",
            "ingestion_type": "cdc",
        }
        assert meta["layer_1_trails"]["ingestion_type"] == "append"
        assert meta["table_2_inspections"]["cursor_field"] == "EditDate"

    def test_cdc_bulk_edit_reads_every_row_in_small_batches(self):
        """Rows 3-14 share one edit date; 4-row batches must still page through them."""
        options = {"max_records_per_batch": "4", "page_size": "4"}
        rows, offsets = _drain(ArcgisLakeflowConnect(self.config), "layer_0_park_assets", options)

        oids = [r["OBJECTID"] for r in rows]
        # Every corpus row once, including the two with no edit date, and
        # none of the future-dated rows the simulator adds past the cap.
        assert sorted(oids) == list(range(1, 25))
        assert len(oids) == len(set(oids))
        # The first two batches both end inside the bulk edit: same cursor,
        # growing OBJECTID tiebreaker. The first batch holds the two null-date
        # rows and two bulk-edit rows, as pages ask only for the rows the batch
        # has room for.
        assert offsets[0] == {"mode": "cdc", "phase": "edits", "cursor": BULK_EDIT_MS, "oid": 4}
        assert offsets[1] == {"mode": "cdc", "phase": "edits", "cursor": BULK_EDIT_MS, "oid": 8}

    def test_cdc_sub_millisecond_dates_read_every_row(self):
        """Inspections emulates ArcGIS Online: rows 4-7 share a reported
        millisecond, and their hidden sub-millisecond order runs against OBJECTID."""
        options = {"max_records_per_batch": "2", "page_size": "2"}
        rows, _ = _drain(ArcgisLakeflowConnect(self.config), "table_2_inspections", options)
        assert sorted(r["ObjectId"] for r in rows) == list(range(1, 9))

    def test_append_reads_server_capped_pages(self):
        """Trails: maxRecordCount 4, no supportsPagination, 5-record batches."""
        rows, offsets = _drain(
            ArcgisLakeflowConnect(self.config), "layer_1_trails", {"max_records_per_batch": "5"}
        )
        assert [r["OBJECTID"] for r in rows] == [100 + i * 3 for i in range(1, 11)]
        # Two full server pages (8 rows) in the first batch, the rest after.
        assert offsets == [{"mode": "append", "oid": 124}, {"mode": "append", "oid": 130}]

    def test_start_date_skips_older_rows_and_null_edit_dates(self):
        start = BULK_EDIT_MS + 1
        rows, _ = _drain(
            ArcgisLakeflowConnect(self.config), "layer_0_park_assets", {"start_date": str(start)}
        )
        assert sorted(r["OBJECTID"] for r in rows) == list(range(15, 25))

    def test_dates_are_emitted_as_iso_utc(self):
        records, _ = self.connector.read_table("table_2_inspections", {}, {})
        first = next(iter(records))
        assert first["EditDate"].endswith("+00:00")
        assert first["InspectedAt"] == "2025-03-01T09:30:00.000+11:00"

    def test_geometry_as_geojson_or_esri(self):
        records, _ = self.connector.read_table("layer_0_park_assets", {}, {})
        geom = json.loads(next(iter(records))["geometry"])
        assert geom["type"] == "Point"

        records, _ = self.connector.read_table(
            "layer_0_park_assets", {}, {"geometry_format": "esri"}
        )
        assert set(json.loads(next(iter(records))["geometry"])) == {"x", "y"}

        schema = self.connector.get_table_schema("layer_0_park_assets", {"return_geometry": False})
        assert "geometry" not in schema.fieldNames()


# ---------------------------------------------------------------------------
# responses-backed tests
# ---------------------------------------------------------------------------

HOST_URL = "https://gis.example.org/arcgis/rest/services/Assets/FeatureServer"


def _layer_info(maxrec=1000, edit_tracking=True, pagination=True):
    fields = [
        {"name": "OBJECTID", "type": "esriFieldTypeOID", "nullable": False},
        {"name": "Name", "type": "esriFieldTypeString"},
    ]
    info = {
        "id": 0,
        "name": "Assets",
        "geometryType": "esriGeometryPoint",
        "objectIdField": "OBJECTID",
        "maxRecordCount": maxrec,
        "advancedQueryCapabilities": {"supportsPagination": pagination, "supportsOrderBy": True},
        "fields": fields,
    }
    if edit_tracking:
        fields.append({"name": "EditDate", "type": "esriFieldTypeDate"})
        info["editFieldsInfo"] = {"editDateField": "EditDate"}
    return info


def _rows(n, edit_ms=None):
    return [
        {
            "attributes": {"OBJECTID": i, "Name": f"asset {i}", "EditDate": edit_ms},
            "geometry": {"type": "Point", "coordinates": [1.0, 2.0]},
        }
        for i in range(1, n + 1)
    ]


def _query_params(request):
    return parse_qs(urlsplit(request.url).query)


def _page_queries(calls):
    """The /query calls that read rows, without the append path's OBJECTID ceiling probe."""
    return [c for c in calls if "DESC" not in _query_params(c).get("orderByFields", [""])[0]]


def _fake_service(rows, info, *, server_info=None, on_query=None):
    """Register a one-layer service. ``server_info`` is what the server pages by
    when it differs from what the layer metadata advertises. ``on_query(body,
    params)`` returns the body the server sends instead."""
    calls = []
    responses.add(
        responses.GET,
        HOST_URL,
        json={"layers": [{"id": 0, "name": "Assets"}], "tables": []},
    )
    responses.add(responses.GET, f"{HOST_URL}/0", json=info)

    def query(request):
        calls.append(request)
        params = {k: v[-1] for k, v in parse_qs(urlsplit(request.url).query).items()}
        body = run_query(rows, server_info or info, params)
        if on_query:
            body = on_query(body, params)
        return 200, {}, json.dumps(body)

    responses.add_callback(responses.GET, re.compile(re.escape(f"{HOST_URL}/0/query")), query)
    return calls


@responses.activate
def test_reviewer_case_3000_rows_one_edit_date():
    """3000 rows with one EditDate and 2000-row batches: every row arrives once."""
    _fake_service(_rows(3000, edit_ms=1699999999999), _layer_info())
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL})
    rows, offsets = _drain(connector, "layer_0_assets", {"max_records_per_batch": "2000"})
    assert sorted(r["OBJECTID"] for r in rows) == list(range(1, 3001))
    # A checkpoint inside the shared edit time carries the OBJECTID.
    assert offsets == [
        {"mode": "cdc", "phase": "edits", "cursor": 1699999999999, "oid": 2000},
        {"mode": "cdc", "phase": "edits", "cursor": connector._drained_checkpoint, "oid": None},
    ]


@responses.activate
def test_enterprise_dates_reported_to_the_second():
    """Found live on an ArcGIS Enterprise layer (Wildfire lines): edit dates are
    reported to the whole second but stored with fractions, so a 1 ms window on
    the reported value matches nothing and the read looped."""
    info = {**_layer_info(maxrec=10), "_simulator_sub_ms_dates": True}
    rows = _rows(30, edit_ms=1782135343000) + [
        {"attributes": {"OBJECTID": 30 + i, "Name": "later", "EditDate": 1782135343000 + i * 1000},
         "geometry": None}
        for i in range(1, 6)
    ]
    for row in rows:  # hidden fractions of a second, against OBJECTID order
        row["_sub_ms"] = 999 - row["attributes"]["OBJECTID"] * 10
    one_ms = run_query(rows, info, {"where": (
        f"EditDate >= {_sql_timestamp(1782135343000)} AND EditDate < {_sql_timestamp(1782135343001)}"
    )})
    assert one_ms["features"] == [], "fake server must reproduce the live 1 ms miss"

    _fake_service(rows, info)
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL})
    got, _ = _drain(connector, "layer_0_assets", {"max_records_per_batch": "20"})
    assert sorted(r["OBJECTID"] for r in got) == list(range(1, 36))


@responses.activate
def test_arcgis_online_sub_millisecond_edit_dates():
    """Found live on an ArcGIS Online hosted layer: edit dates are stored below
    the millisecond JSON reports, so ``EditDate = <reported ms>`` matches nothing
    and rows sharing a millisecond can sort out of OBJECTID order. That layer
    had 860 of 873 rows in one millisecond."""
    info = {**_layer_info(maxrec=100), "_simulator_sub_ms_dates": True}
    rows = _rows(860, edit_ms=1785869970994) + [
        {"attributes": {"OBJECTID": 860 + i, "Name": "later", "EditDate": 1785869970994 + i * 1000},
         "geometry": None}
        for i in range(1, 14)
    ]
    for row in rows[:860]:  # precise order runs against OBJECTID inside the millisecond
        row["_sub_ms"] = 1 - row["attributes"]["OBJECTID"] / 1000
    eq = run_query(rows, info, {"where": f"EditDate = {_sql_timestamp(1785869970994)}"})
    assert eq["features"] == [], "fake server must reproduce the live equality miss"

    _fake_service(rows, info)
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL})
    got, _ = _drain(connector, "layer_0_assets", {"max_records_per_batch": "250"})
    assert sorted(r["OBJECTID"] for r in got) == list(range(1, 874))


@pytest.mark.parametrize("edit_tracking", [True, False])
@responses.activate
def test_reviewer_case_server_limit_below_request_geojson(edit_tracking):
    """The server pages at 500 although the layer metadata gives no limit, and
    GeoJSON reports exceededTransferLimit only under ``properties``."""
    info = _layer_info(maxrec=None, edit_tracking=edit_tracking)

    def only_properties_flag(body, _params):
        body.pop("exceededTransferLimit", None)
        return body

    _fake_service(
        _rows(1200, edit_ms=1700000000000),
        info,
        server_info={**info, "maxRecordCount": 500},
        on_query=only_properties_flag,
    )
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL})
    rows, _ = _drain(connector, "layer_0_assets", {})
    assert sorted(r["OBJECTID"] for r in rows) == list(range(1, 1201))


@responses.activate
def test_token_is_a_header_and_table_options_cannot_redirect_it():
    calls = _fake_service(_rows(3), _layer_info(edit_tracking=False))
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL, "token": "conn-secret"})
    hostile = {"service_url": "https://attacker.example.net/FeatureServer", "token": "x"}
    records, _ = connector.read_table("layer_0_assets", {}, hostile)
    assert len(list(records)) == 3

    for call in responses.calls:
        assert call.request.url.startswith(HOST_URL)
        assert "token" not in parse_qs(urlsplit(call.request.url).query)
        assert call.request.headers["X-Esri-Authorization"] == "Bearer conn-secret"
    assert calls


@responses.activate
def test_token_errors_are_reported_clearly():
    responses.add(
        responses.GET,
        HOST_URL,
        json={"error": {"code": 498, "message": "Invalid Token", "details": []}},
    )
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL, "token": "expired"})
    with pytest.raises(PermissionError, match="invalid or expired"):
        connector.list_tables()


def test_transient_errors_are_retried():
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL, "max_retries": "3"})
    retry = connector._session.get_adapter(HOST_URL).max_retries
    assert retry.total == 3
    assert set(retry.status_forcelist) == {429, 500, 502, 503, 504}
    assert retry.respect_retry_after_header


def test_service_url_is_required():
    with pytest.raises(ValueError, match="service_url"):
        ArcgisLakeflowConnect({})


@responses.activate
def test_json_typed_table_configs_are_accepted():
    """tableConfigs keep JSON types, e.g. ``"return_geometry": false``."""
    _fake_service(_rows(2), _layer_info())
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL})
    options = {"return_geometry": False, "max_records_per_batch": 10}
    assert "geometry" not in connector.get_table_schema("layer_0_assets", options).fieldNames()
    assert connector.read_table_metadata("layer_0_assets", options)["ingestion_type"] == "cdc"


@responses.activate
def test_start_date_accepts_iso_and_rejects_garbage():
    calls = _fake_service(_rows(2, edit_ms=1704067200000), _layer_info())
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL})

    records, _ = connector.read_table("layer_0_assets", {}, {"start_date": "2024-01-01"})
    assert len(list(records)) == 2
    where = parse_qs(urlsplit(calls[-1].url).query)["where"][0]
    assert "TIMESTAMP '2024-01-01 00:00:00.000'" in where

    with pytest.raises(ValueError, match="start_date"):
        connector.read_table("layer_0_assets", {}, {"start_date": "last tuesday"})
    with pytest.raises(ValueError, match="cursor"):
        connector.read_table(
            "layer_0_assets", {"mode": "cdc", "phase": "edits", "cursor": "2024-01-01", "oid": 1}, {}
        )


@responses.activate
def test_lookback_rereads_window_once_per_instance():
    recent = int(time.time() * 1000) - 10_000  # inside the 60 s lookback window
    _fake_service(_rows(5, edit_ms=recent), _layer_info())
    options = {"lookback_ms": "60000"}

    first_run = ArcgisLakeflowConnect({"service_url": HOST_URL})
    _, offsets = _drain(first_run, "layer_0_assets", options)
    checkpoint = offsets[-1]

    # A new trigger re-reads the window once and ends at its own start time,
    # so the re-read rows are committed; the next call converges.
    second_run = ArcgisLakeflowConnect({"service_url": HOST_URL})
    records, offset = second_run.read_table("layer_0_assets", checkpoint, options)
    assert len(list(records)) == 5
    assert offset == {"mode": "cdc", "phase": "edits", "cursor": second_run._drained_checkpoint, "oid": None}
    records, again = second_run.read_table("layer_0_assets", offset, options)
    assert list(records) == [] and again == offset


@responses.activate
def test_checkpoint_past_run_start_moves_back_to_the_drained_checkpoint():
    _fake_service(_rows(3, edit_ms=1700000000000), _layer_info())
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL})
    ahead = {"mode": "cdc", "phase": "edits", "cursor": connector._init_time + 1, "oid": 7}
    records, offset = connector.read_table("layer_0_assets", ahead, {})
    assert list(records) == []
    assert offset == {"mode": "cdc", "phase": "edits",
                      "cursor": connector._drained_checkpoint, "oid": None}
    records, again = connector.read_table("layer_0_assets", offset, {})
    assert list(records) == [] and again == offset


@responses.activate
def test_only_objectid_is_non_nullable():
    """Found live: Shape__Area is declared nullable=false but is null for
    features without geometry, which made Spark fail reading the column."""
    info = _layer_info(edit_tracking=False)
    info["fields"].append({"name": "Shape__Area", "type": "esriFieldTypeDouble", "nullable": False})
    _fake_service(_rows(1), info)
    schema = ArcgisLakeflowConnect({"service_url": HOST_URL}).get_table_schema("layer_0_assets", {})
    assert {f.name: f.nullable for f in schema.fields} == {
        "OBJECTID": False,
        "Name": True,
        "Shape__Area": True,
        "geometry": True,
    }


@responses.activate
def test_layer_without_order_by_support_is_rejected():
    info = _layer_info()
    info["advancedQueryCapabilities"]["supportsOrderBy"] = False
    _fake_service(_rows(1), info)
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL})
    with pytest.raises(ValueError, match="orderByFields"):
        connector.read_table_metadata("layer_0_assets", {})


def test_sql_timestamp_keeps_milliseconds():
    assert _sql_timestamp(1796783345123) == "TIMESTAMP '2026-12-09 02:29:05.123'"
    assert _sql_timestamp(-1) == "TIMESTAMP '1969-12-31 23:59:59.999'"


def test_sanitize_name():
    sanitize = ArcgisLakeflowConnect._sanitize_name
    assert sanitize("My Layer") == "my_layer"
    assert sanitize("Layer.Name.123") == "layer_name_123"
    assert sanitize("Multiple___Underscores") == "multiple_underscores"
    assert sanitize("  ") == "unnamed"


@pytest.mark.parametrize(
    "first_tracking, offset_from_first_run",
    [(False, {"mode": "append", "oid": 3}), (True, {"mode": "cdc", "phase": "edits", "cursor": None, "oid": None})],
)
@responses.activate
def test_ingestion_mode_change_asks_for_full_refresh(first_tracking, offset_from_first_run):
    _fake_service(_rows(3, edit_ms=1700000000000), _layer_info(edit_tracking=not first_tracking))
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL})
    with pytest.raises(ValueError, match="full refresh"):
        connector.read_table("layer_0_assets", offset_from_first_run, {})


@responses.activate
def test_error_body_with_http_200_is_retried(monkeypatch):
    sleeps = []
    monkeypatch.setattr("time.sleep", sleeps.append)
    timeout_body = {"error": {"code": 504, "message": "Timeout", "details": []}}
    responses.add(responses.GET, HOST_URL, json=timeout_body)
    responses.add(responses.GET, HOST_URL, json=timeout_body)
    responses.add(responses.GET, HOST_URL, json={"layers": [{"id": 0, "name": "Assets"}]})
    assert ArcgisLakeflowConnect({"service_url": HOST_URL}).list_tables() == ["layer_0_assets"]
    assert sleeps == [1, 2]


@responses.activate
def test_error_body_retries_stop_at_max_retries(monkeypatch):
    monkeypatch.setattr("time.sleep", lambda s: None)
    for _ in range(3):
        responses.add(responses.GET, HOST_URL, json={"error": {"code": 503, "message": "Busy"}})
    with pytest.raises(RuntimeError, match="503 Busy"):
        ArcgisLakeflowConnect({"service_url": HOST_URL, "max_retries": "2"}).list_tables()
    assert len(responses.calls) == 3


@responses.activate
def test_query_error_body_raises_instead_of_reading_as_empty():
    _fake_service(_rows(3, edit_ms=1700000000000), _layer_info(),
                  on_query=lambda body, _params: {"error": {"code": 400, "message": "Unable to complete operation."}})
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL})
    with pytest.raises(RuntimeError, match="400 Unable to complete operation"):
        connector.read_table("layer_0_assets", {}, {})


@responses.activate
def test_http_error_with_non_json_body_raises():
    responses.add(responses.GET, HOST_URL, body="<html>Bad gateway</html>", status=500)
    with pytest.raises(RuntimeError, match="HTTP 500"):
        ArcgisLakeflowConnect({"service_url": HOST_URL}).list_tables()


@responses.activate
def test_redirects_are_not_followed_with_the_token():
    responses.add(responses.GET, HOST_URL, status=302, headers={"Location": "https://elsewhere.example.net/fs"})
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL, "token": "conn-secret"})
    with pytest.raises(RuntimeError, match="elsewhere.example.net"):
        connector.list_tables()
    assert [c.request.url.split("?")[0] for c in responses.calls] == [HOST_URL]


def test_token_requires_https():
    with pytest.raises(ValueError, match="https"):
        ArcgisLakeflowConnect({"service_url": "http://gis.example.org/arcgis/rest/services/A/FeatureServer", "token": "t"})
    plain = ArcgisLakeflowConnect({"service_url": "http://gis.example.org/arcgis/rest/services/A/FeatureServer"})
    assert plain._session.get_adapter("http://gis.example.org").max_retries.total == 5


@pytest.mark.parametrize(
    "time_reference, expected",
    [
        (None, "cdc"),
        ({"timeZone": "UTC", "timeZoneIANA": "Etc/UTC"}, "cdc"),
        ({"timeZone": "Eastern Standard Time", "respectsDaylightSaving": True}, "append"),
        ({"timeZone": "UTC", "timeZoneIANA": "Australia/Melbourne"}, "append"),
    ],
)
@responses.activate
def test_cdc_needs_utc_edit_dates(time_reference, expected):
    info = _layer_info()
    if time_reference:
        info["dateFieldsTimeReference"] = time_reference
    _fake_service(_rows(1, edit_ms=1700000000000), info)
    meta = ArcgisLakeflowConnect({"service_url": HOST_URL}).read_table_metadata("layer_0_assets", {})
    assert meta["ingestion_type"] == expected


@responses.activate
def test_date_field_without_editor_tracking_is_not_a_cursor():
    info = _layer_info(edit_tracking=False)
    info["fields"].append({"name": "modified_date", "type": "esriFieldTypeDate"})
    _fake_service(_rows(1), info)
    meta = ArcgisLakeflowConnect({"service_url": HOST_URL}).read_table_metadata("layer_0_assets", {})
    assert meta["ingestion_type"] == "append"


@responses.activate
def test_lookback_window_is_read_in_batches():
    recent = int(time.time() * 1000) - 30_000
    rows = [
        {"attributes": {"OBJECTID": i, "Name": f"a{i}", "EditDate": recent + i}, "geometry": None}
        for i in range(1, 31)
    ]
    batch, page = 10, 5
    _fake_service(rows, _layer_info(maxrec=page))
    options = {"lookback_ms": "60000", "max_records_per_batch": str(batch)}
    first_run = ArcgisLakeflowConnect({"service_url": HOST_URL})
    _, offsets = _drain(first_run, "layer_0_assets", options)

    second_run = ArcgisLakeflowConnect({"service_url": HOST_URL})
    offset, batches = offsets[-1], []
    for _ in range(20):
        records, new = second_run.read_table("layer_0_assets", offset, options)
        batches.append([r["OBJECTID"] for r in records])
        if new == offset:
            break
        offset = new
    assert len([b for b in batches if b]) >= 3
    assert max(len(b) for b in batches) <= batch
    assert sorted(oid for b in batches for oid in b) == list(range(1, 31))


def _batch_sizes(connector, table, options):
    offset, sizes = {}, []
    for _ in range(50):
        records, new = connector.read_table(table, offset, options)
        sizes.append(len(list(records)))
        if new == offset:
            return sizes
        offset = new
    raise AssertionError(f"{table} did not converge")


@responses.activate
@pytest.mark.parametrize("edit_tracking", [True, False], ids=["cdc", "append"])
def test_every_batch_stays_within_max_records_per_batch(edit_tracking):
    rows = _rows(10, edit_ms=None)
    for i, row in enumerate(rows):
        row["attributes"]["EditDate"] = 1700000000000 + i * 5_000 if edit_tracking else None
    _fake_service(rows, _layer_info(maxrec=2000, edit_tracking=edit_tracking))
    sizes = _batch_sizes(ArcgisLakeflowConnect({"service_url": HOST_URL}), "layer_0_assets",
                         {"max_records_per_batch": "3"})
    assert sum(sizes) == 10
    assert max(sizes) <= 3


@responses.activate
def test_start_date_still_bounds_reads_after_the_first_run():
    """The drained checkpoint trails the run start by a minute, so it can fall
    before ``start_date``; rows edited before ``start_date`` stay unread."""
    first_run = ArcgisLakeflowConnect({"service_url": HOST_URL})
    start_date = first_run._init_time - 30_000
    rows = [
        {"attributes": {"OBJECTID": 1, "Name": "before", "EditDate": start_date - 15_000}, "geometry": None},
        {"attributes": {"OBJECTID": 2, "Name": "after", "EditDate": start_date + 10_000}, "geometry": None},
    ]
    _fake_service(rows, _layer_info())
    options = {"start_date": str(start_date)}
    got, offsets = _drain(first_run, "layer_0_assets", options)
    again, _ = _drain(ArcgisLakeflowConnect({"service_url": HOST_URL}), "layer_0_assets", options,
                      start=offsets[-1])
    assert [r["OBJECTID"] for r in got] == [2]
    assert [r["OBJECTID"] for r in again] == [2]


@responses.activate
def test_page_size_defaults_to_layer_max_record_count():
    calls = _fake_service(_rows(3), _layer_info(maxrec=2000, edit_tracking=False))
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL})
    connector.read_table("layer_0_assets", {}, {})
    connector.read_table("layer_0_assets", {}, {"page_size": "3"})
    sizes = [_query_params(c).get("resultRecordCount", [None])[0] for c in _page_queries(calls)]
    assert sizes[0] == "2000" and set(sizes[1:]) == {"3"}


@responses.activate
def test_renamed_layer_keeps_resolving_by_id():
    _fake_service(_rows(2), _layer_info(edit_tracking=False))
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL})
    for name in ("layer_0_assets", "layer_0_old_name", "layer_0"):
        assert connector.read_table_metadata(name, {})["primary_keys"] == ["OBJECTID"]
    for name in ("layer_9_assets", "table_0_assets"):
        with pytest.raises(ValueError, match="Unknown ArcGIS table"):
            connector.read_table_metadata(name, {})


@responses.activate
def test_start_objectid_skips_lower_ids():
    _fake_service(_rows(10), _layer_info(edit_tracking=False))
    rows, _ = _drain(ArcgisLakeflowConnect({"service_url": HOST_URL}), "layer_0_assets",
                     {"start_objectid": "6"})
    assert sorted(r["OBJECTID"] for r in rows) == [7, 8, 9, 10]


@responses.activate
def test_out_sr_is_sent_only_when_set():
    calls = _fake_service(_rows(2), _layer_info(edit_tracking=False))
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL})
    connector.read_table("layer_0_assets", {}, {"out_sr": "4326"})
    connector.read_table("layer_0_assets", {}, {"out_sr": "native"})
    out_srs = [_query_params(c).get("outSR", [None])[0] for c in _page_queries(calls)]
    assert out_srs == ["4326", None]


@responses.activate
def test_where_with_or_and_out_fields():
    _fake_service(_rows(6, edit_ms=1700000000000), _layer_info())
    options = {"where": "Name = 'asset 2' OR Name = 'asset 5'", "out_fields": "Name"}
    rows, _ = _drain(ArcgisLakeflowConnect({"service_url": HOST_URL}), "layer_0_assets", options)
    assert sorted(r["OBJECTID"] for r in rows) == [2, 5]
    assert {k for r in rows for k in r} == {"OBJECTID", "Name", "EditDate", "geometry"}


@responses.activate
def test_null_edit_dates_span_several_batches():
    rows = _rows(25) + [
        {"attributes": {"OBJECTID": 25 + i, "Name": "edited", "EditDate": 1700000000000 + i}, "geometry": None}
        for i in range(1, 6)
    ]
    _fake_service(rows, _layer_info(maxrec=4))
    got, offsets = _drain(ArcgisLakeflowConnect({"service_url": HOST_URL}), "layer_0_assets",
                          {"max_records_per_batch": "8"})
    assert sorted(r["OBJECTID"] for r in got) == list(range(1, 31))
    assert [o["phase"] for o in offsets[:3]] == ["nulls", "nulls", "nulls"]


def test_corpus_test_list_names_real_tests():
    missing = TestArcgisConnector._CORPUS_TESTS - {
        name for name in dir(TestArcgisConnector) if name.startswith("test_")
    }
    assert not missing


@responses.activate
def test_late_edit_before_run_start_is_read_by_next_run():
    ten_min_ago = int(time.time() * 1000) - 600_000
    rows = _rows(3, edit_ms=ten_min_ago)
    _fake_service(rows, _layer_info())
    first_run = ArcgisLakeflowConnect({"service_url": HOST_URL})
    _, offsets = _drain(first_run, "layer_0_assets", {})

    rows.append({"attributes": {"OBJECTID": 4, "Name": "late", "EditDate": first_run._init_time - 5_000},
                 "geometry": None})
    second_run = ArcgisLakeflowConnect({"service_url": HOST_URL})
    offset, seen = offsets[-1], []
    for _ in range(10):
        records, new = second_run.read_table("layer_0_assets", offset, {})
        seen += [r["OBJECTID"] for r in records]
        if new == offset:
            break
        offset = new
    assert 4 in seen


@responses.activate
def test_full_lookback_batch_ending_at_the_checkpoint_keeps_reading():
    checkpoint = int(time.time() * 1000) - 600_000
    rows = (
        [{"attributes": {"OBJECTID": i, "Name": "window", "EditDate": checkpoint - 50 + 10 * i},
          "geometry": None} for i in range(1, 5)]
        + [{"attributes": {"OBJECTID": i, "Name": "at", "EditDate": checkpoint}, "geometry": None}
           for i in (5, 6, 7)]
        + [{"attributes": {"OBJECTID": i, "Name": "after", "EditDate": checkpoint + 5_000},
            "geometry": None} for i in (8, 9)]
    )
    _fake_service(rows, _layer_info(maxrec=5))
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL})
    # The lookback batch fills (rows 1-4, then 5 and 6) exactly at this offset.
    offset = {"mode": "cdc", "phase": "edits", "cursor": checkpoint, "oid": 6}
    options = {"lookback_ms": "60000", "max_records_per_batch": "6"}
    seen = []
    for _ in range(10):
        records, new = connector.read_table("layer_0_assets", offset, options)
        seen += [r["OBJECTID"] for r in records]
        if new == offset:
            break
        offset = new
    assert {7, 8, 9} <= set(seen)


@responses.activate
def test_checkpoint_never_passes_the_run_start():
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL})
    just_before_start = connector._init_time - 200
    _fake_service(_rows(3, edit_ms=just_before_start), _layer_info(maxrec=2))
    _, offset = connector.read_table("layer_0_assets", {}, {"max_records_per_batch": "3"})
    assert offset["cursor"] <= connector._init_time
    _, offsets = _drain(connector, "layer_0_assets", {"max_records_per_batch": "3"})
    assert offsets[-1] == {"mode": "cdc", "phase": "edits",
                           "cursor": connector._drained_checkpoint, "oid": None}


@responses.activate
def test_checkpoint_inside_the_last_minute_reads_to_the_run_start():
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL})
    start = connector._init_time - 50_000
    rows = [
        {"attributes": {"OBJECTID": i, "Name": "late", "EditDate": start + i * 5_000},
         "geometry": None}
        for i in range(1, 8)
    ]
    _fake_service(rows, _layer_info())
    offset = {"mode": "cdc", "phase": "edits", "cursor": start, "oid": None}
    got, offsets = _drain(connector, "layer_0_assets", {"max_records_per_batch": "2"}, start=offset)
    assert sorted(r["OBJECTID"] for r in got) == list(range(1, 8))
    assert offsets[-1] == {"mode": "cdc", "phase": "edits",
                           "cursor": connector._drained_checkpoint, "oid": None}


def _ignoring_where(rows, info, order_by):
    """A server that drops ``where`` on queries ordered by ``order_by``."""
    def on_query(body, params):
        if params.get("orderByFields") == order_by:
            return run_query(rows, info, {**params, "where": "1=1"})
        return body
    return on_query


@responses.activate
def test_append_read_stops_when_the_service_ignores_where():
    rows, info = _rows(5), _layer_info(edit_tracking=False)
    _fake_service(rows, info, on_query=_ignoring_where(rows, info, "OBJECTID ASC"))
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL})
    options = {"max_records_per_batch": "2"}
    _, offset = connector.read_table("layer_0_assets", {}, options)
    with pytest.raises(RuntimeError, match="do not advance the keyset"):
        connector.read_table("layer_0_assets", offset, options)


@responses.activate
def test_cdc_bucket_read_stops_when_the_service_ignores_where():
    rows, info = _rows(5, edit_ms=1700000000000), _layer_info(maxrec=2)
    _fake_service(rows, info, on_query=_ignoring_where(rows, info, "OBJECTID ASC"))
    with pytest.raises(RuntimeError, match="returned OBJECTID 1 after 2"):
        ArcgisLakeflowConnect({"service_url": HOST_URL}).read_table(
            "layer_0_assets", {}, {"start_date": "1700000000000"}
        )


@responses.activate
def test_cdc_dates_reported_coarser_than_a_second_raise():
    """The layer stores 30 s more than it reports, so a scan from a later time
    returns rows that appear to be before it."""
    info = {**_layer_info(), "_simulator_sub_ms_dates": True}
    rows = _rows(3, edit_ms=1700000000000)
    for row in rows:
        row["_sub_ms"] = 30_000
    _fake_service(rows, info)
    with pytest.raises(RuntimeError, match="more coarsely than 1000 ms"):
        ArcgisLakeflowConnect({"service_url": HOST_URL}).read_table(
            "layer_0_assets", {}, {"start_date": str(1700000000000 + 10_000)}
        )


@responses.activate
def test_append_read_stops_although_rows_keep_arriving():
    rows = _rows(5)

    def insert_a_row(body, _params):
        rows.append({"attributes": {"OBJECTID": 100 + len(rows), "Name": "new"}, "geometry": None})
        return body

    _fake_service(rows, _layer_info(edit_tracking=False), on_query=insert_a_row)
    got, _ = _drain(ArcgisLakeflowConnect({"service_url": HOST_URL}), "layer_0_assets",
                    {"max_records_per_batch": "2"})
    assert sorted(r["OBJECTID"] for r in got) == [1, 2, 3, 4, 5]


def test_retry_after_is_capped_at_a_minute():
    from urllib3.response import HTTPResponse
    retry = ArcgisLakeflowConnect({"service_url": HOST_URL})._session.get_adapter(HOST_URL).max_retries
    for header, expected in (("3600", 60), ("5", 5)):
        response = HTTPResponse(body=b"", headers={"Retry-After": header}, status=429)
        assert retry.get_retry_after(response) == expected


def test_adapter_and_error_body_retries_share_one_budget(monkeypatch):
    monkeypatch.setattr("time.sleep", lambda s: None)
    connector = ArcgisLakeflowConnect({"service_url": HOST_URL, "max_retries": "3"})
    gets = []

    def busy(*_args, **_kwargs):
        response = requests.Response()
        response.status_code = 200
        response._content = b'{"error": {"code": 503, "message": "busy"}}'
        # The first request already used one adapter retry.
        response.raw = SimpleNamespace(retries=SimpleNamespace(history=("503",) if not gets else ()))
        gets.append(response)
        return response

    monkeypatch.setattr(connector._session, "get", busy)
    with pytest.raises(RuntimeError, match="503 busy"):
        connector.list_tables()
    assert len(gets) == 3


def test_error_body_backoff_is_capped_at_a_minute(monkeypatch):
    sleeps = []
    monkeypatch.setattr("time.sleep", sleeps.append)
    with responses.RequestsMock() as mock:
        mock.add(responses.GET, HOST_URL, json={"error": {"code": 503, "message": "busy"}})
        with pytest.raises(RuntimeError, match="503 busy"):
            ArcgisLakeflowConnect({"service_url": HOST_URL, "max_retries": "8"}).list_tables()
    assert len(sleeps) == 8 and max(sleeps) == 60


def test_max_retries_is_one_limit_across_error_bodies_and_http_errors(monkeypatch):
    """A real local server, so urllib3's own retries run: two HTTP 200 error
    bodies spend the whole budget, and the HTTP 503 after them is not retried."""
    monkeypatch.setattr("time.sleep", lambda s: None)
    replies = [(200, b'{"error": {"code": 503, "message": "busy"}}')] * 2 + [(503, b"down")] * 5
    seen = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            status, body = replies[min(len(seen), len(replies) - 1)]
            seen.append(status)
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        url = f"http://127.0.0.1:{server.server_port}/arcgis/rest/services/Assets/FeatureServer"
        with pytest.raises(RuntimeError, match="HTTP 503"):
            ArcgisLakeflowConnect({"service_url": url, "max_retries": "2"}).list_tables()
    finally:
        server.shutdown()
    assert seen == [200, 200, 503]


def test_transport_retry_warning_names_the_url_and_wait(monkeypatch, caplog):
    from urllib3.response import HTTPResponse
    monkeypatch.setattr("urllib3.util.retry.time.sleep", lambda s: None)
    retry = ArcgisLakeflowConnect({"service_url": HOST_URL})._session.get_adapter(HOST_URL).max_retries
    response = HTTPResponse(body=b"", headers={"Retry-After": "7"}, status=503)
    retry = retry.increment(method="GET", url="/arcgis/rest/services/x/FeatureServer/0/query?where=1%3D1",
                            response=response)
    with caplog.at_level("WARNING", logger="databricks.labs.community_connector.sources.arcgis.arcgis"):
        retry.sleep(response)
    message = caplog.records[-1].getMessage()
    assert "/FeatureServer/0/query failed (HTTP 503); retrying in 7 s" in message
    assert "where=" not in message


@responses.activate
def test_retries_are_logged(monkeypatch, caplog):
    monkeypatch.setattr("time.sleep", lambda s: None)
    responses.add(responses.GET, HOST_URL, json={"error": {"code": 504, "message": "Timeout"}})
    responses.add(responses.GET, HOST_URL, json={"layers": []})
    with caplog.at_level("WARNING", logger="databricks.labs.community_connector.sources.arcgis.arcgis"):
        ArcgisLakeflowConnect({"service_url": HOST_URL}).list_tables()
    assert any("retrying" in r.getMessage() and "504" in r.getMessage() for r in caplog.records)


@responses.activate
def test_token_with_trailing_newline_is_stripped():
    _fake_service(_rows(1), _layer_info(edit_tracking=False))
    ArcgisLakeflowConnect({"service_url": HOST_URL, "token": "conn-secret\n"}).list_tables()
    assert responses.calls[0].request.headers["X-Esri-Authorization"] == "Bearer conn-secret"


def test_token_with_inner_whitespace_is_rejected_without_printing_it():
    with pytest.raises(ValueError, match="whitespace or control characters") as err:
        ArcgisLakeflowConnect({"service_url": HOST_URL, "token": "Zq7xV9 kP2m"})
    assert "Zq7xV9" not in str(err.value) and "kP2m" not in str(err.value)
