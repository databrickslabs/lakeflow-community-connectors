"""Tests for the Power BI semantic model connector.

Runs offline against the in-process source simulator described by
``source_simulator/specs/power_bi_semantic_model/`` (``endpoints.yaml`` plus
the schema-bootstrapped ``corpus/``).  Four of the endpoints are
handler-backed:

  * ``POST login.microsoftonline.com/{tenant}/oauth2/v2.0/token`` — stub
    Entra ID client-credentials exchange (``handlers/scanner.py``).
  * ``POST /admin/workspaces/getInfo`` + ``GET .../scanStatus/{id}`` — the
    async scanner handshake (``handlers/scanner.py``).
  * ``GET .../scanResult/{id}`` — the nested metadata tree that feeds
    ``dataset_tables`` / ``dataset_columns`` / ``dataset_measures``.
  * ``POST .../datasets/{id}/executeQueries`` — a fixed 5-row DAX envelope
    with bracketed column names, mixed value types and one ``BLANK()``
    rendered as a JSON null (``handlers/dax.py``).

Stand-in credentials below are values of the right shape; the simulator
never validates them.

``dax_query_result`` is the one table that produces nothing until the
pipeline configures it, so the shared shape suites are handed
``table_configs`` (below) that opt it in — otherwise ``get_partitions``
legitimately returns ``[]`` and the suite reads that as a bug.

Beyond the shared shape suites, the scenario tests at the bottom pin the
behaviours that are specific to this connector and easy to regress:

  * a denied ``/admin/`` call fails the read; the membership-scoped endpoints
    are only read with ``use_admin_api=false``;
  * a reply that is not JSON, or a list reply without ``value``, raises
    instead of reading as an empty snapshot;
  * ``dataset_refresh_history`` is ``cdc`` keyed on ``(dataset_id,
    requestId)``, bounded client-side by ``(since - lookback, until]`` on
    ``startTime`` so in-progress refreshes are read again until final, and
    holds the cursor of each dataset that was denied or has a gap;
  * the HTTP client retries 429/5xx, re-authenticates once on 401, and
    raises the admin-specific denial only for ``/admin/`` paths;
  * snapshot tables re-emit only once per connector instance, guarded by
    ``_snapshot_emitted`` instance state rather than by the offset (which is
    always ``{}`` for a snapshot);
  * ``dax_query_result`` is opt-in (empty without ``dax_query``), has two
    schema modes (typed columns vs. a ``columns`` string map), validates its
    configuration eagerly, and costs exactly one un-paged POST per read.
"""

from __future__ import annotations

import json
import logging
import pickle
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import requests
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    MapType,
    StringType,
    TimestampType,
)

import databricks.labs.community_connector.source_simulator as _sim_pkg
from databricks.labs.community_connector.source_simulator import (
    MODE_SIMULATE,
    Simulator,
)
from databricks.labs.community_connector.sources.power_bi_semantic_model.power_bi_semantic_model import (  # noqa: E501
    PowerBiSemanticModelLakeflowConnect,
)
from databricks.labs.community_connector.sources.power_bi_semantic_model.power_bi_semantic_model_schemas import (  # noqa: E501
    DATASET_COLUMNS,
    DATASET_MEASURES,
    DATASET_REFRESH_HISTORY,
    DATASET_TABLES,
    DATASETS,
    DAX_QUERY_RESULT,
    DAX_QUERY_RESULT_SCHEMA,
    SCANNER_TABLES,
    SNAPSHOT_TABLES,
    SUPPORTED_TABLES,
    WORKSPACES,
)
from databricks.labs.community_connector.sources.power_bi_semantic_model.power_bi_semantic_model_utils import (  # noqa: E501
    PowerBiAccessDenied,
    PowerBiAdminAccessDenied,
    PowerBiApiError,
    PowerBiClient,
    parse_iso,
    query_fingerprint,
)
from tests.unit.sources.test_partition_suite import SupportsPartitionedStreamTests
from tests.unit.sources.test_suite import LakeflowConnectTests

_REPLAY_CONFIG = {
    "tenant_id": "00000000-0000-0000-0000-000000000000",
    "client_id": "11111111-1111-1111-1111-111111111111",
    "client_secret": "simulator-fake-client-secret",
}

_SPEC_DIR = Path(_sim_pkg.__file__).parent / "specs" / "power_bi_semantic_model"
_SPEC_PATH = _SPEC_DIR / "endpoints.yaml"
_CORPUS_DIR = _SPEC_DIR / "corpus"

# ---------------------------------------------------------------------------
# dax_query_result configuration
# ---------------------------------------------------------------------------
#
# The DAX column names below are exactly the keys the simulator's
# ``handlers/dax.py`` returns.  They cover both spellings DAX emits —
# ``Table[Column]`` for a projected column and ``[Measure]`` for a measure —
# and every supported ``type``, so the typed-column path is exercised end to
# end rather than in the all-strings degenerate case.
_DAX_QUERY = (
    'EVALUATE SUMMARIZECOLUMNS(Sales[Region], Sales[OrderDate], "Total Units", [Total Units])'
)

_DAX_COLUMN_SPECS = [
    {"dax": "Sales[Region]", "name": "region", "type": "string"},
    {"dax": "Sales[OrderDate]", "name": "order_date", "type": "timestamp"},
    {"dax": "Sales[Amount]", "name": "amount", "type": "double"},
    {"dax": "[Total Units]", "name": "total_units", "type": "long"},
    {"dax": "[Is Target Met]", "name": "is_target_met", "type": "boolean"},
]

# Minimum viable opt-in: a query plus the single model to run it against.
# Yields the ``columns`` map<string,string> fallback schema.
_DAX_MAP_OPTIONS = {
    "dax_query": _DAX_QUERY,
    "workspace_id": "ws-1",
    "dataset_id": "ds-1",
}

# The same, plus declared columns — yields the typed schema.
_DAX_TYPED_OPTIONS = dict(_DAX_MAP_OPTIONS, dax_columns=json.dumps(_DAX_COLUMN_SPECS))

# Per-table options handed to the shared shape suites.  Only
# ``dax_query_result`` needs any: without ``dax_query`` it is empty by design,
# which the suites (correctly, for every other table) treat as a failure.
# The typed variant is the one under suite coverage because it is the richer
# path — the map fallback is pinned by the scenario tests below.
_TABLE_OPTIONS: dict[str, dict] = {DAX_QUERY_RESULT: dict(_DAX_TYPED_OPTIONS)}


_UTILS_MODULE = (
    "databricks.labs.community_connector.sources.power_bi_semantic_model."
    "power_bi_semantic_model_utils"
)
_POWER_BI_UTILS_POST = f"{_UTILS_MODULE}.requests.post"
_POWER_BI_UTILS_REQUEST = f"{_UTILS_MODULE}.requests.Session.request"
_POWER_BI_UTILS_SLEEP = f"{_UTILS_MODULE}.time.sleep"


def _token_response(access_token="tok-1", expires_in=3600):
    resp = MagicMock()
    resp.status_code = 200
    resp.json.return_value = {"access_token": access_token, "expires_in": expires_in}
    return resp


class TestPowerBiClientAuth:
    """Auth method selection and token-exchange mechanics for PowerBiClient.

    Power BI's own docs describe two ways to call its REST API — the
    connector runs the Entra ID exchange itself for either, since neither
    is a UC-managed OAuth flow:

    - ``service_principal`` — client-credentials grant, from client_secret.
    - ``user`` — Resource Owner Password Credentials (ROPC) grant, from
      username/password (the classic "master user" pattern).

    ``client_secret`` takes precedence when both are supplied.
    """

    def test_client_secret_uses_client_credentials_grant(self):
        with patch(_POWER_BI_UTILS_POST, return_value=_token_response()) as post:
            client = PowerBiClient("tenant-1", "client-1", client_secret="secret-1")
            token = client.get_access_token()

        assert token == "tok-1"
        args, kwargs = post.call_args
        assert args[0] == "https://login.microsoftonline.com/tenant-1/oauth2/v2.0/token"
        assert kwargs["data"]["grant_type"] == "client_credentials"
        assert kwargs["data"]["client_secret"] == "secret-1"
        assert "username" not in kwargs["data"]

    def test_username_password_uses_password_grant(self):
        with patch(_POWER_BI_UTILS_POST, return_value=_token_response()) as post:
            client = PowerBiClient(
                "tenant-1", "client-1", username="user@tenant.onmicrosoft.com", password="pw"
            )
            token = client.get_access_token()

        assert token == "tok-1"
        _, kwargs = post.call_args
        assert kwargs["data"]["grant_type"] == "password"
        assert kwargs["data"]["username"] == "user@tenant.onmicrosoft.com"
        assert kwargs["data"]["password"] == "pw"
        assert "client_secret" not in kwargs["data"]

    def test_client_secret_takes_precedence_over_username_password(self):
        with patch(_POWER_BI_UTILS_POST, return_value=_token_response()) as post:
            client = PowerBiClient(
                "tenant-1",
                "client-1",
                client_secret="secret-1",
                username="user@tenant.onmicrosoft.com",
                password="pw",
            )
            client.get_access_token()

        _, kwargs = post.call_args
        assert kwargs["data"]["grant_type"] == "client_credentials"
        assert "password" not in kwargs["data"]
        assert "username" not in kwargs["data"]

    def test_missing_credentials_raises(self):
        client = PowerBiClient("tenant-1", "client-1")
        with pytest.raises(ValueError, match="client_secret.*username.*password"):
            client.get_access_token()

    def test_missing_tenant_or_client_id_raises(self):
        client = PowerBiClient(None, None, client_secret="secret-1")
        with pytest.raises(ValueError, match="tenant_id.*client_id"):
            client.get_access_token()

    def test_caches_token_across_calls(self):
        with patch(_POWER_BI_UTILS_POST, return_value=_token_response()) as post:
            client = PowerBiClient("tenant-1", "client-1", client_secret="secret-1")
            client.get_access_token()
            client.get_access_token()

        assert post.call_count == 1

    def test_token_request_retries_on_503(self):
        busy = _http_response(503, headers={"Retry-After": "4"})
        with (
            patch(_POWER_BI_UTILS_POST, side_effect=[busy, _token_response()]) as post,
            patch(_POWER_BI_UTILS_SLEEP) as sleep,
        ):
            client = PowerBiClient("tenant-1", "client-1", client_secret="secret-1")
            assert client.get_access_token() == "tok-1"

        assert post.call_count == 2
        sleep.assert_called_once_with(4)


def _http_response(status, body=None, headers=None):
    resp = MagicMock()
    resp.status_code = status
    resp.headers = headers or {}
    resp.text = json.dumps(body or {})
    resp.content = resp.text.encode()
    resp.json.return_value = body or {}
    return resp


class TestPowerBiClientRequest:
    """Retry, re-authentication and denial handling in ``PowerBiClient._request``."""

    _ADMIN_URL = "https://api.powerbi.com/v1.0/myorg/admin/groups"
    _MEMBER_URL = "https://api.powerbi.com/v1.0/myorg/groups"

    @staticmethod
    def _client():
        return PowerBiClient("tenant-1", "client-1", client_secret="secret-1")

    def _run(self, url, responses):
        """Call ``get`` with ``Session.request`` returning ``responses`` in order."""
        with (
            patch(_POWER_BI_UTILS_POST, return_value=_token_response()) as token_post,
            patch(_POWER_BI_UTILS_REQUEST, side_effect=responses) as request,
            patch(_POWER_BI_UTILS_SLEEP) as sleep,
        ):
            client = self._client()
            try:
                result = client.get(url)
                error = None
            except Exception as exc:  # pylint: disable=broad-except
                result, error = None, exc
        return result, error, request, sleep, token_post

    def test_403_on_admin_path_raises_admin_denial(self):
        _, error, request, _, _ = self._run(self._ADMIN_URL, [_http_response(403)])
        assert isinstance(error, PowerBiAdminAccessDenied)
        assert error.status_code == 403
        assert request.call_count == 1

    def test_403_on_member_path_raises_plain_denial(self):
        _, error, _, _, _ = self._run(self._MEMBER_URL, [_http_response(403)])
        assert isinstance(error, PowerBiAccessDenied)
        assert not isinstance(error, PowerBiAdminAccessDenied)
        assert isinstance(error, PowerBiApiError)

    def test_401_reauthenticates_once_then_succeeds(self):
        result, error, request, _, token_post = self._run(
            self._ADMIN_URL, [_http_response(401), _http_response(200, {"value": [1]})]
        )
        assert error is None
        assert result == {"value": [1]}
        assert request.call_count == 2
        assert token_post.call_count == 2, "a 401 must mint a fresh token"

    def test_repeated_401_is_a_denial(self):
        _, error, request, _, _ = self._run(
            self._ADMIN_URL, [_http_response(401), _http_response(401)]
        )
        assert isinstance(error, PowerBiAdminAccessDenied)
        assert error.status_code == 401
        assert request.call_count == 2

    def test_429_honours_retry_after(self):
        result, error, request, sleep, _ = self._run(
            self._MEMBER_URL,
            [_http_response(429, headers={"Retry-After": "7"}), _http_response(200, {"ok": 1})],
        )
        assert error is None
        assert result == {"ok": 1}
        assert request.call_count == 2
        sleep.assert_called_once_with(7)

    def test_five_500s_raise_api_error(self):
        _, error, request, sleep, _ = self._run(
            self._MEMBER_URL, [_http_response(500) for _ in range(5)]
        )
        assert isinstance(error, PowerBiApiError)
        assert not isinstance(error, PowerBiAccessDenied)
        assert "after 5 attempts" in str(error)
        assert request.call_count == 5
        assert sleep.call_count == 4

    def test_session_is_reused_and_not_pickled(self):
        ok = _http_response(200, {"value": []})
        with (
            patch(_POWER_BI_UTILS_POST, return_value=_token_response()),
            patch(_POWER_BI_UTILS_REQUEST, return_value=ok),
        ):
            client = self._client()
            client.get(self._MEMBER_URL)
            session = client._session  # pylint: disable=protected-access
            client.get(self._MEMBER_URL)
            assert session is not None
            assert client._session is session  # pylint: disable=protected-access

            copy = pickle.loads(pickle.dumps(client))
            assert copy._session is None  # pylint: disable=protected-access
            assert client._session is session  # pylint: disable=protected-access
            assert copy.get(self._MEMBER_URL) == {"value": []}

    def test_response_reaching_max_bytes_raises(self):
        ok = _http_response(200, {"results": []})
        size = len(ok.content)
        with (
            patch(_POWER_BI_UTILS_POST, return_value=_token_response()),
            patch(_POWER_BI_UTILS_REQUEST, return_value=ok),
        ):
            client = self._client()
            url = self._MEMBER_URL
            assert client.post(url, max_response_bytes=size + 1) == {"results": []}
            with pytest.raises(PowerBiApiError, match="cut off"):
                client.post(url, max_response_bytes=size)

    def test_network_errors_back_off_then_succeed(self):
        boom = requests.ConnectionError("reset")
        result, error, request, sleep, _ = self._run(
            self._MEMBER_URL, [boom, boom, _http_response(200, {"value": []})]
        )
        assert error is None
        assert result == {"value": []}
        assert request.call_count == 3
        assert [c.args[0] for c in sleep.call_args_list] == [2, 4]

    def test_network_errors_raise_after_five_attempts(self):
        _, error, request, sleep, _ = self._run(
            self._MEMBER_URL, [requests.ConnectionError("reset")] * 5
        )
        assert isinstance(error, PowerBiApiError)
        assert request.call_count == 5
        assert sleep.call_count == 4

    def test_200_with_non_json_body_raises(self):
        page = _http_response(200)
        page.text = "<html>maintenance</html>"
        page.content = page.text.encode()
        page.json.side_effect = ValueError("not json")
        page.url = self._MEMBER_URL
        _, error, _, _, _ = self._run(self._MEMBER_URL, [page])
        assert isinstance(error, PowerBiApiError)
        assert self._MEMBER_URL in str(error)
        assert "not JSON" in str(error)


class TestPowerBiSemanticModelConnector(LakeflowConnectTests, SupportsPartitionedStreamTests):
    connector_class = PowerBiSemanticModelLakeflowConnect
    simulator_source = "power_bi_semantic_model"
    sample_records = 100
    replay_config = dict(_REPLAY_CONFIG)
    table_configs = {table: dict(opts) for table, opts in _TABLE_OPTIONS.items()}
    # dataset_id is stamped from the dataset whose refreshes were requested, so
    # only requestId comes through from the corpus unchanged.
    completeness_key_fields = {DATASET_REFRESH_HISTORY: ["requestId"]}


# ---------------------------------------------------------------------------
# Scenario tests — connector-specific behaviour the shape suites don't cover
# ---------------------------------------------------------------------------


@pytest.fixture
def simulator():
    """A ``Simulator(SIMULATE)`` bound to the committed Power BI corpus."""
    with Simulator(mode=MODE_SIMULATE, spec_path=_SPEC_PATH, corpus_dir=_CORPUS_DIR) as sim:
        yield sim


@pytest.fixture
def connector(simulator):  # pylint: disable=unused-argument
    """A fresh connector instance under the simulator."""
    return PowerBiSemanticModelLakeflowConnect(dict(_REPLAY_CONFIG))


def _read_all(connector_, table, opts=None):
    """Drain ``read_table`` once, returning the records and the end offset."""
    if opts is None:
        opts = _TABLE_OPTIONS.get(table, {})
    iterator, offset = connector_.read_table(table, {}, opts)
    return list(iterator), offset


def test_list_tables_covers_all_seven(connector):
    assert connector.list_tables() == list(SUPPORTED_TABLES)
    assert len(SUPPORTED_TABLES) == 7
    assert DAX_QUERY_RESULT in SUPPORTED_TABLES


def test_only_refresh_history_streams_unpartitioned(connector):
    """A partitioned stream could not hold the cursor for a skipped dataset."""
    unpartitioned = [t for t in SUPPORTED_TABLES if not connector.is_partitioned(t)]
    assert unpartitioned == [DATASET_REFRESH_HISTORY]


# -- snapshot re-emission guard --------------------------------------------


@pytest.mark.parametrize("table", SNAPSHOT_TABLES)
def test_snapshot_emits_once_per_instance(connector, table):
    """Snapshot offsets are always ``{}``, so the guard is instance state.

    A second ``read_table`` on the *same* instance must return nothing (the
    micro-batch loop is over), while a brand-new instance re-emits the full
    snapshot — that is what a new trigger looks like.
    """
    first, first_offset = _read_all(connector, table)
    assert first, f"[{table}] first snapshot read produced no records"
    assert first_offset == {}

    second, second_offset = _read_all(connector, table)
    assert second == [], f"[{table}] snapshot re-emitted within one instance"
    assert second_offset == {}

    fresh = PowerBiSemanticModelLakeflowConnect(dict(_REPLAY_CONFIG))
    refetched, _ = _read_all(fresh, table)
    assert len(refetched) == len(first), (
        f"[{table}] a new connector instance must re-emit the whole snapshot"
    )


@pytest.mark.parametrize("table", SNAPSHOT_TABLES)
def test_snapshot_metadata_has_no_cursor(connector, table):
    meta = connector.read_table_metadata(table, {})
    assert meta["ingestion_type"] == "snapshot"
    assert meta["cursor_field"] is None


# -- scanner workflow -------------------------------------------------------


def test_scanner_tables_share_one_scan_shape(connector):
    """getInfo -> scanStatus -> scanResult produces internally consistent rows.

    ``workspace_id`` / ``dataset_id`` / ``table_name`` are re-derived from the
    nesting of the scan tree, not copied from the flat corpus columns, so the
    three tables must agree on the identifiers they emit.
    """
    tables, _ = _read_all(connector, DATASET_TABLES)
    columns, _ = _read_all(connector, DATASET_COLUMNS)
    measures, _ = _read_all(connector, DATASET_MEASURES)

    assert tables and columns and measures

    table_keys = {(r["workspace_id"], r["dataset_id"], r["name"]) for r in tables}
    for child in (*columns, *measures):
        key = (child["workspace_id"], child["dataset_id"], child["table_name"])
        assert key in table_keys, f"child row {key} references a table absent from dataset_tables"


def test_scanner_raises_when_admin_denied(connector, monkeypatch):
    """A denied Admin scan is a hard failure.

    ``/admin/workspaces/getInfo`` has no membership-scoped twin, so the
    connector must let ``PowerBiAdminAccessDenied`` propagate rather than
    silently degrade to an empty result set.
    """
    original_post = connector._client.post  # pylint: disable=protected-access

    def denied(url, *args, **kwargs):
        if "workspaces/getInfo" in url:
            raise PowerBiAdminAccessDenied("simulated admin denial", status_code=403)
        return original_post(url, *args, **kwargs)

    monkeypatch.setattr(connector._client, "post", denied)  # pylint: disable=protected-access

    for table in SCANNER_TABLES:
        partitions = connector.get_partitions(table, {})
        assert partitions
        with pytest.raises(PowerBiAdminAccessDenied):
            list(connector.read_partition(table, partitions[0], {}))


@pytest.mark.parametrize(
    "table, admin_path", [(WORKSPACES, "/admin/groups"), (DATASETS, "/admin/datasets")]
)
def test_admin_denial_fails_the_snapshot(connector, monkeypatch, table, admin_path):
    """Reading member workspaces instead would delete every other row."""
    original_get = connector._client.get  # pylint: disable=protected-access
    seen: list[str] = []

    def denied(url, *args, **kwargs):
        seen.append(url)
        if admin_path in url:
            raise PowerBiAdminAccessDenied("simulated admin denial", status_code=403)
        return original_get(url, *args, **kwargs)

    monkeypatch.setattr(connector._client, "get", denied)  # pylint: disable=protected-access
    with pytest.raises(PowerBiAdminAccessDenied):
        _read_all(connector, table)
    assert len(seen) == 1, f"no other endpoint may be read after the denial: {seen}"


@pytest.mark.parametrize("table", [WORKSPACES, DATASETS])
def test_use_admin_api_false_reads_member_endpoints(connector, monkeypatch, table):
    original_get = connector._client.get  # pylint: disable=protected-access
    seen: list[str] = []

    def spy(url, *args, **kwargs):
        seen.append(url)
        body = original_get(url, *args, **kwargs)
        if url.endswith("/datasets"):
            # The per-workspace endpoint does not echo the workspace back.
            rows = [{k: v for k, v in r.items() if k != "workspaceId"} for r in body["value"]]
            body = {"value": rows}
        return body

    monkeypatch.setattr(connector._client, "get", spy)  # pylint: disable=protected-access
    records, _ = _read_all(connector, table, {"use_admin_api": "false"})
    assert records
    assert not [u for u in seen if "/admin/" in u]
    if table == DATASETS:
        # The connector has to stamp the workspace on.
        assert all(row.get("workspaceId") for row in records)


@pytest.mark.parametrize("table", [WORKSPACES, DATASETS, DATASET_REFRESH_HISTORY])
def test_list_reply_without_value_raises(connector, monkeypatch, table):
    monkeypatch.setattr(connector._client, "get", lambda *_a, **_k: {})  # pylint: disable=protected-access
    with pytest.raises(PowerBiApiError, match="'value' list"):
        _read_all(connector, table)


def test_non_integer_option_raises(connector):
    with pytest.raises(ValueError, match="max_pages.*'abc'"):
        _read_all(connector, WORKSPACES, {"max_pages": "abc"})


def test_datasets_without_admin_api_split_and_dedupe(connector, monkeypatch):
    """``use_admin_api=false``: one partition per workspace chunk, ``id`` unique."""
    opts = {"use_admin_api": "false", "workspaces_per_partition": "3"}
    workspace_ids = connector._list_workspace_ids(opts)  # pylint: disable=protected-access
    partitions = connector.get_partitions(DATASETS, opts)
    assert len(partitions) == -(-len(workspace_ids) // 3)
    assert all(p["kind"] == "workspace_datasets" for p in partitions)
    assert all(len(p["workspace_ids"]) <= 3 for p in partitions)

    # Every workspace lists the same datasets here, so dedupe must collapse them.
    rows = list(connector.read_partition(DATASETS, partitions[0], opts))
    ids = [r["id"] for r in rows]
    assert ids and len(ids) == len(set(ids))


@pytest.mark.parametrize("table", [WORKSPACES, DATASETS])
def test_admin_list_drops_rows_repeated_across_pages(connector, monkeypatch, table):
    pages = {"0": ["a", "b"], "2": ["b", "c"], "4": []}

    def fake(_url, params=None):
        return {"value": [{"id": i, "workspaceId": "ws"} for i in pages[params["$skip"]]]}

    monkeypatch.setattr(connector._client, "get", fake)  # pylint: disable=protected-access
    records, _ = _read_all(connector, table, {"page_size": "2"})
    assert [r["id"] for r in records] == ["a", "b", "c"]


def test_datasets_denied_workspace_fails_and_is_named(connector, monkeypatch):
    """Skipping it would delete that workspace's rows from the snapshot."""
    original_get = connector._client.get  # pylint: disable=protected-access

    def fake(url, *args, **kwargs):
        if "/groups/ws-denied/" in url:
            raise PowerBiAccessDenied("simulated", status_code=403)
        return original_get(url, *args, **kwargs)

    monkeypatch.setattr(connector._client, "get", fake)  # pylint: disable=protected-access
    opts = {"use_admin_api": "false", "workspace_ids": "ws-ok,ws-denied"}
    with pytest.raises(PowerBiAccessDenied, match="ws-denied.*workspace_ids") as excinfo:
        _read_all(connector, DATASETS, opts)
    assert excinfo.value.status_code == 403


def test_paginate_list_raises_when_max_pages_is_hit(connector):
    with pytest.raises(PowerBiApiError, match="max_pages"):
        _read_all(connector, WORKSPACES, {"page_size": "1", "max_pages": "2"})


# -- refresh history (cdc) ------------------------------------------------


def _refresh(request_id, start, status="Completed"):
    return {
        "requestId": request_id,
        "startTime": start,
        "status": status,
        "refreshType": "Scheduled",
    }


def _stub_refreshes(connector_, monkeypatch, by_top):
    """Serve refreshes from ``by_top(top)``; record each ``$top`` requested."""
    original_get = connector_._client.get  # pylint: disable=protected-access
    tops: list[int] = []

    def fake(url, params=None, **kwargs):
        if url.endswith("/refreshes"):
            top = int((params or {})["$top"])
            tops.append(top)
            return {"value": by_top(top)}
        return original_get(url, params=params, **kwargs)

    monkeypatch.setattr(connector_._client, "get", fake)  # pylint: disable=protected-access
    return tops


def test_refresh_history_is_cdc_merged_on_request_id(connector):
    meta = connector.read_table_metadata(DATASET_REFRESH_HISTORY, {})
    assert meta["ingestion_type"] == "cdc"
    assert meta["primary_keys"] == ["dataset_id", "requestId"]
    assert meta["cursor_field"] == "ingestion_timestamp"


def test_refresh_history_first_read_excludes_future_records(connector):
    """The spec synthesises future-dated refreshes; the init-time cap drops them.

    ``latest_offset`` is pinned to the instance's construction time, and
    ``_fetch_refreshes`` applies that as a client-side ``until`` bound because
    the REST API has no since/until filter of its own.
    """
    records, offset = _read_all(connector, DATASET_REFRESH_HISTORY)
    assert records
    until = parse_iso(offset["cursor"])
    assert all(parse_iso(r["startTime"]) <= until for r in records)
    assert all(r["ingestion_timestamp"] == offset["cursor"] for r in records)
    # The spec synthesises 3 future rows per dataset; if the cap regressed
    # they would show up here, so prove they exist and were dropped.
    raw = connector._client.get(  # pylint: disable=protected-access
        f"{connector._base_url}/groups/w/datasets/d/refreshes",  # pylint: disable=protected-access
        params={"$top": "60"},
    )
    future = [r for r in raw["value"] if parse_iso(r["startTime"]) > until]
    assert future, "simulator spec no longer synthesises future-dated refreshes"


def test_refresh_history_second_read_is_empty(connector):
    """Resuming from the returned offset yields nothing and holds the offset."""
    _, first_offset = _read_all(connector, DATASET_REFRESH_HISTORY)
    iterator, second_offset = connector.read_table(DATASET_REFRESH_HISTORY, first_offset, {})
    assert list(iterator) == []
    assert second_offset == first_offset


def test_refresh_history_filters_strictly_after_the_cursor(connector):
    """With no lookback the boundary row is excluded and the next one kept.

    Starts from a cursor older than the init time, so the
    ``startTime > since`` filter actually runs.
    """
    pair = connector._list_dataset_pairs({})[0]  # pylint: disable=protected-access
    raw = connector._client.get(  # pylint: disable=protected-access
        f"{connector._base_url}/groups/{pair[0]}/datasets/{pair[1]}/refreshes",  # pylint: disable=protected-access
        params={"$top": "60"},
    )
    until = parse_iso(connector._init_time)  # pylint: disable=protected-access
    starts = sorted(
        {r["startTime"] for r in raw["value"] if parse_iso(r["startTime"]) <= until},
        key=parse_iso,
    )
    assert len(starts) >= 2, "corpus needs two past refreshes for this test"
    boundary, after = starts[0], starts[1]

    opts = {"refresh_lookback_hours": "0", "max_records_per_batch": "100000"}
    iterator, _ = connector.read_table(DATASET_REFRESH_HISTORY, {"cursor": boundary}, opts)
    records = list(iterator)

    started = [parse_iso(r["startTime"]) for r in records]
    assert all(s > parse_iso(boundary) for s in started)
    assert parse_iso(boundary) not in started
    assert parse_iso(after) in started


def test_refresh_history_lookback_rereads_in_progress_runs(connector, monkeypatch):
    """A run first read as ``Unknown`` is read again and lands its final status."""
    state = {"status": "Unknown"}
    _stub_refreshes(
        connector,
        monkeypatch,
        lambda top: [_refresh("run-1", "2026-12-01T10:00:00Z", state["status"])],
    )
    opts = {"workspace_ids": "ws-1"}
    monkeypatch.setattr(connector, "_list_dataset_pairs", lambda _opts: [["ws-1", "ds-1"]])

    connector._init_time = "2026-12-01T10:30:00.000Z"  # pylint: disable=protected-access
    first, offset = connector.read_table(DATASET_REFRESH_HISTORY, {}, opts)
    first = list(first)
    assert [r["status"] for r in first] == ["Unknown"]

    # Next trigger, one hour later: the run finished.
    state["status"] = "Completed"
    connector._init_time = "2026-12-01T11:30:00.000Z"  # pylint: disable=protected-access
    second, _ = connector.read_table(DATASET_REFRESH_HISTORY, offset, opts)
    second = list(second)
    assert [(r["requestId"], r["status"]) for r in second] == [("run-1", "Completed")]
    # The later read must sort after the first one in the merge.
    assert parse_iso(second[0]["ingestion_timestamp"]) > parse_iso(first[0]["ingestion_timestamp"])


def _set_now(connector_, now):
    """Pretend a new trigger built the connector at ``now``."""
    connector_._init_time = now  # pylint: disable=protected-access
    connector_._dataset_pairs_cache = None  # pylint: disable=protected-access


def _stub_pairs(connector_, monkeypatch, pairs):
    monkeypatch.setattr(connector_, "_list_dataset_pairs", lambda _opts: pairs)


def test_refresh_history_gap_holds_only_that_dataset(connector, monkeypatch, caplog):
    """More than 1000 refreshes since the cursor: the dataset's cursor stays put.

    ``$skip`` does not exist, so the gap is retried once with the maximum
    ``$top``. Other datasets keep moving.
    """
    tops: list[tuple] = []

    def fake(url, params=None):
        top = int(params["$top"])
        if "ds-busy" not in url:
            return {"value": [_refresh("quiet", "2026-12-01T00:00:00Z")]}
        tops.append(top)
        return {"value": [_refresh(f"r{i}", f"2026-12-10T{i % 24:02d}:00:00Z") for i in range(top)]}

    monkeypatch.setattr(connector._client, "get", fake)  # pylint: disable=protected-access
    _stub_pairs(connector, monkeypatch, [["ws", "ds-busy"], ["ws", "ds-quiet"]])
    opts = {"max_records_per_batch": "5000"}
    old, now = "2026-12-05T00:00:00.000Z", "2026-12-11T00:00:00.000Z"
    _set_now(connector, now)

    with caplog.at_level(logging.WARNING):
        rows, offset = connector.read_table(DATASET_REFRESH_HISTORY, {"cursor": old}, opts)
    assert tops == [60, 1000]
    assert len(list(rows)) == 1000, "the entries that were returned still land"
    assert offset == {"cursor": now, "held": {"ds-busy": old}}
    assert any("ds-busy" in m and "incomplete" in m for m in caplog.messages)

    # Same trigger: nothing more to do, even with a dataset held.
    rows, again = connector.read_table(DATASET_REFRESH_HISTORY, offset, opts)
    assert list(rows) == []
    assert again == offset

    # Next trigger: the gap is still measured from the held cursor.
    later = "2026-12-12T00:00:00.000Z"
    _set_now(connector, later)
    _, offset = connector.read_table(DATASET_REFRESH_HISTORY, offset, opts)
    assert offset == {"cursor": later, "held": {"ds-busy": old}}


@pytest.mark.parametrize(
    "wide",
    [
        # Reaches back past the cursor.
        [_refresh("old", "2026-11-30T00:00:00Z")],
        # Fewer entries than asked for: Power BI holds nothing older.
        [],
    ],
)
def test_refresh_history_wider_top_completes_the_dataset(connector, monkeypatch, caplog, wide):
    def by_top(top):
        newest = [_refresh(f"new-{i}", "2026-12-10T00:00:00Z") for i in range(60)]
        return newest if top == 60 else newest + wide

    tops = _stub_refreshes(connector, monkeypatch, by_top)
    with caplog.at_level(logging.WARNING):
        _, complete = connector._fetch_refreshes(  # pylint: disable=protected-access
            "ws-1", "ds-1", "2026-12-02T00:00:00.000Z", "2026-12-11T00:00:00.000Z", {}
        )
    assert tops == [60, 1000]
    assert complete
    assert not caplog.messages


def test_refresh_history_pairs_come_from_member_endpoints(connector, monkeypatch):
    """Refreshes need membership, so pairs never come from ``/admin/datasets``."""
    original_get = connector._client.get  # pylint: disable=protected-access
    seen: list[str] = []

    def spy(url, *args, **kwargs):
        seen.append(url)
        return original_get(url, *args, **kwargs)

    monkeypatch.setattr(connector._client, "get", spy)  # pylint: disable=protected-access
    pairs = connector._list_dataset_pairs({})  # pylint: disable=protected-access
    assert pairs
    assert not [u for u in seen if "/admin/" in u]


def test_refresh_history_skips_denied_datasets(connector, monkeypatch, caplog):
    """One unreadable dataset is skipped with a warning; the rest still land."""
    pairs = [["ws-ok", "ds-ok"], ["ws-denied", "ds-denied"]]
    monkeypatch.setattr(connector, "_list_dataset_pairs", lambda _opts: pairs)

    def fake(url, params=None, **kwargs):  # pylint: disable=unused-argument
        if "ws-denied" in url:
            raise PowerBiAccessDenied("simulated", status_code=403)
        return {"value": [_refresh("run-1", "2020-01-01T00:00:00Z")]}

    monkeypatch.setattr(connector._client, "get", fake)  # pylint: disable=protected-access
    with caplog.at_level(logging.WARNING):
        records, offset = _read_all(connector, DATASET_REFRESH_HISTORY)
    assert [r["dataset_id"] for r in records] == ["ds-ok"]
    assert any("ds-denied" in m for m in caplog.messages)
    assert offset["held"] == {"ds-denied": None}

    # Batch reads skip it as well.
    (partition,) = connector.get_partitions(DATASET_REFRESH_HISTORY, {})
    rows = connector.read_partition(DATASET_REFRESH_HISTORY, partition, {})
    assert [r["dataset_id"] for r in rows] == ["ds-ok"]


def _deny_while(connector_, monkeypatch, denied, refreshes):
    """Workspaces ``ws-a``/``ws-b`` with one dataset each; URLs in ``denied`` 403."""

    def fake(url, params=None):  # pylint: disable=unused-argument
        if any(part in url for part in denied):
            raise PowerBiAccessDenied("simulated", status_code=403)
        if url.endswith("/groups"):
            return {"value": [{"id": "ws-a"}, {"id": "ws-b"}]}
        if url.endswith("/datasets"):
            return {"value": [{"id": "ds-" + url.split("/")[-2][-1]}]}
        return {"value": refreshes}

    monkeypatch.setattr(connector_._client, "get", fake)  # pylint: disable=protected-access


@pytest.mark.parametrize(
    "denied_url, held_id",
    [("/ds-b/refreshes", "ds-b"), ("/ws-b/datasets", "ws-b")],
    ids=["dataset", "workspace"],
)
def test_refresh_history_denial_longer_than_lookback_loses_nothing(
    connector, monkeypatch, denied_url, held_id
):
    """A denied dataset, or workspace, resumes from where it stopped."""
    denied: list[str] = []
    refreshes = [_refresh("r1", "2026-12-01T00:00:00Z")]
    _deny_while(connector, monkeypatch, denied, refreshes)

    def sync(now, offset):
        _set_now(connector, now)
        rows, offset = connector.read_table(DATASET_REFRESH_HISTORY, offset, {})
        return {(r["dataset_id"], r["requestId"]) for r in rows}, offset

    _, offset = sync("2026-12-02T00:00:00.000Z", {})
    assert offset == {"cursor": "2026-12-02T00:00:00.000Z"}

    # Denied for ten days, well past the 24 h lookback.
    denied.append(denied_url)
    refreshes.insert(0, _refresh("r2", "2026-12-03T00:00:00Z"))
    seen, offset = sync("2026-12-04T00:00:00.000Z", offset)
    assert ("ds-a", "r2") in seen and ("ds-b", "r2") not in seen
    _, offset = sync("2026-12-12T00:00:00.000Z", offset)
    assert offset == {
        "cursor": "2026-12-12T00:00:00.000Z",
        "held": {held_id: "2026-12-02T00:00:00.000Z"},
    }

    denied.clear()
    seen, offset = sync("2026-12-13T00:00:00.000Z", offset)
    assert seen == {("ds-b", "r2")}
    assert offset == {"cursor": "2026-12-13T00:00:00.000Z"}


def test_refresh_history_without_a_readable_workspace_holds_and_warns(
    connector, monkeypatch, caplog
):
    monkeypatch.setattr(connector._client, "get", lambda *_a, **_k: {"value": []})  # pylint: disable=protected-access
    start = {"cursor": "2020-01-01T00:00:00.000Z"}
    with caplog.at_level(logging.WARNING):
        rows, offset = connector.read_table(DATASET_REFRESH_HISTORY, start, {})
    assert list(rows) == []
    assert offset == start
    assert any("no readable dataset" in m for m in caplog.messages)


def test_refresh_history_raises_when_every_dataset_is_denied(connector, monkeypatch):
    monkeypatch.setattr(connector, "_list_dataset_pairs", lambda _opts: [["ws-1", "ds-1"]])

    def fake(url, params=None, **kwargs):  # pylint: disable=unused-argument
        raise PowerBiAccessDenied("simulated", status_code=403)

    monkeypatch.setattr(connector._client, "get", fake)  # pylint: disable=protected-access
    with pytest.raises(PowerBiAccessDenied, match="workspace_ids"):
        _read_all(connector, DATASET_REFRESH_HISTORY)
    partitions = connector.get_partitions(DATASET_REFRESH_HISTORY, {})
    with pytest.raises(PowerBiAccessDenied, match="workspace_ids"):
        list(connector.read_partition(DATASET_REFRESH_HISTORY, partitions[0], {}))


def test_refresh_history_resumes_mid_fanout(connector):
    """``max_records_per_batch`` splits the fan-out without losing a dataset.

    A partial batch carries the *original* window forward plus the last
    dataset read; only the final batch advances the cursor. The rows must
    match one uncapped read exactly.
    """
    uncapped, final = _read_all(
        connector, DATASET_REFRESH_HISTORY, {"max_records_per_batch": "100000"}
    )
    expected = sorted((r["dataset_id"], r["requestId"]) for r in uncapped)

    opts = {"max_records_per_batch": "1"}
    seen: list[tuple] = []
    offset: dict = {}
    for _ in range(50):
        iterator, next_offset = connector.read_table(DATASET_REFRESH_HISTORY, offset, opts)
        seen.extend((r["dataset_id"], r["requestId"]) for r in iterator)
        if next_offset == offset:
            break
        offset = next_offset
    else:
        pytest.fail("mid-fan-out resume did not converge in 50 iterations")

    assert sorted(seen) == expected, "capped reads must equal one uncapped read"
    assert offset == final


def test_refresh_history_restart_mid_pass_keeps_the_window(connector, monkeypatch):
    """A new instance finishes the pass with its original upper bound.

    Taking its own init time instead would move the cursor past refreshes that
    the datasets read before the restart never returned.
    """
    _stub_refreshes(connector, monkeypatch, lambda _top: [_refresh("r", "2026-12-01T00:00:00Z")])
    _stub_pairs(connector, monkeypatch, [["ws", "ds-2"], ["ws", "ds-1"]])
    opts = {"max_records_per_batch": "1"}
    first_now, second_now = "2026-12-02T00:00:00.000Z", "2026-12-09T00:00:00.000Z"

    _set_now(connector, first_now)
    rows, offset = connector.read_table(DATASET_REFRESH_HISTORY, {}, opts)
    assert [r["dataset_id"] for r in rows] == ["ds-1"]
    assert offset == {"cursor": None, "until": first_now, "after": "ds-1"}

    _set_now(connector, second_now)
    rows, offset = connector.read_table(DATASET_REFRESH_HISTORY, offset, opts)
    assert [r["dataset_id"] for r in rows] == ["ds-2"]
    assert offset == {"cursor": first_now}


@pytest.mark.parametrize("table", SUPPORTED_TABLES)
def test_read_table_converges(simulator, table):  # pylint: disable=unused-argument
    """``read_table`` reaches a stable offset when fed its own output.

    The shared ``test_read_terminates`` skips partitioned tables; this pins
    ``read_table`` for them too.
    """
    fresh = PowerBiSemanticModelLakeflowConnect(dict(_REPLAY_CONFIG))
    opts = _TABLE_OPTIONS.get(table, {})
    offset: dict = {}
    for _ in range(20):
        iterator, next_offset = fresh.read_table(table, offset, opts)
        list(iterator)
        if next_offset == offset:
            return
        offset = next_offset
    pytest.fail(f"[{table}] read_table did not converge in 20 calls")


# -- scanner status branches -------------------------------------------------


def _scan_of(*datasets):
    return {"workspaces": [{"id": "ws-1", "datasets": list(datasets)}]}


def test_scan_without_any_schema_raises(connector, monkeypatch):
    """Metadata scanning switched off must not empty the three snapshots."""
    scan = _scan_of({"id": "ds-1"}, {"id": "ds-2"})
    monkeypatch.setattr(connector, "_run_scan", lambda *_a: scan)
    for table in SCANNER_TABLES:
        with pytest.raises(PowerBiApiError, match="metadata scanning"):
            _read_all(connector, table)


@pytest.mark.parametrize(
    "scan",
    [_scan_of(), _scan_of({"id": "ds-1", "tables": []}, {"id": "ds-2"})],
    ids=["no-datasets", "one-has-tables"],
)
def test_scan_with_some_schema_is_accepted(connector, monkeypatch, scan):
    monkeypatch.setattr(connector, "_run_scan", lambda *_a: scan)
    records, _ = _read_all(connector, DATASET_TABLES)
    assert records == []


def test_scan_result_without_workspaces_raises(connector, monkeypatch):
    monkeypatch.setattr(connector, "_run_scan", lambda *_a: {})
    with pytest.raises(PowerBiApiError, match="'workspaces' list"):
        _read_all(connector, DATASET_TABLES)


def _stub_scan_status(connector_, monkeypatch, status):
    original_get = connector_._client.get  # pylint: disable=protected-access

    def fake(url, *args, **kwargs):
        if "/scanStatus/" in url:
            return {"id": "scan-1", "status": status}
        return original_get(url, *args, **kwargs)

    monkeypatch.setattr(connector_._client, "get", fake)  # pylint: disable=protected-access


def test_scan_failed_status_raises(connector, monkeypatch):
    _stub_scan_status(connector, monkeypatch, "Failed")
    with pytest.raises(PowerBiApiError, match="failed"):
        connector._await_scan("scan-1", {})  # pylint: disable=protected-access


def test_scan_timeout_raises_and_polls_at_least_one_second(connector, monkeypatch):
    _stub_scan_status(connector, monkeypatch, "Running")
    clock = iter(range(0, 10_000, 1))
    monkeypatch.setattr(
        "databricks.labs.community_connector.sources.power_bi_semantic_model."
        "power_bi_semantic_model.time.monotonic",
        lambda: next(clock),
    )
    sleeps: list[float] = []
    monkeypatch.setattr(
        "databricks.labs.community_connector.sources.power_bi_semantic_model."
        "power_bi_semantic_model.time.sleep",
        sleeps.append,
    )
    with pytest.raises(PowerBiApiError, match="did not complete"):
        connector._await_scan(  # pylint: disable=protected-access
            "scan-1", {"scan_poll_seconds": "0", "scan_timeout_seconds": "5"}
        )
    assert sleeps and min(sleeps) >= 1, "scan_poll_seconds=0 must not busy-poll"


# -- dax_query_result (executeQueries) --------------------------------------
#
# The simulator's handler returns a fixed 5-row result whose columns are the
# five DAX names in ``_DAX_COLUMN_SPECS``; the last row is the BLANK() case
# (``Sales[OrderDate]`` and ``Sales[Amount]`` both null).


def _dax_post_urls(connector_, monkeypatch) -> list[str]:
    """Record every executeQueries URL the connector POSTs to."""
    seen: list[str] = []
    original_post = connector_._client.post  # pylint: disable=protected-access

    def spy(url, *args, **kwargs):
        if "executeQueries" in url:
            seen.append(url)
        return original_post(url, *args, **kwargs)

    monkeypatch.setattr(connector_._client, "post", spy)  # pylint: disable=protected-access
    return seen


def test_dax_is_empty_until_a_query_is_configured(connector):
    """No ``dax_query`` means no work — by design, not a bug.

    The other six tables share the pipeline with this one; a pipeline that
    never opted into DAX must not be failed by it, so the table degrades to
    zero partitions rather than raising.
    """
    assert connector.get_partitions(DAX_QUERY_RESULT, {}) == []
    records, offset = _read_all(connector, DAX_QUERY_RESULT, {})
    assert records == []
    assert offset == {}


def test_dax_missing_query_still_reports_metadata_and_schema(connector):
    """Discovery must work on an un-configured table, or planning breaks."""
    meta = connector.read_table_metadata(DAX_QUERY_RESULT, {})
    assert meta["ingestion_type"] == "snapshot"
    assert meta["primary_keys"] == ["dataset_id", "query_hash", "row_index"]
    assert meta["cursor_field"] is None
    assert connector.get_table_schema(DAX_QUERY_RESULT, {}) is DAX_QUERY_RESULT_SCHEMA


def test_dax_is_a_single_unpaged_partition(connector, monkeypatch):
    """executeQueries is one POST: not pageable, no range filter, no fan-out.

    The endpoint's budget is 120 requests/minute for the whole *tenant*, so a
    regression that paged or fanned this out would be expensive and silent.
    """
    partitions = connector.get_partitions(DAX_QUERY_RESULT, _DAX_TYPED_OPTIONS)
    assert len(partitions) == 1
    assert partitions[0] == {"kind": "dax_query"}

    posts = _dax_post_urls(connector, monkeypatch)
    records = list(connector.read_partition(DAX_QUERY_RESULT, partitions[0], _DAX_TYPED_OPTIONS))
    assert records
    assert len(posts) == 1, f"expected exactly one executeQueries POST, got {posts}"
    assert posts[0].endswith("/groups/ws-1/datasets/ds-1/executeQueries")


def test_dax_typed_mode_builds_declared_columns(connector):
    """``dax_columns`` turns the result into real Spark columns."""
    schema = connector.get_table_schema(DAX_QUERY_RESULT, _DAX_TYPED_OPTIONS)
    by_name = {field.name: field for field in schema.fields}

    # Connector-contributed identity + trailer columns survive in both modes.
    for name in (
        "workspace_id",
        "dataset_id",
        "query_hash",
        "row_index",
        "row_json",
        "ingestion_timestamp",
    ):
        assert name in by_name, f"{name} missing from the typed schema"
    assert "columns" not in by_name, "the map fallback must not appear once dax_columns is declared"

    assert isinstance(by_name["region"].dataType, StringType)
    assert isinstance(by_name["order_date"].dataType, TimestampType)
    assert isinstance(by_name["amount"].dataType, DoubleType)
    assert isinstance(by_name["total_units"].dataType, LongType)
    assert isinstance(by_name["is_target_met"].dataType, BooleanType)
    # DAX emits BLANK() freely, so every declared column has to be nullable.
    assert all(by_name[spec["name"]].nullable for spec in _DAX_COLUMN_SPECS)


def test_dax_typed_mode_lands_values_under_the_spark_names(connector):
    records, _ = _read_all(connector, DAX_QUERY_RESULT, _DAX_TYPED_OPTIONS)
    assert len(records) == 5

    first = records[0]
    assert first["region"] == "North"
    assert first["amount"] == 15230.75
    assert first["total_units"] == 412
    assert first["is_target_met"] is True
    # The bracketed DAX names never leak into the record.
    assert not [key for key in first if "[" in key]

    # BLANK() with includeNulls arrives as a JSON null, not a dropped key.
    blank_row = records[-1]
    assert blank_row["region"] == "Unassigned"
    assert blank_row["order_date"] is None
    assert blank_row["amount"] is None


def test_dax_map_mode_keeps_dax_names_and_stringifies(connector):
    """Without ``dax_columns`` the query's own columns live in a string map."""
    schema = connector.get_table_schema(DAX_QUERY_RESULT, _DAX_MAP_OPTIONS)
    assert schema == DAX_QUERY_RESULT_SCHEMA
    columns_field = schema["columns"]
    assert isinstance(columns_field.dataType, MapType)
    assert isinstance(columns_field.dataType.keyType, StringType)
    assert isinstance(columns_field.dataType.valueType, StringType)

    records, _ = _read_all(connector, DAX_QUERY_RESULT, _DAX_MAP_OPTIONS)
    assert len(records) == 5

    expected_keys = {spec["dax"] for spec in _DAX_COLUMN_SPECS}
    for record in records:
        assert set(record["columns"]) == expected_keys
        assert all(value is None or isinstance(value, str) for value in record["columns"].values())

    first = records[0]["columns"]
    assert first["Sales[Region]"] == "North"
    assert first["Sales[Amount]"] == "15230.75"
    assert first["[Total Units]"] == "412"
    # JSON's "true"/"false" round-trips better than Python's "True"/"False".
    assert first["[Is Target Met]"] == "true"
    assert records[-1]["columns"]["Sales[Amount]"] is None


@pytest.mark.parametrize("options", [_DAX_MAP_OPTIONS, _DAX_TYPED_OPTIONS])
def test_dax_identity_and_trailer_columns_are_mode_independent(connector, options):
    """Both schema modes carry the same connector-contributed columns."""
    records, _ = _read_all(connector, DAX_QUERY_RESULT, options)
    assert records

    for index, record in enumerate(records):
        assert record["workspace_id"] == "ws-1"
        assert record["dataset_id"] == "ds-1"
        assert record["query_hash"] == query_fingerprint(_DAX_QUERY)
        assert record["row_index"] == index
        assert record["ingestion_timestamp"]
        # row_json is the lossless copy, kept in both modes — it is where
        # columns the user did not declare in dax_columns survive.
        assert json.loads(record["row_json"]).keys() == {spec["dax"] for spec in _DAX_COLUMN_SPECS}


def _read_dax_on_a_fresh_instance(options):
    """Read ``dax_query_result`` on a brand-new connector.

    ``_snapshot_emitted`` is keyed by table name alone, so one instance emits
    the DAX table exactly once no matter what options the second call passes.
    Any test that needs two different configurations has to use two instances —
    which is also what two pipeline triggers actually look like.
    """
    fresh = PowerBiSemanticModelLakeflowConnect(dict(_REPLAY_CONFIG))
    records, _ = _read_all(fresh, DAX_QUERY_RESULT, options)
    return records


def test_dax_query_hash_ignores_reformatting_but_not_edits(simulator):  # pylint: disable=unused-argument
    """The PK is (dataset, query, row) — reformatting must not orphan rows."""
    baseline = _read_dax_on_a_fresh_instance(_DAX_MAP_OPTIONS)
    same = _read_dax_on_a_fresh_instance(
        dict(_DAX_MAP_OPTIONS, dax_query=f"  {_DAX_QUERY.replace(' ', '  ')}  ")
    )
    different = _read_dax_on_a_fresh_instance(dict(_DAX_MAP_OPTIONS, dax_query="EVALUATE Products"))

    assert baseline and same and different
    assert baseline[0]["query_hash"] == same[0]["query_hash"]
    assert baseline[0]["query_hash"] != different[0]["query_hash"]


def test_dax_request_body_carries_serializer_and_impersonation(
    simulator,
    monkeypatch,  # pylint: disable=unused-argument
):
    """``includeNulls`` and RLS impersonation have to reach the wire.

    Without ``includeNulls`` a BLANK() cell is dropped from the row object
    entirely, which silently shifts a typed column to null for the wrong rows.
    """
    bodies: list[dict] = []

    def read_capturing_body(options):
        fresh = PowerBiSemanticModelLakeflowConnect(dict(_REPLAY_CONFIG))
        original_post = fresh._client.post  # pylint: disable=protected-access

        def spy(url, *args, **kwargs):
            if "executeQueries" in url:
                bodies.append(kwargs.get("json_body"))
            return original_post(url, *args, **kwargs)

        monkeypatch.setattr(fresh._client, "post", spy)  # pylint: disable=protected-access
        _read_all(fresh, DAX_QUERY_RESULT, options)

    read_capturing_body(_DAX_MAP_OPTIONS)
    assert bodies[0]["queries"] == [{"query": _DAX_QUERY}]
    assert bodies[0]["serializerSettings"] == {"includeNulls": True}
    assert "impersonatedUserName" not in bodies[0]

    read_capturing_body(
        dict(
            _DAX_MAP_OPTIONS,
            include_nulls="false",
            impersonated_user_name="analyst@contoso.com",
        )
    )
    assert bodies[1]["serializerSettings"] == {"includeNulls": False}
    assert bodies[1]["impersonatedUserName"] == "analyst@contoso.com"


def test_dax_infers_the_model_from_singular_allow_lists(connector):
    """A pipeline already scoped by ``dataset_ids`` need not repeat itself."""
    records, _ = _read_all(
        connector,
        DAX_QUERY_RESULT,
        {
            "dax_query": _DAX_QUERY,
            "workspace_ids": "ws-solo",
            "dataset_ids": "ds-solo",
        },
    )
    assert records
    assert records[0]["workspace_id"] == "ws-solo"
    assert records[0]["dataset_id"] == "ds-solo"


@pytest.mark.parametrize(
    "options, expected",
    [
        # Query set but no model to run it against.
        ({"dax_query": _DAX_QUERY}, "workspace_id"),
        ({"dax_query": _DAX_QUERY, "workspace_id": "ws-1"}, "dataset_id"),
        # Ambiguous: one DAX query is only meaningful against one model.
        (
            {
                "dax_query": _DAX_QUERY,
                "workspace_ids": "ws-1,ws-2",
                "dataset_id": "ds-1",
            },
            "workspace_id",
        ),
        (
            {
                "dax_query": _DAX_QUERY,
                "workspace_id": "ws-1",
                "dataset_ids": "ds-1,ds-2",
            },
            "dataset_id",
        ),
    ],
)
def test_dax_misconfigured_model_raises(connector, options, expected):
    with pytest.raises(ValueError) as excinfo:
        _read_all(connector, DAX_QUERY_RESULT, options)
    assert expected in str(excinfo.value)


@pytest.mark.parametrize(
    "dax_columns, expected",
    [
        ("not json at all", "not valid JSON"),
        ('{"dax": "Sales[Region]"}', "must be a JSON array"),
        ("[42]", "must be an object"),
        ('["Sales[Region]"]', "must be an object"),
        ('[{"dax_name": "Sales[Region]"}]', "missing the required 'dax' key"),
        ('[{"dax": "Sales[Amount]", "name": "amount", "type": "decimal"}]', "unsupported type"),
        ('[{"name": "region"}]', "missing the required 'dax' key"),
        # Reserved: would collide with a connector-contributed column.
        ('[{"dax": "Sales[Region]", "name": "row_json"}]', "reserved column name"),
        ('[{"dax": "Sales[Amount]", "name": "columns"}]', "reserved column name"),
        (
            '[{"dax": "Sales[Region]", "name": "r"}, {"dax": "Sales[Amount]", "name": "r"}]',
            "more than once",
        ),
        (
            '[{"dax": "Sales[Amount]", "name": "amount", "type": "geography"}]',
            "unsupported type",
        ),
    ],
)
def test_dax_bad_columns_option_raises(connector, dax_columns, expected):
    """A typo in ``dax_columns`` must fail loudly, not land an all-null column.

    It has to fail on both surfaces: schema resolution happens at planning
    time, well before any read.
    """
    options = dict(_DAX_MAP_OPTIONS, dax_columns=dax_columns)

    with pytest.raises(ValueError) as schema_error:
        connector.get_table_schema(DAX_QUERY_RESULT, options)
    assert expected in str(schema_error.value)

    with pytest.raises(ValueError) as read_error:
        _read_all(connector, DAX_QUERY_RESULT, options)
    assert expected in str(read_error.value)


def test_dax_declared_column_the_query_never_returns_is_null(connector):
    """A declared-but-absent column nulls out rather than failing the batch.

    It is a configuration error, but row_json still carries the truth, so
    failing every row would cost more than it catches.
    """
    options = dict(
        _DAX_MAP_OPTIONS,
        dax_columns=json.dumps(
            [
                {"dax": "Sales[Region]", "name": "region", "type": "string"},
                {"dax": "Sales[Nonexistent]", "name": "ghost", "type": "string"},
            ]
        ),
    )
    records, _ = _read_all(connector, DAX_QUERY_RESULT, options)
    assert records
    assert all(record["ghost"] is None for record in records)
    assert records[0]["region"] == "North"
    assert "Sales[Nonexistent]" not in json.loads(records[0]["row_json"])


def test_dax_error_envelope_is_raised_not_swallowed(connector):
    """executeQueries reports per-result errors in a 200 body.

    Returning an empty table for those would look like "the model has no
    matching rows", which is exactly the wrong signal for a broken query.
    """
    extract = type(connector)._extract_dax_rows  # pylint: disable=protected-access

    for envelope in (
        {"error": {"code": "DatasetExecuteQueriesError"}},
        {"results": [{"error": {"code": "QueryUserError"}}]},
        {"results": [{"tables": [{"error": {"code": "TableError"}}]}]},
        {},
    ):
        with pytest.raises(PowerBiApiError):
            extract(envelope)


@pytest.mark.parametrize(
    "count, width, capped",
    [
        (99_999, 1, False),
        (100_000, 1, True),
        # 15 columns: only 66,666 whole rows fit in 1,000,000 values.
        (66_665, 15, False),
        (66_666, 15, True),
        (0, 0, False),
    ],
)
def test_dax_result_at_the_cap_raises(connector, count, width, capped):
    """A partial result would delete the missing rows from the snapshot."""
    row = {f"c{i}": 1 for i in range(width)}
    rows = [row] * count
    if capped:
        with pytest.raises(PowerBiApiError, match="cut off"):
            connector._raise_if_truncated(rows)  # pylint: disable=protected-access
    else:
        connector._raise_if_truncated(rows)  # pylint: disable=protected-access


def test_dax_read_checks_both_caps(connector, monkeypatch):
    """The read passes the size cap to the client and checks the row cap."""
    seen: list[dict] = []

    def fake(_url, **kwargs):
        seen.append(kwargs)
        return {"results": [{"tables": [{"rows": [{"[a]": 1}] * 100_000}]}]}

    monkeypatch.setattr(connector._client, "post", fake)  # pylint: disable=protected-access
    with pytest.raises(PowerBiApiError, match="cut off"):
        _read_all(connector, DAX_QUERY_RESULT, _DAX_MAP_OPTIONS)
    assert seen[0]["max_response_bytes"] == 15_000_000


def test_dax_snapshot_emits_once_then_re_emits_on_a_new_instance(connector):
    """The snapshot guard is instance state, and it covers DAX too.

    Its offset is always ``{}``, so a second read within one trigger has to be
    empty; a new trigger builds a new connector and re-runs the query.
    """
    first, first_offset = _read_all(connector, DAX_QUERY_RESULT, _DAX_TYPED_OPTIONS)
    assert len(first) == 5
    assert first_offset == {}

    second, _ = _read_all(connector, DAX_QUERY_RESULT, _DAX_TYPED_OPTIONS)
    assert second == []

    fresh = PowerBiSemanticModelLakeflowConnect(dict(_REPLAY_CONFIG))
    refetched, _ = _read_all(fresh, DAX_QUERY_RESULT, _DAX_TYPED_OPTIONS)
    assert len(refetched) == len(first)
