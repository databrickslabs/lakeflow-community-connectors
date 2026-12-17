"""Unit tests for google_sheets_docs that do not require credentials or live API."""

import json

import pytest

from databricks.labs.community_connector.sources.google_sheets_docs.google_sheets_docs import (
    GoogleSheetsDocsLakeflowConnect,
)


def test_resolve_table_options_extracts_from_table_configs():
    """When options contain tableConfigs (pipeline style), per-table config is extracted."""
    table_configs = {
        "sheet_values": {
            "spreadsheet_id": "abc123",
            "use_first_row_as_header": "true",
            "sheet_name": "Sheet1",
        },
    }
    options = {
        "tableName": "sheet_values",
        "tableConfigs": json.dumps(table_configs),
    }
    resolved = GoogleSheetsDocsLakeflowConnect._resolve_table_options(
        "sheet_values", options
    )
    assert resolved.get("spreadsheet_id") == "abc123"
    assert resolved.get("use_first_row_as_header") == "true"
    assert resolved.get("sheet_name") == "Sheet1"
    assert "tableConfigs" not in resolved


def test_resolve_table_options_passthrough_when_no_table_configs():
    """When options have no tableConfigs, they are returned as-is (e.g. test suite path)."""
    options = {
        "spreadsheet_id": "xyz789",
        "use_first_row_as_header": "true",
    }
    resolved = GoogleSheetsDocsLakeflowConnect._resolve_table_options(
        "sheet_values", options
    )
    assert resolved is options
    assert resolved.get("spreadsheet_id") == "xyz789"


class _DriveResponse:
    status_code = 200

    def __init__(self, body):
        self._body = body

    def raise_for_status(self):
        pass

    def json(self):
        return self._body


@pytest.mark.parametrize(
    "table, options",
    [
        ("spreadsheets", {}),
        ("documents", {}),
        # An alias source_table resolved through connector_table.
        ("my_files", {"connector_table": "spreadsheets"}),
        # Pipeline-style options: the table's config sits under tableConfigs.
        ("my_docs", {"tableConfigs": json.dumps({"my_docs": {"source_type": "documents"}})}),
    ],
)
def test_batch_read_of_drive_listing_returns_every_page(table, options):
    """Drive lists 100 files per call; a snapshot batch read must follow
    pageToken, or the snapshot apply deletes every file past the first page."""
    from databricks.labs.community_connector.sparkpds.lakeflow_datasource import (  # pylint: disable=import-outside-toplevel
        read_whole_table,
    )

    connector = GoogleSheetsDocsLakeflowConnect(
        {"client_id": "id", "client_secret": "secret", "refresh_token": "token"}
    )
    pages = {
        None: {"files": [{"id": "f1"}, {"id": "f2"}], "nextPageToken": "p2"},
        "p2": {"files": [{"id": "f3"}]},
    }
    seen_tokens = []

    def fake_request(method, url, *, params=None, **kwargs):
        token = (params or {}).get("pageToken")
        seen_tokens.append(token)
        return _DriveResponse(pages[token])

    connector._request = fake_request

    records = list(read_whole_table(connector, table, options))

    assert [r["id"] for r in records] == ["f1", "f2", "f3"]
    assert seen_tokens == [None, "p2"]


def test_sheet_values_batch_read_is_a_single_call():
    connector = GoogleSheetsDocsLakeflowConnect(
        {"client_id": "id", "client_secret": "secret", "refresh_token": "token"}
    )
    assert connector.batch_read_follows_offsets("sheet_values", {}) is False
    assert connector.batch_read_follows_offsets("stores", {"connector_table": "sheet_values"}) is False
