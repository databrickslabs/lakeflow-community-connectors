"""Cm360Client retry, error-reason and decoding behaviour, without a simulator."""

import json
import logging
from zoneinfo import ZoneInfo

import pytest
import requests

from databricks.labs.community_connector.sources.google_cm360 import google_cm360 as module
from databricks.labs.community_connector.sources.google_cm360 import (
    google_cm360_client as client_module,
)


class FakeSession:
    def __init__(self, outcomes):
        self.outcomes, self.calls, self.headers = list(outcomes), [], {}

    def request(self, method, url, **kwargs):
        del url, kwargs
        self.calls.append(method)
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def fake_response(status, body=None, content_type="application/json"):
    response = requests.Response()
    response.status_code = status
    response.headers["Content-Type"] = content_type
    response._content = body if isinstance(body, bytes) else json.dumps(body or {}).encode()
    # requests' HTTP adapter sets this from the headers (ISO-8859-1 for text/* without charset).
    response.encoding = requests.utils.get_encoding_from_headers(response.headers)
    return response


def fake_client(monkeypatch, outcomes):
    monkeypatch.setattr(module.time, "sleep", lambda _seconds: None)
    client = module.Cm360Client("token", "123")
    client._session = FakeSession(outcomes)
    return client


@pytest.mark.parametrize("error", [requests.ConnectionError("reset"), requests.ReadTimeout("slow")])
def test_get_retries_transport_errors(monkeypatch, error):
    client = fake_client(monkeypatch, [error, fake_response(200, {"status": "REPORT_AVAILABLE"})])
    assert client.get_file("1", "2")["status"] == "REPORT_AVAILABLE"
    assert client._session.calls == ["GET", "GET"]


def test_delete_retries_transport_errors(monkeypatch):
    client = fake_client(monkeypatch, [requests.ConnectionError("reset"), fake_response(204)])
    client.delete_report("1")
    assert client._session.calls == ["DELETE", "DELETE"]


def test_post_is_not_retried_after_a_transport_error(monkeypatch):
    client = fake_client(monkeypatch, [requests.ConnectionError("reset")])
    with pytest.raises(module.Cm360ApiError, match="POST .*attempt 1 .*ConnectionError"):
        client.insert_report({"name": "x"})
    assert client._session.calls == ["POST"]


def test_rate_limited_403_is_retried(monkeypatch):
    limited = fake_response(403, {"error": {"errors": [{"reason": "userRateLimitExceeded"}]}})
    client = fake_client(monkeypatch, [limited, fake_response(200, {"status": "PROCESSING"})])
    assert client.get_file("1", "2")["status"] == "PROCESSING"
    assert client._session.calls == ["GET", "GET"]


def test_other_403_names_the_reason_and_hints_at_profile_access(monkeypatch):
    denied = fake_response(403, {"error": {"errors": [{"reason": "insufficientPermissions"}]}})
    client = fake_client(monkeypatch, [denied])
    with pytest.raises(module.Cm360ApiError, match="reason=insufficientPermissions.*profile_id"):
        client.get_file("1", "2")
    assert client._session.calls == ["GET"]


def test_403_without_json_body_reports_unknown_reason(monkeypatch):
    client = fake_client(monkeypatch, [fake_response(403, b"<html>denied</html>", "text/html")])
    with pytest.raises(module.Cm360ApiError, match="reason=unknown"):
        client.get_file("1", "2")


def test_download_decodes_utf8_and_strips_bom_without_charset(monkeypatch):
    body = "﻿Report Name,Café\n".encode("utf-8")
    client = fake_client(monkeypatch, [fake_response(200, body, "text/csv")])
    assert client.download_file("1", "2") == "Report Name,Café\n"


def test_download_of_non_utf8_file_raises_data_error_without_content(monkeypatch):
    body = "Report Name,Caf\xe9\n".encode("latin-1")
    client = fake_client(monkeypatch, [fake_response(200, body, "text/csv")])
    with pytest.raises(module.Cm360DataError, match="report_id=1 file_id=2") as raised:
        client.download_file("1", "2")
    assert "Caf" not in str(raised.value)


def test_retry_status_keys_are_the_retried_status_codes():
    assert module._RETRY_STATUS_KEYS == ("403", "429", "500", "502", "503", "504")


def test_client_deadline_restores_the_previous_bound(monkeypatch):
    monkeypatch.setattr(module.time, "monotonic", lambda: 100.0)
    client = module.Cm360Client("token", "123")
    client._snapshot_deadline = 150.0
    with client.deadline(30) as bound:
        assert bound == 130.0 and client._snapshot_deadline == 130.0
    assert client._snapshot_deadline == 150.0


def test_get_retries_a_reset_in_the_middle_of_a_download(monkeypatch):
    reset = requests.exceptions.ChunkedEncodingError("connection reset mid-body")
    client = fake_client(monkeypatch, [reset, fake_response(200, b"Report Name,x\n", "text/csv")])
    assert client.download_file("1", "2") == "Report Name,x\n"
    assert client._session.calls == ["GET", "GET"]


@pytest.mark.parametrize("row", ["Report Time Zone,UTC", "Report Time Zone,UTC,,"])
def test_report_time_zone_row_tolerates_trailing_empty_cells(row):
    client_module._require_report_time_zone(f"Report Name,x\n{row}\n", ZoneInfo("UTC"))


def test_missing_report_time_zone_row_can_be_allowed_with_a_warning(caplog):
    with caplog.at_level(logging.WARNING):
        client_module._require_report_time_zone(
            "Report Name,x\n", ZoneInfo("UTC"), allow_missing=True)
    assert "Report Time Zone" in caplog.text
    with pytest.raises(module.Cm360ConfigurationError, match="missing"):
        client_module._require_report_time_zone("Report Name,x\n", ZoneInfo("UTC"))


def test_list_reports_follows_pages_and_rejects_a_repeated_page_token(monkeypatch):
    pages = [
        fake_response(200, {"items": [{"id": "1"}], "nextPageToken": "a"}),
        fake_response(200, {"items": [{"id": "2"}]}),
    ]
    assert [r["id"] for r in fake_client(monkeypatch, pages).list_reports()] == ["1", "2"]

    looping = [fake_response(200, {"items": [], "nextPageToken": "a"}) for _ in range(2)]
    with pytest.raises(module.Cm360ApiError, match="invalid pagination"):
        fake_client(monkeypatch, looping).list_reports()
