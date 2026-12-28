"""HTTP client behaviour: retry logging, the 401 hint, and stale v1 pagination.

A stand-in session is needed because there is no Pipedrive account to return
429, 401 or a stale ``next_start``.  Sleeps are stubbed so retries run instantly.
"""

import logging

import pytest

from databricks.labs.community_connector.sources.pipedrive import pipedrive_utils
from databricks.labs.community_connector.sources.pipedrive.pipedrive_utils import (
    PipedriveAPIError,
    PipedriveClient,
)


class _Response:
    def __init__(self, status_code, body=None, headers=None, text=""):
        self.status_code = status_code
        self._body = body
        self.headers = headers or {}
        self.text = text

    def json(self):
        return self._body


class _Session:
    """Returns the queued responses in order, and records each requested URL."""

    def __init__(self, responses):
        self._responses = list(responses)
        self.urls = []

    def get(self, url, params=None, timeout=None):  # pylint: disable=unused-argument
        self.urls.append(url)
        return self._responses.pop(0)


@pytest.fixture
def no_sleep(monkeypatch):
    monkeypatch.setattr(pipedrive_utils.time, "sleep", lambda _seconds: None)


def _client(responses):
    client = PipedriveClient("token", "https://example.pipedrive.com")
    client._session = _Session(responses)  # pylint: disable=protected-access
    return client


def test_each_retry_logs_path_status_attempt_and_daily_budget(no_sleep, caplog):
    client = _client(
        [
            _Response(429, headers={"x-daily-requests-left": "0"}),
            _Response(200, body={"success": True, "data": []}),
        ]
    )
    with caplog.at_level(logging.WARNING):
        client.get_json("/api/v2/deals", {})

    messages = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(messages) == 1
    assert "/api/v2/deals" in messages[0]
    assert "HTTP 429" in messages[0]
    assert "attempt 1 of" in messages[0]
    assert "x-daily-requests-left: 0" in messages[0]
    assert "token" not in messages[0]


def test_401_names_the_api_token_as_the_likely_cause(no_sleep):
    client = _client([_Response(401, body={"success": False}, headers={"Content-Type": "application/json"}, text='{"error":"Unauthorized"}')])
    with pytest.raises(PipedriveAPIError, match="HTTP 401") as info:
        client.get_json("/api/v2/deals", {})
    assert "`api_token`" in str(info.value)
    assert info.value.status_code == 401


def test_v1_page_that_does_not_advance_raises_instead_of_ending_early():
    client = PipedriveClient("token", "https://example.pipedrive.com")
    requested = []

    def stuck_page(path, params):  # pylint: disable=unused-argument
        requested.append(params["start"])
        return {
            "data": [{"id": 1}],
            "additional_data": {"pagination": {"more_items_in_collection": True, "next_start": 0}},
        }

    client.get_json = stuck_page
    with pytest.raises(PipedriveAPIError, match="next_start that did not advance"):
        list(client.iter_v1_pages("/v1/notes", {"limit": 1, "start": 0}))
    assert requested == [0]
