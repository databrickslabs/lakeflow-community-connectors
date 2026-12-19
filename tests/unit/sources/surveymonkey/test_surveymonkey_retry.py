"""Retry and empty-on-error handling in SurveymonkeyLakeflowConnect._make_request."""
# pylint: disable=protected-access
from unittest.mock import MagicMock, patch

import pytest

from databricks.labs.community_connector.sources.surveymonkey.surveymonkey import (
    SurveymonkeyLakeflowConnect,
)

_MODULE = "databricks.labs.community_connector.sources.surveymonkey.surveymonkey"
_URL = "https://api.surveymonkey.com/v3/surveys"


def _connector():
    return SurveymonkeyLakeflowConnect({"access_token": "stand-in-token"})


def _response(status_code, payload=None, headers=None, text=""):
    resp = MagicMock()
    resp.status_code = status_code
    resp.headers = headers or {}
    resp.json.return_value = payload
    resp.text = text
    return resp


def test_429_then_200_returns_payload_after_one_wait():
    conn = _connector()
    limited = _response(429, headers={"X-Ratelimit-App-Global-Minute-Reset": "5"})
    ok = _response(200, payload={"data": [{"id": "1"}]})
    with patch(f"{_MODULE}.requests.get", side_effect=[limited, ok]) as get, patch(
        f"{_MODULE}.time.sleep"
    ) as sleep:
        result = conn._make_request(_URL)

    assert result == {"data": [{"id": "1"}]}
    assert [c.args for c in sleep.call_args_list] == [(5,)]
    assert get.call_count == 2


def test_429_wait_is_capped_at_60_seconds():
    conn = _connector()
    limited = _response(429, headers={"X-Ratelimit-App-Global-Minute-Reset": "120"})
    ok = _response(200, payload={"data": [{"id": "1"}]})
    with patch(f"{_MODULE}.requests.get", side_effect=[limited, ok]) as get, patch(
        f"{_MODULE}.time.sleep"
    ) as sleep:
        result = conn._make_request(_URL)

    assert result == {"data": [{"id": "1"}]}
    assert [c.args for c in sleep.call_args_list] == [(60,)]
    assert get.call_count == 2


def test_429_on_every_try_raises_max_retries():
    conn = _connector()
    limited = _response(429, headers={"X-Ratelimit-App-Global-Minute-Reset": "1"})
    with patch(f"{_MODULE}.requests.get", return_value=limited) as get, patch(
        f"{_MODULE}.time.sleep"
    ):
        with pytest.raises(Exception, match="Max retries exceeded"):
            conn._make_request(_URL)

    assert get.call_count == 3


def test_403_with_allow_empty_on_error_returns_empty_data():
    conn = _connector()
    forbidden = _response(403, text="forbidden")
    with patch(f"{_MODULE}.requests.get", return_value=forbidden), patch(
        f"{_MODULE}.time.sleep"
    ) as sleep:
        result = conn._make_request(_URL, allow_empty_on_error=True)

    assert result == {"data": []}
    assert sleep.call_count == 0


def test_403_without_allow_empty_on_error_raises():
    conn = _connector()
    forbidden = _response(403, text="forbidden")
    with patch(f"{_MODULE}.requests.get", return_value=forbidden), patch(
        f"{_MODULE}.time.sleep"
    ):
        with pytest.raises(Exception, match="403"):
            conn._make_request(_URL)
