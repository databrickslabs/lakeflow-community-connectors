"""Tests for the Energy Quantified HTTP retry loop.

``request_with_retry`` is replaced by a fake in the paging tests, so
these drive it directly with a fake session that fails first and then
succeeds.  ``time.sleep`` is patched out so the backoff costs nothing.
"""

import logging

import pytest
import requests

from databricks.labs.community_connector.sources.energy_quantified import (
    energy_quantified_utils as eq_utils,
)

# pylint: disable-next=line-too-long
from databricks.labs.community_connector.sources.energy_quantified.energy_quantified_schemas import (
    MAX_RETRIES,
)

URL = "https://app.energyquantified.com/api/metadata/curves/"


def _response(status: int) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response._content = b"[]"  # pylint: disable=protected-access
    return response


class FakeSession:
    """Returns (or raises) each scripted outcome in turn, then repeats the last."""

    def __init__(self, outcomes: list) -> None:
        self._outcomes = outcomes
        self.calls = 0

    def get(self, _url, params=None, timeout=None, allow_redirects=True):
        del params, timeout, allow_redirects
        outcome = self._outcomes[min(self.calls, len(self._outcomes) - 1)]
        self.calls += 1
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


class NoWaitLimiter:
    def wait(self) -> None:
        return None


@pytest.fixture(name="sleeps")
def _no_sleep(monkeypatch) -> list[float]:
    sleeps: list[float] = []
    monkeypatch.setattr(eq_utils.time, "sleep", sleeps.append)
    return sleeps


def _call(session: FakeSession) -> requests.Response:
    return eq_utils.request_with_retry(session, "GET", URL, rate_limiter=NoWaitLimiter())


@pytest.mark.parametrize("status", [429, 500, 503])
def test_retriable_status_is_retried_then_succeeds(sleeps, status):
    # Arrange
    session = FakeSession([_response(status), _response(200)])

    # Act
    response = _call(session)

    # Assert
    assert response.status_code == 200
    assert session.calls == 2
    assert len(sleeps) == 1


def test_retry_after_header_sets_the_wait(sleeps):
    # Arrange
    throttled = _response(429)
    throttled.headers["Retry-After"] = "3"
    session = FakeSession([throttled, _response(200)])

    # Act
    _call(session)

    # Assert: Retry-After plus up to 1s of jitter.
    assert 3.0 <= sleeps[0] <= 4.0


@pytest.mark.parametrize(
    "error",
    [
        requests.ConnectionError("connection reset"),
        requests.Timeout("read timed out"),
        # Raised when the connection drops while the body is being read.
        requests.exceptions.ChunkedEncodingError("connection broken mid-body"),
    ],
)
def test_transport_error_is_retried_then_succeeds(sleeps, error):
    # Arrange
    session = FakeSession([error, _response(200)])

    # Act
    response = _call(session)

    # Assert
    assert response.status_code == 200
    assert session.calls == 2
    assert len(sleeps) == 1


def test_transport_error_is_raised_after_the_last_attempt(sleeps):
    # Arrange
    session = FakeSession([requests.ConnectionError("connection reset")])

    # Act / Assert
    with pytest.raises(requests.ConnectionError):
        _call(session)
    assert session.calls == MAX_RETRIES
    assert len(sleeps) == MAX_RETRIES - 1


def test_retriable_status_returns_last_response_after_the_last_attempt(sleeps):
    # Arrange
    session = FakeSession([_response(503)])

    # Act
    response = _call(session)

    # Assert
    assert response.status_code == 503
    assert session.calls == MAX_RETRIES
    assert len(sleeps) == MAX_RETRIES - 1


def test_non_retriable_status_is_not_retried(sleeps):
    # Arrange
    session = FakeSession([_response(404)])

    # Act
    response = _call(session)

    # Assert
    assert response.status_code == 404
    assert session.calls == 1
    assert not sleeps


def test_retries_are_logged_at_warning_with_attempt_number(sleeps, caplog):
    # Arrange
    session = FakeSession([_response(429), _response(200)])

    # Act
    with caplog.at_level(logging.WARNING, logger=eq_utils.__name__):
        _call(session)

    # Assert
    assert sleeps
    message = caplog.records[0].getMessage()
    assert caplog.records[0].levelno == logging.WARNING
    assert "HTTP 429" in message
    assert f"retry 1 of {MAX_RETRIES - 1}" in message
