"""Standard-table reads: the checkpoint reaches the search, and every read retries.

rahulkhanna-dbl, 2026-12-10: assert the posted ``GTE`` value comes from the
checkpoint, and send the object list GET, the search POST and the properties
GET through the same retrying client as the association reads.
"""

from datetime import datetime, timezone
from unittest import mock

import pytest
import requests

from tests.unit.sources.hubspot.test_hubspot_custom_objects import _connector_class, _Response

CHECKPOINT = "2024-03-01T12:34:56.789Z"
CHECKPOINT_MS = str(
    int(datetime(2024, 3, 1, 12, 34, 56, 789000, tzinfo=timezone.utc).timestamp() * 1000)
)
PROPERTIES = {"results": [{"name": "lastmodifieddate", "type": "datetime"}]}


def _get(url, **_kwargs):
    if "schemas" in url:
        return _Response({"results": []})
    if "/crm/properties/" in url:
        return _Response(PROPERTIES)
    return _Response({"results": [], "paging": {}})


def _search_filters(post):
    bodies = [call.kwargs["json"] for call in post.call_args_list if "/search" in call.args[0]]
    assert bodies, "no search POST was sent"
    return [f for body in bodies for group in body["filterGroups"] for f in group["filters"]]


@pytest.mark.parametrize("generated", [False, True])
def test_search_gte_filter_comes_from_the_checkpoint(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    empty = _Response({"results": [], "paging": {}, "total": 0})
    with mock.patch("requests.get", side_effect=_get), mock.patch(
        "requests.post", return_value=empty
    ) as post:
        records, _ = conn.read_table("contacts", {"updatedAt": CHECKPOINT}, {})
        list(records)
    gte = [f for f in _search_filters(post) if f["operator"] == "GTE"]
    assert gte == [
        {"propertyName": "lastmodifieddate", "operator": "GTE", "value": CHECKPOINT_MS}
    ]


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("route", ["properties", "object-list", "object-search"])
def test_standard_reads_retry_through_the_shared_client(generated, route, caplog):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    unavailable = _Response(status_code=503, headers={"Retry-After": "0"})
    failed = {"done": False}

    def get(url, **kwargs):
        listing = "/crm/objects/" in url and "/search" not in url
        if not failed["done"] and (
            (route == "properties" and "/crm/properties/" in url)
            or (route == "object-list" and listing)
        ):
            failed["done"] = True
            return unavailable
        return _get(url, **kwargs)

    def post(url, **_kwargs):
        if route == "object-search" and not failed["done"]:
            failed["done"] = True
            return unavailable
        return _Response({"results": [], "paging": {}, "total": 0})

    offset = {"updatedAt": CHECKPOINT} if route == "object-search" else {}
    with mock.patch("requests.get", side_effect=get), mock.patch(
        "requests.post", side_effect=post
    ):
        records, _ = conn.read_table("contacts", offset, {})
        assert list(records) == []
    assert failed["done"]
    conn._http._sleep.assert_called_once_with(0.0)
    assert "retry 1/5 after HTTP 503" in caplog.text
    assert "path=/crm/" in caplog.text


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize(
    "error_type",
    [
        requests.ConnectionError,
        requests.Timeout,
        requests.exceptions.ChunkedEncodingError,
    ],
)
def test_transient_transport_retries_log_safe_request_details(
    generated, error_type, caplog
):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    url = "https://api.hubapi.com/crm/objects/contacts?access_token=private"
    with mock.patch(
        "requests.post",
        side_effect=[error_type("connection detail"), _Response({})],
    ) as post:
        conn._http.post(url, {}, operation="object-search POST")

    assert post.call_count == 2
    conn._http._sleep.assert_called_once_with(1.0)
    assert "object-search POST retry 1/5" in caplog.text
    assert error_type.__name__ in caplog.text
    assert "/crm/objects/contacts" in caplog.text
    assert "access_token" not in caplog.text
    assert "connection detail" not in caplog.text


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize(
    "error_type",
    [
        requests.exceptions.SSLError,
        requests.exceptions.InvalidHeader,
        requests.exceptions.InvalidURL,
    ],
)
def test_permanent_transport_errors_fail_without_retry(generated, error_type, caplog):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    conn._http._sleep = mock.Mock()
    url = "https://api.hubapi.com/crm/objects/contacts?access_token=private"
    with mock.patch("requests.get", side_effect=error_type("private detail")) as get:
        with pytest.raises(RuntimeError, match=f"request error={error_type.__name__}") as exc:
            conn._http.get(url, operation="object-list GET")

    get.assert_called_once()
    conn._http._sleep.assert_not_called()
    assert "/crm/objects/contacts" in str(exc.value)
    assert "access_token" not in str(exc.value)
    assert "private detail" not in str(exc.value)
    assert "retry" not in caplog.text.lower()
