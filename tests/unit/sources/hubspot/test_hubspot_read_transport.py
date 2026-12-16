"""Standard-table reads: the checkpoint reaches the search, and every read retries.

rahulkhanna-dbl, 2026-12-10: assert the posted ``GTE`` value comes from the
checkpoint, and send the object list GET, the search POST and the properties
GET through the same retrying client as the association reads.
"""

from datetime import datetime, timezone
from unittest import mock

import pytest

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
def test_search_lower_bound_comes_from_the_checkpoint(generated):
    conn = _connector_class(generated)({"access_token": "test-only-token"})
    empty = _Response({"results": [], "paging": {}, "total": 0})
    with mock.patch("requests.get", side_effect=_get), mock.patch(
        "requests.post", return_value=empty
    ) as post:
        records, _ = conn.read_table("contacts", {"updatedAt": CHECKPOINT}, {})
        list(records)
    # From #326 on, a checkpoint is exclusive (GT) and the search is capped at
    # the connector's init time (LTE); the lower bound still comes from it.
    lower = [f for f in _search_filters(post) if f["operator"] in ("GT", "GTE")]
    assert lower == [
        {"propertyName": "lastmodifieddate", "operator": "GT", "value": CHECKPOINT_MS}
    ]


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("route", ["properties", "object-list", "object-search"])
def test_standard_reads_retry_through_the_shared_client(generated, route):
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
