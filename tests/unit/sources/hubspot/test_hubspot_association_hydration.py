"""association_hydration: ``legacy`` (default) keeps master's values, ``complete`` repairs.

Master (v0.1.0) filled association columns only from the object-list
``&associations=...`` embedding on full reads and wrote ``[]`` on search
(incremental) and delete reads. Changing that by default would leave existing
tables half-repaired, so complete per-parent hydration is opt-in.
"""

from urllib.parse import parse_qs, urlparse
from unittest import mock

import pytest

from tests.unit.sources.hubspot.test_hubspot_custom_objects import _Response, _connector_class

STAMP = "2024-03-01T00:00:00.000Z"
SCHEMAS = [{"name": "Cars", "objectTypeId": "2-100", "associations": [
    {"fromObjectTypeId": "0-1", "toObjectTypeId": "2-100"},
    {"fromObjectTypeId": "2-100", "toObjectTypeId": "0-1"},
]}]
# HubSpot's embedded list payload: order as returned, one entry per association
# type, so an ID can repeat. Master copied it verbatim.
EMBEDDED = {"companies": {"results": [
    {"id": "9", "type": "contact_to_company"},
    {"id": "10", "type": "contact_to_company"},
    {"id": "9", "type": "contact_to_company_unlabeled"},
]}}


class _Fake:
    def __init__(self):
        self.gets, self.posts = [], []

    def get(self, url, **_kwargs):
        parsed = urlparse(url)
        self.gets.append(url)
        if parsed.path == "/crm/v3/schemas":
            return _Response({"results": SCHEMAS})
        if parsed.path.startswith("/properties/v2/"):
            return _Response([{"name": "email", "type": "string"}])
        query = parse_qs(parsed.query)
        if query.get("archived") == ["true"]:
            return _Response({"results": [{
                "id": "3", "archived": True, "archivedAt": STAMP,
                "updatedAt": STAMP, "properties": {},
            }]})
        record = {"id": "1", "updatedAt": STAMP, "properties": {"email": "a@x"}}
        if "associations" in query:
            record["associations"] = {
                name: EMBEDDED[name]
                for name in query["associations"][0].split(",") if name in EMBEDDED
            }
        return _Response({"results": [record]})

    def post(self, url, json=None, **_kwargs):
        self.posts.append(url)
        if url.endswith("/search"):
            return _Response({"results": [
                {"id": "1", "updatedAt": STAMP, "properties": {"email": "a@x"}}
            ]})
        assert "/crm/v4/associations/" in url
        target = {"companies": ["10", "9"], "2-100": ["7"]}[url.split("/")[-3]]
        return _Response({"status": "COMPLETE", "results": [
            {"from": {"id": item["id"]}, "to": [{"toObjectId": t} for t in target]}
            for item in json["inputs"]
        ]})


def _run(generated, start, options, deletes=False):
    fake = _Fake()
    with mock.patch("requests.get", side_effect=fake.get), \
            mock.patch("requests.post", side_effect=fake.post):
        conn = _connector_class(generated)({"access_token": "test-only-token"})
        if deletes:
            rows, offset = conn.read_table_deletes("contacts", start, options)
        else:
            rows, offset = conn.read_table("contacts", start, options)
        rows = list(rows)
    return rows, offset, fake


@pytest.mark.parametrize("generated", [False, True])
def test_default_full_read_reproduces_masters_embedded_associations(generated):
    rows, offset, fake = _run(generated, {}, {})
    list_urls = [u for u in fake.gets if urlparse(u).path == "/crm/v3/objects/contacts"]
    # Master's exact request: built-in targets ride on the list call.
    assert parse_qs(urlparse(list_urls[0]).query)["associations"] == ["companies"]
    # Master's values: HubSpot order, duplicates kept ("9" before "10").
    assert rows[0]["companies"] == ["9", "10", "9"]
    # The new custom-object column is filled on full reads too (per parent).
    assert rows[0]["cars"] == ["7"]
    assert [u for u in fake.posts if "/companies/" in u] == []
    assert offset == {"updatedAt": STAMP}


@pytest.mark.parametrize("generated", [False, True])
def test_default_incremental_and_delete_reads_write_masters_empty_arrays(generated):
    rows, _, fake = _run(generated, {"updatedAt": "2023-01-01T00:00:00.000Z"}, {})
    assert rows[0]["companies"] == [] and rows[0]["cars"] == []
    assert all(u.endswith("/search") for u in fake.posts)
    rows, offset, fake = _run(generated, {}, {}, deletes=True)
    assert rows[0]["companies"] == [] and rows[0]["cars"] == []
    assert fake.posts == [] and offset == {"updatedAt": STAMP}


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("incremental", [False, True])
def test_complete_hydration_reads_every_column_per_parent(generated, incremental):
    start = {"updatedAt": "2023-01-01T00:00:00.000Z"} if incremental else {}
    rows, _, fake = _run(generated, start, {"association_hydration": "complete"})
    assert rows[0]["companies"] == ["9", "10"]  # unique, numeric order
    assert rows[0]["cars"] == ["7"]
    assert not any("associations" in parse_qs(urlparse(u).query) for u in fake.gets)
    assert sorted(u.split("/crm/v4/associations/")[1] for u in fake.posts
                  if "/crm/v4/" in u) == ["contacts/2-100/batch/read",
                                         "contacts/companies/batch/read"]


@pytest.mark.parametrize("generated", [False, True])
def test_association_hydration_is_validated_and_keeps_schema(generated):
    fake = _Fake()
    with mock.patch("requests.get", side_effect=fake.get):
        conn = _connector_class(generated)({"access_token": "test-only-token"})
        legacy = conn.get_table_schema("contacts", {})
        complete = conn.get_table_schema("contacts", {"association_hydration": "complete"})
        assert legacy == complete
        assert conn.read_table_metadata("contacts", {})["association_hydration"] == "legacy"
        with pytest.raises(ValueError, match="association_hydration"):
            conn.read_table_metadata("contacts", {"association_hydration": "all"})
