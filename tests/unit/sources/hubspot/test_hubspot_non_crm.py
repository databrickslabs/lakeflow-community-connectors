"""Offline snapshot protocol and consumer-schema tests for non-CRM resources."""

import json
from contextlib import nullcontext
from unittest.mock import Mock, patch

import pytest
from pyspark.sql.types import _make_type_verifier

from databricks.labs.community_connector.sources.hubspot.hubspot_non_crm import (
    NON_CRM_MAX_RETRIES,
    HubspotNonCrm,
)

NON_CRM_TEST_GET = (
    "databricks.labs.community_connector.sources.hubspot.hubspot_non_crm.requests.get"
)
EMPTY_LEGACY_CATALOG = {"lists": [], "has-more": False}


def page(*rows, after=None):
    data = {"results": list(rows)}
    if after is not None:
        data["paging"] = {"next": {"after": after, "link": "do-not-follow"}}
    return data


def list_page(*rows, offset=0, has_more=False, total=None):
    return {
        "lists": list(rows),
        "offset": offset,
        "hasMore": has_more,
        "total": len(rows) if total is None else total,
    }


def response(data=None, status=200, headers=None):
    value = Mock(status_code=status, headers=headers or {})
    value.json.return_value = data
    return value


def helper(*payloads, custom_types=()):
    post = Mock(side_effect=payloads)
    sleeps = Mock()
    return HubspotNonCrm("https://example.invalid/", {"Authorization": "fake"},
                         lambda: list(custom_types), post, sleeps), post, sleeps


def contact_list(identity="1", **extra):
    return {"listId": identity, "objectTypeId": "0-1", "processingType": "MANUAL",
            "processingStatus": "COMPLETE", **extra}


@pytest.mark.parametrize("table", ["owners", "forms"])
def test_partitions_pagination_and_identical_duplicate(table):
    source = {"id": "1", "archived": False, "unknown": {"nested": [1, True]}}
    archived = {"id": "2", "archived": True}
    read, _, _ = helper()
    with patch(NON_CRM_TEST_GET, side_effect=[
        response(page(source, after="next")), response(page(source)), response(page(archived)),
    ]) as get:
        rows = list(read.read_table(table, {}))
    assert [r["id"] for r in rows] == ["1", "2"]
    assert json.loads(rows[0]["payload"]) == source
    assert [c.kwargs["params"]["archived"] for c in get.call_args_list] == [
        "false", "false", "true",
    ]
    assert get.call_args_list[1].kwargs["params"]["after"] == "next"
    expected = "/crm/owners/2026-09" if table == "owners" else "/marketing/v3/forms"
    assert all(c.args[0] == "https://example.invalid" + expected for c in get.call_args_list)
    if table == "forms":
        assert get.call_args.kwargs["params"]["formTypes"] == "all"
    assert all(c.kwargs["timeout"] == 60 for c in get.call_args_list)


def test_lists_post_body_and_body_offset():
    read, post, _ = helper(
        list_page(contact_list(), offset=1, has_more=True, total=2),
        list_page(contact_list("2"), offset=2, total=2),
    )
    with patch(NON_CRM_TEST_GET, return_value=response(EMPTY_LEGACY_CATALOG)):
        rows = list(read.read_table("contact_lists", {}))
    assert [r["listId"] for r in rows] == ["1", "2"]
    assert [r["legacyListId"] for r in rows] == [None, None]
    first, second = post.call_args_list
    assert first.args == (
        "non_crm", "https://example.invalid/crm/lists/2026-09/search",
        {"objectTypeId": "0-1", "processingTypes": ["MANUAL", "DYNAMIC", "SNAPSHOT"],
         "additionalProperties": [], "count": 500}, 0.11,
    )
    assert second.args[2] == {**first.args[2], "offset": 1}


def test_memberships_all_lists_composite_keys_and_full_rescan_removal():
    inventory = list_page(contact_list("1"), contact_list("2"))
    read, post, _ = helper(inventory, inventory)
    with patch(NON_CRM_TEST_GET, side_effect=[
        response(page({"recordId": 10, "membershipTimestamp": "now"}, after="x")),
        response(page({"recordId": "20"})), response(page({"recordId": "10"})),
        response(page()), response(page({"recordId": "10"})),
    ]) as get:
        first = list(read.read_table("contact_list_memberships", {}))
        second = list(read.read_table("contact_list_memberships", {}))
    assert {(r["listId"], r["recordId"]) for r in first} == {
        ("1", "10"), ("1", "20"), ("2", "10"),
    }
    assert [(r["listId"], r["recordId"]) for r in second] == [("2", "10")]
    assert get.call_args_list[1].kwargs["params"] == {"limit": 100, "after": "x"}
    assert get.call_args_list[2].args[0].endswith("/crm/lists/2026-09/2/memberships")
    assert post.call_count == 2


def test_memberships_ignore_only_identical_duplicate_parents_and_rows():
    parent = contact_list("1")
    inventory = list_page(parent, parent, total=1)
    read, post, _ = helper(inventory)
    membership = {"recordId": 10, "membershipTimestamp": "now"}
    with patch(NON_CRM_TEST_GET, return_value=response(page(membership, membership))) as get:
        rows = list(read.read_table("contact_list_memberships", {}))
    assert [(row["listId"], row["recordId"]) for row in rows] == [("1", "10")]
    assert get.call_count == 1
    assert post.call_args.args[2]["count"] == 500


def test_memberships_reject_conflicting_duplicate_parent():
    inventory = list_page(
        contact_list("1", name="one"), contact_list("1", name="two"), total=1
    )
    read, _, _ = helper(inventory)
    with pytest.raises(RuntimeError, match="Conflicting duplicate HubSpot list"):
        list(read.read_table("contact_list_memberships", {}))


def test_submissions_all_forms_pages_and_composite_identity():
    submission = {"conversionId": "same", "submittedAt": 123,
                  "values": [{"name": "email", "value": "a@example.invalid", "unknown": 1}],
                  "unknown": {"keep": True}}
    read, _, _ = helper()
    with patch(NON_CRM_TEST_GET, side_effect=[
        response(page({"id": "f1"})),
        response(page(submission, after="opaque")),
        response(page({"conversionId": "other", "submittedAt": 124, "values": []})),
        response(page({"id": "f2"})),
        response(page(submission)),
    ]) as get:
        rows = list(read.read_table("form_submissions", {}))
    assert {(r["formId"], r["conversionId"]) for r in rows} == {
        ("f1", "same"), ("f1", "other"), ("f2", "same"),
    }
    assert json.loads(rows[0]["payload"])["unknown"] == {"keep": True}
    assert rows[0]["values"][0]["value"] == "a@example.invalid"
    for row in rows:
        _make_type_verifier(read.get_table_schema("form_submissions"))(row)
    assert get.call_args_list[1].args[0].endswith("/form-integrations/v1/submissions/forms/f1")
    assert get.call_args_list[2].kwargs["params"] == {"limit": 50, "after": "opaque"}


def test_submission_without_conversion_id_has_stable_fallback_identity():
    read, _, _ = helper()
    source = {"formId": "f1", "submittedAt": 123, "values": []}
    first = read._row("form_submissions", source)
    second = read._row("form_submissions", dict(source))
    assert first["submissionId"] == second["submissionId"]
    assert first["conversionId"] is None


@pytest.mark.parametrize("table", ["owners", "forms", "pipelines", "form_submissions"])
def test_snapshot_rows_are_emitted_before_later_pages(table):
    read, _, _ = helper()
    identity = {"owners": "id", "forms": "id", "pipelines": "id",
                "form_submissions": "conversionId"}[table]
    source = {identity: "one", "objectTypeId": "0-3"}
    side_effect = [response(page(source, after="next"))]
    if table == "form_submissions":
        side_effect.insert(0, response(page({"id": "f1"})))
    with patch(NON_CRM_TEST_GET, side_effect=side_effect) as get:
        rows = read.read_table(table, {"pipeline_object_types": "0-3"})
        assert next(rows)[identity] == "one"
        assert get.call_count == len(side_effect)
        rows.close()


def test_contact_list_rows_are_emitted_before_later_inventory_pages():
    read, post, _ = helper(
        list_page(contact_list("1"), offset=1, has_more=True, total=2),
    )
    with patch(NON_CRM_TEST_GET, return_value=response(EMPTY_LEGACY_CATALOG)):
        rows = read.read_table("contact_lists", {})
        assert next(rows)["listId"] == "1"
        assert post.call_count == 1
        rows.close()


def test_pipeline_defaults_overrides_and_nested_lossless_payload():
    source = {"id": "same", "label": "Main", "displayOrder": 1,
              "stages": [{"id": 7, "label": "Open", "displayOrder": 2,
                          "metadata": {"probability": "0.5", "unknown": {"a": 1}},
                          "extra": [1]}], "extra": {"nested": True}}
    read, _, _ = helper(custom_types=["2-9"])
    with patch(NON_CRM_TEST_GET, return_value=response(page(source))) as get:
        rows = list(read.read_table("pipelines", {}))
    assert [r["objectTypeId"] for r in rows] == ["0-3", "0-5", "0-27", "2-9"]
    assert [c.args[0].rsplit("/", 1)[1] for c in get.call_args_list] == [
        "0-3", "0-5", "0-27", "2-9",
    ]
    assert rows[0]["stages"][0]["id"] == "7"
    assert rows[0]["stages"][0]["metadata"]["unknown"] == '{"a":1}'
    assert json.loads(rows[0]["payload"]) == {**source, "objectTypeId": "0-3"}
    _make_type_verifier(read.get_table_schema("pipelines"))(rows[0])
    with patch(NON_CRM_TEST_GET, return_value=response(page())) as get:
        assert list(read.read_table(
            "pipelines", {"pipeline_object_types": "0-136, 0-421"}
        )) == []
    assert get.call_count == 2
    with pytest.raises(ValueError, match="Unsupported"):
        list(read.read_table("pipelines", {"pipeline_object_types": "0-999"}))


@pytest.mark.parametrize("table,source", [
    ("owners", {"id": 1, "userId": 2, "userIdIncludingInactive": 3,
                "teams": [{"id": 4, "name": "Sales", "primary": True}]}),
    ("forms", {"id": "f", "formType": "future", "configuration": {"a": [1]},
               "fieldGroups": [{"new": True}]}),
    ("contact_lists", contact_list(listVersion=3, additionalProperties={"x": "y"})),
])
def test_consumer_schemas_and_lossless_fields(table, source):
    read, _, _ = helper(list_page(source) if table == "contact_lists" else page(source))
    if table == "contact_lists":
        with patch(NON_CRM_TEST_GET, return_value=response(EMPTY_LEGACY_CATALOG)):
            rows = list(read.read_table(table, {}))
    else:
        with patch(NON_CRM_TEST_GET, side_effect=[response(page(source)), response(page())]):
            rows = list(read.read_table(table, {}))
    _make_type_verifier(read.get_table_schema(table))(rows[0])
    payload = json.loads(rows[0]["payload"])
    assert all(payload[k] == v for k, v in source.items())
    assert set(rows[0]) == set(read.get_table_schema(table).fieldNames())


@pytest.mark.parametrize("table", HubspotNonCrm.list_tables())
def test_empty_valid_snapshots_and_metadata(table):
    read, _, _ = helper(
        list_page() if table in {"contact_lists", "contact_list_memberships"} else page()
    )
    # contact_lists' optional legacy-ID enrichment has no catalog here.
    expected = pytest.warns(RuntimeWarning, match="legacyListId will be null") if table == "contact_lists" else nullcontext()
    with patch(NON_CRM_TEST_GET, return_value=response(page())), expected:
        assert list(read.read_table(table, {})) == []
    metadata = read.read_table_metadata(table)
    assert metadata["ingestion_type"] == "snapshot"
    assert metadata["cursor_field"] is None
    assert set(metadata["primary_keys"]) <= set(read.get_table_schema(table).fieldNames())


@pytest.mark.parametrize("table,id_field", [
    ("owners", "id"), ("forms", "id"), ("pipelines", "id"),
    ("contact_lists", "listId"), ("contact_list_memberships", "recordId"),
    ("form_submissions", "conversionId"),
])
@pytest.mark.parametrize("bad", [None, True, "", {}, 1.5])
def test_required_id_validation(table, id_field, bad):
    read, _, _ = helper()
    source = {id_field: bad}
    if table == "contact_lists":
        source["objectTypeId"] = "0-1"
    if table == "contact_list_memberships":
        source["listId"] = "1"
    if table == "form_submissions":
        source["formId"] = "f"
    if table == "pipelines":
        source["objectTypeId"] = "0-3"
    if table == "form_submissions" and bad is None:
        row = read._row(table, source)
        assert row["conversionId"] is None
        assert len(row["submissionId"]) == 64
    else:
        with pytest.raises(RuntimeError, match="identity"):
            read._row(table, source)


@pytest.mark.parametrize("data", [{}, {"results": None}, {"results": {}}, page(None)])
def test_missing_or_malformed_results(data):
    read, _, _ = helper()
    with patch(NON_CRM_TEST_GET, return_value=response(data)):
        with pytest.raises(RuntimeError, match="Malformed"):
            list(read.read_table("owners", {}))


@pytest.mark.parametrize("paging", [None, [], {"next": {}}, {"next": {"after": True}}])
def test_malformed_paging(paging):
    read, _, _ = helper()
    with patch(NON_CRM_TEST_GET, return_value=response({"results": [], "paging": paging})):
        with pytest.raises(RuntimeError, match="Malformed"):
            list(read.read_table("owners", {}))


@pytest.mark.parametrize("offsets", [[1, 1], [2, 1]])
def test_list_offsets_must_advance(offsets):
    read, _, _ = helper(
        *(list_page(offset=value, has_more=True, total=3) for value in offsets)
    )
    with pytest.warns(RuntimeWarning, match="legacyListId will be null"), pytest.raises(RuntimeError, match="offset"):
        list(read.read_table("contact_lists", {}))


@pytest.mark.parametrize("payload", [
    {"lists": []},
    {"lists": [], "hasMore": "false", "offset": 0, "total": 0},
    {"lists": [], "hasMore": False, "offset": True, "total": 0},
    {"lists": [], "hasMore": False, "offset": 0, "total": -1},
    {"lists": [], "hasMore": True, "offset": 1, "total": 1},
])
def test_malformed_list_offset_paging(payload):
    read, _, _ = helper(payload)
    with pytest.warns(RuntimeWarning, match="legacyListId will be null"), pytest.raises(RuntimeError, match="offset"):
        list(read.read_table("contact_lists", {}))


def test_list_inventory_total_must_remain_stable():
    read, _, _ = helper(
        list_page(contact_list("1"), offset=1, has_more=True, total=2),
        list_page(offset=1, total=1),
    )
    with patch(NON_CRM_TEST_GET, return_value=response(EMPTY_LEGACY_CATALOG)):
        with pytest.raises(RuntimeError, match="inventory changed"):
            list(read.read_table("contact_lists", {}))


def test_list_inventory_final_count_must_match_total():
    read, _, _ = helper(
        list_page(contact_list("1"), offset=1, has_more=True, total=2),
        list_page(offset=1, total=2),
    )
    with patch(NON_CRM_TEST_GET, return_value=response(EMPTY_LEGACY_CATALOG)):
        with pytest.raises(RuntimeError, match="inventory count"):
            list(read.read_table("contact_lists", {}))


@pytest.mark.parametrize("status", [403, 404])
def test_error_after_successful_page_aborts_snapshot_without_body_leak(status):
    read, _, _ = helper()
    with patch(NON_CRM_TEST_GET, side_effect=[
        response(page({"id": "a"}, after="next")), response(status=status),
    ]) as get:
        with pytest.raises(RuntimeError, match=f"HTTP {status}") as error:
            list(read.read_table("owners", {}))
    assert str(error.value) == (
        f"HubSpot non-CRM GET /crm/owners/2026-09 failed: HTTP {status}"
    )
    assert get.call_count == 2


def test_failed_archived_partition_is_not_skipped():
    read, _, _ = helper()
    with patch(NON_CRM_TEST_GET, side_effect=[response(page()), response(status=403)]):
        with pytest.raises(RuntimeError, match="403"):
            list(read.read_table("forms", {}))


def test_429_retry_after_and_exhaustion():
    read, _, sleep = helper()
    with patch(NON_CRM_TEST_GET, side_effect=[
        response(status=429, headers={"Retry-After": "2"}),
        response(status=429, headers={"Retry-After": "bad"}),
        response(page()), response(page()),
    ]) as get:
        assert list(read.read_table("owners", {})) == []
    assert get.call_count == 4
    assert sum(c.args == (2.0,) for c in sleep.call_args_list) == 2
    with patch(NON_CRM_TEST_GET, return_value=response(status=429)) as get:
        with pytest.raises(RuntimeError, match="429"):
            list(read.read_table("forms", {}))
    assert get.call_count == NON_CRM_MAX_RETRIES + 1


@pytest.mark.parametrize("status", ["CANCELED", "UNKNOWN", None])
def test_incomplete_list_cannot_claim_complete_memberships(status):
    read, _, _ = helper(list_page(contact_list(processingStatus=status)))
    with patch(NON_CRM_TEST_GET) as get:
        with pytest.raises(RuntimeError, match="processing status"):
            list(read.read_table("contact_list_memberships", {}))
    get.assert_not_called()


def test_processing_list_is_polled_before_membership_read():
    read, _, sleep = helper(list_page(contact_list(processingStatus="PROCESSING")))
    with patch(NON_CRM_TEST_GET, side_effect=[
        response({"list": contact_list(processingStatus="PROCESSING")}),
        response({"list": contact_list()}),
        response(page({"recordId": 10})),
    ]) as get:
        rows = list(read.read_table(
            "contact_list_memberships",
            {"membership_processing_poll_seconds": "0.25"},
        ))
    assert rows[0]["recordId"] == "10"
    assert sleep.call_args_list.count(((0.25,), {})) == 2
    assert "/1/memberships" in get.call_args.args[0]


def test_processing_list_timeout_is_bounded():
    read, _, sleep = helper(list_page(contact_list(processingStatus="PROCESSING")))
    with patch(NON_CRM_TEST_GET, return_value=response(
        {"list": contact_list(processingStatus="PROCESSING")}
    )) as get:
        with pytest.raises(RuntimeError, match="after 2 polls"):
            list(read.read_table(
                "contact_list_memberships", {"membership_processing_max_polls": "2"}
            ))
    assert get.call_count == 2
    assert sleep.call_args_list.count(((5.0,), {})) == 2


@pytest.mark.parametrize("interval", ["nan", "inf", "-inf", "-1"])
def test_processing_poll_interval_must_be_finite_and_nonnegative(interval):
    read, _, _ = helper()
    with pytest.raises(ValueError, match="finite and nonnegative"):
        read._processing_options({"membership_processing_poll_seconds": interval})


def test_post_failure_after_page_and_noncontact_inventory_fail():
    read, _, _ = helper(
        list_page(contact_list(), offset=1, has_more=True, total=2),
        RuntimeError("transport failed"),
    )
    with pytest.warns(RuntimeWarning, match="legacyListId will be null"), pytest.raises(RuntimeError, match="transport failed"):
        list(read.read_table("contact_lists", {}))
    read, _, _ = helper(list_page(contact_list(objectTypeId="0-2")))
    with pytest.warns(RuntimeWarning, match="legacyListId will be null"), pytest.raises(
        RuntimeError, match="Non-contact"
    ):
        list(read.read_table("contact_lists", {}))


def test_conflicting_duplicate_identity_fails():
    read, _, _ = helper(
        list_page(contact_list(name="one"), contact_list(name="two"), total=1)
    )
    with patch(NON_CRM_TEST_GET, return_value=response(EMPTY_LEGACY_CATALOG)):
        with pytest.raises(RuntimeError, match="Conflicting duplicate"):
            list(read.read_table("contact_lists", {}))


def test_injected_partition_cannot_overwrite_conflicting_source_identity():
    read, _, _ = helper()
    with patch(NON_CRM_TEST_GET, return_value=response(page({
        "id": "p", "objectTypeId": "0-5",
    }))):
        with pytest.raises(RuntimeError, match="partition identity"):
            list(read.read_table("pipelines", {"pipeline_object_types": "0-3"}))


def test_post_missing_results_is_not_empty_snapshot():
    read, _, _ = helper({})
    with pytest.warns(RuntimeWarning, match="legacyListId will be null"), pytest.raises(RuntimeError, match="Malformed"):
        list(read.read_table("contact_lists", {}))


def test_membership_schema_retains_timestamp_and_unknown_payload():
    read, _, _ = helper(list_page(contact_list()))
    source = {"recordId": 42, "listId": 1,
              "membershipTimestamp": "2026-10-28T00:00:00Z",
              "unknown": [1, {"x": True}]}
    with patch(NON_CRM_TEST_GET, return_value=response(page(source))):
        rows = list(read.read_table("contact_list_memberships", {}))
    _make_type_verifier(read.get_table_schema("contact_list_memberships"))(rows[0])
    assert rows[0]["recordId"] == "42"
    assert json.loads(rows[0]["payload"]) == source
    assert rows[0]["listId"] == "1"


def test_contact_lists_include_current_and_legacy_ids():
    read, post, _ = helper(
        {
            "legacyListIdsToIdsMapping": [
                {"listId": "7856", "legacyListId": "4836"},
                {"listId": "57", "legacyListId": "16"},
            ],
            "missingLegacyListIds": ["999"],
        },
        list_page(contact_list("7856"), contact_list("57")),
    )
    with patch(NON_CRM_TEST_GET, side_effect=[
        response({"lists": [{"listId": 4836}], "has-more": True, "offset": 1}),
        response({
            "lists": [{"listId": "16"}, {"listId": 4836}, {"listId": "999"}],
            "has-more": False,
        }),
    ]):
        rows = list(read.read_table("contact_lists", {}))
    assert [(row["listId"], row["legacyListId"]) for row in rows] == [
        ("7856", "4836"), ("57", "16"),
    ]
    assert post.call_args_list[0].args[1].endswith("/crm/lists/2026-09/idmapping")
    assert post.call_args_list[0].args[2] == ["4836", "16", "999"]


@pytest.mark.parametrize("status", [403, 404, 410])
def test_unavailable_legacy_catalog_leaves_legacy_id_empty(status):
    read, post, _ = helper(list_page(contact_list("7856")))
    with patch(NON_CRM_TEST_GET, return_value=response(status=status)), pytest.warns(RuntimeWarning, match="legacyListId will be null"):
        rows = list(read.read_table("contact_lists", {}))
    assert rows[0]["legacyListId"] is None
    assert post.call_count == 1


def test_legacy_id_is_not_added_to_raw_contact_list_payload():
    source = contact_list("7856")
    read, _, _ = helper(list_page(source))
    with patch(NON_CRM_TEST_GET, return_value=response(EMPTY_LEGACY_CATALOG)):
        row = next(read.read_table("contact_lists", {}))
    assert row["legacyListId"] is None
    assert json.loads(row["payload"]) == source


def test_incomplete_or_conflicting_legacy_mapping_fails():
    read, _, _ = helper(
        {
            "legacyListIdsToIdsMapping": [
                {"listId": "7856", "legacyListId": "1"},
                {"listId": "7856", "legacyListId": "2"},
            ],
            "missingLegacyListIds": [],
        },
        list_page(contact_list("7856")),
    )
    with patch(NON_CRM_TEST_GET, return_value=response({
        "lists": [{"listId": "1"}, {"listId": "2"}], "has-more": False,
    })):
        with pytest.raises(RuntimeError, match="Conflicting HubSpot legacy list id"):
            list(read.read_table(
                "contact_lists", {"legacy_list_id_required": "true"}
            ))


@pytest.mark.parametrize("failure", [
    response(status=429),
    response({"unexpected": []}),
])
def test_optional_legacy_failures_leave_ids_empty(failure):
    read, _, _ = helper(list_page(contact_list("7856")))
    with patch(NON_CRM_TEST_GET, return_value=failure), pytest.warns(
        RuntimeWarning, match="legacyListId will be null"
    ):
        rows = list(read.read_table("contact_lists", {}))
    assert rows[0]["legacyListId"] is None


def test_required_legacy_failure_aborts_contact_lists():
    read, _, _ = helper(list_page(contact_list("7856")))
    with patch(NON_CRM_TEST_GET, return_value=response(status=403)):
        with pytest.raises(RuntimeError, match="403"):
            list(read.read_table(
                "contact_lists", {"legacy_list_id_required": "true"}
            ))


def test_optional_malformed_mapping_leaves_ids_empty():
    read, _, _ = helper(
        {"malformed": True},
        list_page(contact_list("7856")),
    )
    with patch(NON_CRM_TEST_GET, return_value=response({
        "lists": [{"listId": "1"}], "has-more": False,
    })), pytest.warns(RuntimeWarning, match="legacyListId will be null"):
        rows = list(read.read_table("contact_lists", {}))
    assert rows[0]["legacyListId"] is None
