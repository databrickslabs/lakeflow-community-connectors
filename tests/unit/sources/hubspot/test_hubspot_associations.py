"""Association payload reconciliation, independently of the HTTP transport."""

from contextlib import contextmanager
from unittest.mock import Mock, patch

import pytest
from requests import Request

from databricks.labs.community_connector.source_simulator.specs.hubspot.handlers.associations import (
    serve_association_pages,
    serve_object,
)
from databricks.labs.community_connector.sources.hubspot.hubspot_associations import (
    HubspotAssociations,
)
from databricks.labs.community_connector.sources.hubspot.hubspot_http import (
    HUBSPOT_MAX_RETRIES as ASSOCIATION_MAX_RETRIES,
)


def result(parent, targets=(), after=None):
    value = {"from": {"id": parent}, "to": [{"toObjectId": i} for i in targets]}
    if after is not None:
        value["paging"] = {"next": {"after": after}}
    return value


def typed_target(identity, *types):
    return {
        "toObjectId": identity,
        "associationTypes": list(types),
    }


def batch(*results, status="COMPLETE", **extra):
    return {"status": status, "results": list(results), **extra}


def reader(*responses, generated=False):
    post = Mock(side_effect=responses)
    sleep = Mock()
    return association_class(generated)("https://example.invalid/", post, sleep), post, sleep


def inputs(post):
    return [call.args[2]["inputs"] for call in post.call_args_list]


@contextmanager
def association_page_limit(function, limit):
    cells = [
        cell for cell in function.__closure__ or []
        if cell.cell_contents == 10_000
    ]
    if not cells:
        with patch.dict(function.__globals__, {"ASSOCIATION_MAX_PAGES_PER_PARENT": limit}):
            yield
        return
    for cell in cells:
        cell.cell_contents = limit
    try:
        yield
    finally:
        for cell in cells:
            cell.cell_contents = 10_000


def test_independent_cursors_reordered_parents_and_duplicate_targets():
    helper, post, sleep = reader(
        batch(result("b", [9], "b1"), result("a", [2, "2", "10"], "a1")),
        batch(result("a", ["3", "2"]), result("b", ["8", "9"], "b2")),
        batch(result("b", ["7"])),
    )
    assert helper.read("contacts", "2-123", ["a", "b"]) == {
        "a": ["10", "2", "3"], "b": ["7", "8", "9"]
    }
    assert inputs(post) == [
        [{"id": "a"}, {"id": "b"}],
        [{"id": "a", "after": "a1"}, {"id": "b", "after": "b1"}],
        [{"id": "b", "after": "b2"}],
    ]
    for call in post.call_args_list:
        assert call.args[0] == "associations"
        assert call.args[1] == (
            "https://example.invalid/crm/associations/2026-09/contacts/2-123/batch/read"
        )
        assert call.args[3] == 0.11
    sleep.assert_not_called()


@pytest.mark.parametrize("generated", [False, True])
def test_typed_edges_preserve_every_valid_type(generated):
    payload = result("a")
    payload["to"] = [
        typed_target(
            "2",
            {"typeId": 7, "category": "HUBSPOT_DEFINED", "label": None},
            {"typeId": 9, "category": "USER_DEFINED", "label": "Decision maker"},
        ),
        typed_target("3"),
    ]
    helper, _, _ = reader(batch(payload), generated=generated)
    assert helper.read("deals", "contacts", ["a"], with_types=True) == {
        "a": [
            {"id": "2", "typeId": 7, "category": "HUBSPOT_DEFINED", "label": None},
            {"id": "2", "typeId": 9, "category": "USER_DEFINED", "label": "Decision maker"},
            {"id": "3", "typeId": None, "category": None, "label": None},
        ]
    }


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("kind", [
    None,
    {"typeId": True, "category": "HUBSPOT_DEFINED"},
    {"typeId": -1, "category": "HUBSPOT_DEFINED"},
    {"typeId": 1, "category": "PRIVATE"},
    {"typeId": 1, "category": "USER_DEFINED", "label": []},
])
def test_typed_edges_reject_malformed_types(generated, kind):
    payload = result("a")
    payload["to"] = [typed_target("2", kind)]
    helper, _, _ = reader(batch(payload), generated=generated)
    with pytest.raises(RuntimeError, match="association type"):
        helper.read("deals", "contacts", ["a"], with_types=True)


@pytest.mark.parametrize("generated", [False, True])
def test_id_only_mode_ignores_unconsumed_association_types(generated):
    payload = result("a")
    payload["to"] = [typed_target(
        "2", {"typeId": "future", "category": "FUTURE_DEFINED"},
    )]
    helper, _, _ = reader(batch(payload), generated=generated)
    assert helper.read("deals", "contacts", ["a"]) == {"a": ["2"]}


def test_partial_207_like_payload_retries_only_missing_at_current_cursor():
    helper, post, sleep = reader(
        batch(result("a", [], "a1"), result("b")),
        batch(errors=[{"status": "error", "context": {"id": "a"}}]),
        batch(result("a", [5])),
    )
    assert helper.read("contacts", "companies", ["a", "b"]) == {"a": ["5"], "b": []}
    assert inputs(post)[1:] == [[{"id": "a", "after": "a1"}]] * 2
    sleep.assert_called_once_with(1.0)


def test_missing_parent_recovers_on_last_retry():
    helper, post, sleep = reader(*([batch()] * ASSOCIATION_MAX_RETRIES), batch(result("a")))
    assert helper.read("contacts", "companies", ["a"]) == {"a": []}
    assert post.call_count == ASSOCIATION_MAX_RETRIES + 1
    assert [c.args[0] for c in sleep.call_args_list] == [1, 2, 4, 8, 16]


def test_missing_parent_exhausts_without_returning_partial_data():
    helper, post, sleep = reader(batch(result("a")), *([batch()] * ASSOCIATION_MAX_RETRIES))
    with pytest.raises(RuntimeError, match="exhausted retries"):
        helper.read("contacts", "companies", ["a", "b"])
    assert post.call_count == ASSOCIATION_MAX_RETRIES + 1
    assert inputs(post)[1:] == [[{"id": "b"}]] * ASSOCIATION_MAX_RETRIES
    assert sleep.call_count == ASSOCIATION_MAX_RETRIES


@pytest.mark.parametrize("status", ["PENDING", "PROCESSING", "CANCELED", None, "UNKNOWN"])
def test_noncomplete_batch_does_not_commit_results_or_cursor(status):
    helper, post, _ = reader(
        batch(result("a", ["discard"], "unused"), status=status),
        batch(result("a", ["keep"])),
    )
    assert helper.read("contacts", "companies", ["a"]) == {"a": ["keep"]}
    assert inputs(post) == [[{"id": "a"}]] * 2


def test_noncomplete_status_exhausts():
    helper, post, _ = reader(*([batch(result("a"), status="PENDING")] * 6))
    with pytest.raises(RuntimeError, match="exhausted retries"):
        helper.read("contacts", "companies", ["a"])
    assert post.call_count == 6


@pytest.mark.parametrize("bad", [None, True, False, 1.5, -1, "", " ", [], {}])
@pytest.mark.parametrize("field", ["parent", "target"])
def test_rejects_bad_ids(bad, field):
    value = result(bad if field == "parent" else "a", [bad] if field == "target" else [])
    helper, post, _ = reader(batch(value))
    with pytest.raises(RuntimeError, match="Malformed"):
        helper.read("contacts", "companies", ["a"])
    assert post.call_count == 1


@pytest.mark.parametrize("payload", [
    batch(result("other")), batch(result("a"), result("a")),
    batch({"from": {"id": "a"}}), batch({"from": {"id": "a"}, "to": None}),
    batch({"from": {"id": "a"}, "to": [None]}), batch({"from": None, "to": []}),
    batch(None), {"status": "COMPLETE", "results": None}, [],
])
def test_rejects_malformed_and_unrequested_results(payload):
    helper, _, _ = reader(payload)
    with pytest.raises(RuntimeError):
        helper.read("contacts", "companies", ["a"])


@pytest.mark.parametrize("paging", [
    None, [], {"next": None}, {"next": {}}, {"next": {"link": "ignored"}},
    {"next": {"after": None}}, {"next": {"after": True}},
    {"next": {"after": ""}}, {"next": {"after": []}},
])
def test_rejects_malformed_paging(paging):
    value = result("a")
    value["paging"] = paging
    helper, _, _ = reader(batch(value))
    with pytest.raises(RuntimeError, match="Malformed"):
        helper.read("contacts", "companies", ["a"])


@pytest.mark.parametrize("cursors", [["x", "x"], ["x", "y", "x"], [0, "0"]])
def test_rejects_repeated_and_cyclic_cursors(cursors):
    helper, post, _ = reader(*(batch(result("a", [], c)) for c in cursors))
    with pytest.raises(RuntimeError, match="Repeated or cyclic"):
        helper.read("contacts", "companies", ["a"])
    assert post.call_count == len(cursors)


def test_retry_budget_resets_for_each_legitimate_page():
    responses = []
    for page in range(8):
        responses.extend([batch()] * ASSOCIATION_MAX_RETRIES)
        responses.append(batch(result("a", [page], str(page) if page < 7 else None)))
    helper, post, _ = reader(*responses)
    assert helper.read("contacts", "companies", ["a"]) == {"a": list("01234567")}
    assert post.call_count == 48


def test_more_than_1000_parents_are_chunked():
    parents = [str(i) for i in range(2001)]
    post = Mock(side_effect=lambda _kind, _url, body, _interval: batch(
        *(result(i["id"], [i["id"]]) for i in reversed(body["inputs"]))
    ))
    helper = HubspotAssociations("https://example.invalid", post)
    assert helper.read("contacts", "companies", parents) == {p: [p] for p in parents}
    assert [len(i) for i in inputs(post)] == [1000, 1000, 1]


def test_empty_input_does_not_call_transport():
    helper, post, _ = reader()
    assert helper.read("contacts", "companies", []) == {}
    post.assert_not_called()


@pytest.mark.parametrize("parents", [["a", "a"], [None], [True]])
def test_bad_requested_parents_fail_before_transport(parents):
    helper, post, _ = reader()
    with pytest.raises(RuntimeError):
        helper.read("contacts", "companies", parents)
    post.assert_not_called()


def association_class(generated):
    import runpy
    from pathlib import Path
    import databricks.labs.community_connector.sources.hubspot.hubspot as source

    helper_class = HubspotAssociations
    if generated:
        path = Path(source.__file__).with_name("_generated_hubspot_python_source.py")
        from types import SimpleNamespace
        registry = Mock()
        runpy.run_path(str(path))["register_lakeflow_source"](SimpleNamespace(dataSource=registry))
        connector = registry.register.call_args.args[0]({"access_token": "offline"}).lakeflow_connect
        helper_class = type(connector._associations)
    return helper_class


@pytest.mark.parametrize("generated", [False, True])
def test_exhaustion_diagnostics_are_bounded_and_do_not_expose_payload(generated):
    helper_class = association_class(generated)
    payload = batch(errors=[{"message": "SECRET_PAYLOAD", "context": {"id": "PRIVATE_ID"}}])
    post = Mock(return_value=payload)
    helper = helper_class("https://example.invalid", post, Mock())
    with pytest.raises(RuntimeError) as raised:
        helper.read("deals", "tickets", ["PRIVATE_ID"])
    message = str(raised.value)
    assert "status=COMPLETE" in message
    assert "requested=1" in message and "returned=0" in message
    assert "errors=1" in message
    assert "SECRET_PAYLOAD" not in message and "PRIVATE_ID" not in message


@pytest.mark.parametrize("extra", [
    {"errors": [{"message": "unattributed error text"}]},
    {"numErrors": 1},
])
@pytest.mark.parametrize("generated", [False, True])
def test_complete_batch_with_errors_keeps_returned_parents(extra, generated):
    """A COMPLETE batch's returned pages stay valid when the batch errors."""
    helper, post, sleep = reader(batch(result("a"), **extra), generated=generated)
    assert helper.read("deals", "tickets", ["a"]) == {"a": []}
    assert post.call_count == 1
    sleep.assert_not_called()


@pytest.mark.parametrize("generated", [False, True])
def test_deleted_parent_reconciles_on_the_first_pass(generated):
    """An OBJECT_NOT_FOUND-only batch reconciles before any retry or sleep.

    rahulkhanna-dbl, 2026-12-10: move the reconcile check ahead of the retry
    count. The returned parent is kept; only the missing one is read by GET.
    """
    post = Mock(side_effect=[
        batch(result("a", ["2"]), errors=[{"category": "OBJECT_NOT_FOUND"}], numErrors=1),
    ])
    get = Mock(return_value=None)
    sleep = Mock()
    helper = association_class(generated)("https://example.invalid", post, sleep, get=get)
    assert helper.read("deals", "contacts", ["a", "b"]) == {"a": ["2"], "b": []}
    assert post.call_count == 1
    sleep.assert_not_called()
    assert get.call_count == 2
    assert all("/b" in call.args[1] for call in get.call_args_list)


@pytest.mark.parametrize("generated", [False, True])
def test_unexplained_errors_retry_only_parents_missing_from_the_batch(generated):
    """Errors that cannot be reconciled retry only the parents left out."""
    failure = {"category": "INTERNAL_ERROR"}
    post = Mock(side_effect=[
        batch(result("a", ["2"]), errors=[failure], numErrors=1),
        batch(result("b", ["3"])),
    ])
    get = Mock()
    sleep = Mock()
    helper = association_class(generated)("https://example.invalid", post, sleep, get=get)
    assert helper.read("deals", "contacts", ["a", "b"]) == {"a": ["2"], "b": ["3"]}
    assert inputs(post) == [[{"id": "a"}, {"id": "b"}], [{"id": "b"}]]
    sleep.assert_called_once_with(1.0)
    get.assert_not_called()


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("with_get", [False, True])
def test_empty_parent_is_accepted_beside_an_unrelated_missing_parent(generated, with_get):
    """Each parent its own NO_ASSOCIATIONS_FOUND error names resolves at once.

    rahulkhanna-dbl, 2026-12-10: one OBJECT_NOT_FOUND for another parent must
    not send the explicitly empty parent through the retry budget.
    """
    gone = {"category": "OBJECT_NOT_FOUND", "context": {"fromObjectId": ["gone"]}}
    first = batch(result("a", ["2"]), errors=[no_links("e"), gone], numErrors=2)
    if with_get:
        post, get = Mock(side_effect=[first]), Mock(return_value=None)
        helper = association_class(generated)("https://example.invalid", post, Mock(), get=get)
        assert helper.read("deals", "contacts", ["a", "e", "gone"]) == {
            "a": ["2"], "e": [], "gone": [],
        }
        assert post.call_count == 1
        assert all("/gone" in call.args[1] for call in get.call_args_list)
        return
    helper, post, _ = reader(
        first, *([batch(errors=[gone], numErrors=1)] * ASSOCIATION_MAX_RETRIES),
        generated=generated,
    )
    with pytest.raises(RuntimeError, match="exhausted retries"):
        helper.read("deals", "contacts", ["a", "e", "gone"])
    assert inputs(post)[1:] == [[{"id": "gone"}]] * ASSOCIATION_MAX_RETRIES


@pytest.mark.parametrize("extra", [{"errors": "bad"}, {"numErrors": -1},
                                   {"numErrors": True}, {"numErrors": "1"}])
@pytest.mark.parametrize("generated", [False, True])
def test_malformed_error_envelope_fails_before_returning_empty(extra, generated):
    helper, _, _ = reader(batch(result("a"), **extra), generated=generated)
    with pytest.raises(RuntimeError, match="error"):
        helper.read("deals", "tickets", ["a"])


@pytest.mark.parametrize("generated", [False, True])
def test_exhaustion_reports_only_finite_error_labels(generated):
    payload = batch(errors=[{
        "category": "VALIDATION_ERROR",
        "message": "PRIVATE_MESSAGE",
        "errors": [{"code": "OBJECT_NOT_FOUND", "context": {"id": "PRIVATE_ID"}}],
    }, {
        "category": "PRIVATE_CATEGORY",
        "errors": [{"code": "PRIVATE_CODE"}, {"code": ["PRIVATE_NESTED"]}],
    }, {"category": {"value": "PRIVATE_CATEGORY"}}, "PRIVATE_ERROR"], numErrors=4)
    helper, post, _ = reader(*([payload] * 6), generated=generated)
    with pytest.raises(RuntimeError) as raised:
        helper.read("deals", "contacts", ["PRIVATE_ID"])
    message = str(raised.value)
    assert "error_categories=UNKNOWN|VALIDATION_ERROR" in message
    assert "error_codes=OBJECT_NOT_FOUND|UNKNOWN" in message
    assert "PRIVATE" not in message
    assert post.call_count == 6
    assert len(message) < 500


def missing_objects():
    return batch(errors=[{"category": "OBJECT_NOT_FOUND"}], numErrors=1)


def get_page(*ids, after=None):
    page = {"results": [{"toObjectId": i, "associationTypes": []} for i in ids]}
    if after is not None:
        page["paging"] = {"next": {"after": after, "link": "https://untrusted.invalid"}}
    return page


@pytest.mark.parametrize("generated", [False, True])
def test_not_found_reconciles_missing_parents_with_independent_gets(generated):
    post = Mock(return_value=missing_objects())
    get = Mock(side_effect=[get_page("2", after="a+cursor"), get_page("2", "3"),
                           get_page(after="b_cursor"), get_page(), {"id": "b", "archived": False}])
    helper = association_class(generated)("https://example.invalid", post, Mock(), get=get)
    assert helper.read("deals", "contacts", ["a", "b"]) == {"a": ["2", "3"], "b": []}
    assert post.call_count == 1
    assert get.call_args_list[0].args[2] == {"limit": 500}
    assert get.call_args_list[1].args[2] == {"limit": 500, "after": "a+cursor"}
    assert get.call_args_list[2].args[2] == {"limit": 500}
    assert get.call_args_list[-1].args[1].endswith("/deals/b")


@pytest.mark.parametrize("generated", [False, True])
def test_parent_deleted_mid_read_reconciles_to_empty(generated):
    post = Mock(return_value=missing_objects())
    get = Mock(return_value=None)
    helper = association_class(generated)("https://example.invalid", post, Mock(), get=get)
    assert helper.read("deals", "contacts", ["gone"]) == {"gone": []}
    assert get.call_count == 2


@pytest.mark.parametrize("generated", [False, True])
def test_association_404_for_live_parent_fails_instead_of_dropping_edges(generated):
    post = Mock(return_value=missing_objects())
    get = Mock(side_effect=[None, {"id": "live", "archived": False}])
    helper = association_class(generated)("https://example.invalid", post, Mock(), get=get)
    with pytest.raises(RuntimeError, match="existing parent"):
        helper.read("deals", "contacts", ["live"])


def test_simulator_association_and_parent_routes_confirm_404():
    corpus = {"deals": [{"id": "live", "archived": False}]}
    base = "https://api.hubapi.com/crm/objects/2026-09/deals"
    association = Request("GET", f"{base}/missing/associations/contacts").prepare()
    parent = Request("GET", f"{base}/missing").prepare()
    assert serve_association_pages(association, None, corpus).status_code == 404
    assert serve_object(parent, None, corpus).status_code == 404


@pytest.mark.parametrize("generated", [False, True])
def test_simulator_live_parent_association_fallback(generated):
    corpus = {"deals": [{
        "id": "live", "archived": False,
        "associations": {"contacts": [{"id": "company-1"}]},
    }]}

    def get(_kind, url, params, _interval):
        prep = Request("GET", url, params=params).prepare()
        handler = serve_association_pages if "/associations/" in url else serve_object
        response = handler(prep, None, corpus)
        return response.json() if response.status_code == 200 else None

    helper = association_class(generated)("https://example.invalid", Mock(), Mock(), get=get)
    assert helper._read_one("deals", "contacts", "live") == {"company-1"}


@pytest.mark.parametrize("generated", [False, True])
def test_fresh_association_cursors_are_bounded(generated):
    helper, post, _ = reader(
        batch(result("a", [], "one")),
        batch(result("a", [], "two")),
        batch(result("a", [], "three")),
        generated=generated,
    )
    with association_page_limit(helper.read, 2), pytest.raises(
        RuntimeError, match="page limit"
    ):
        helper.read("contacts", "companies", ["a"])
    assert post.call_count == 3


@pytest.mark.parametrize("generated", [False, True])
def test_fresh_association_get_cursors_are_bounded(generated):
    pages = [get_page("target", after=f"fresh-{index}") for index in range(3)]
    get = Mock(side_effect=pages)
    helper = association_class(generated)("https://example.invalid", Mock(), Mock(), get=get)
    with association_page_limit(helper._read_one, 2), pytest.raises(
        RuntimeError, match="page limit"
    ):
        helper._read_one("deals", "contacts", "live")
    assert get.call_count == 3


@pytest.mark.parametrize("generated", [False, True])
def test_get_restarts_at_page_one_and_replaces_previous_batch_targets(generated):
    post = Mock(side_effect=[batch(result("a", ["stale"], "batch_cursor"))] + [missing_objects()] * 6)
    get = Mock(return_value=get_page("fresh"))
    helper = association_class(generated)("https://example.invalid", post, Mock(), get=get)
    assert helper.read("deals", "contacts", ["a"]) == {"a": ["fresh"]}
    assert get.call_args.args[2] == {"limit": 500}


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("payload", [batch(), batch(errors=[{"category": "MISSING_SCOPES"}], numErrors=1),
    batch(errors=[{"category": "OBJECT_NOT_FOUND"}], numErrors=2),
    batch(errors=[{"category": "OBJECT_NOT_FOUND"}]),
    batch(errors=[{"category": "OBJECT_NOT_FOUND"}, {"category": "UNKNOWN"}], numErrors=2),
    {"status": "COMPLETE", "errors": [{"category": "OBJECT_NOT_FOUND"}], "numErrors": 1},
    batch(status="PROCESSING", errors=[{"category": "OBJECT_NOT_FOUND"}], numErrors=1)])
def test_get_fallback_rejects_nonqualifying_batches(payload, generated):
    get = Mock()
    helper = association_class(generated)("https://example.invalid", Mock(return_value=payload),
                                          Mock(), get=get)
    with pytest.raises(RuntimeError):
        helper.read("deals", "contacts", ["a"])
    get.assert_not_called()


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("pages", [[{}], [{"results": None}], [{"results": [None]}],
    [{"results": [{"toObjectId": "2"}]}],
    [get_page(after="cycle"), get_page(after="cycle")],
    [{"results": [], "paging": {"next": {}}}],
    [get_page(), {"id": "wrong", "archived": False}],
    [get_page(), {"id": "a", "archived": True}],
    [get_page(), {"id": "a"}]])
def test_get_reconciliation_rejects_unproven_results(pages, generated):
    helper = association_class(generated)("https://example.invalid", Mock(return_value=missing_objects()),
                                          Mock(), get=Mock(side_effect=pages))
    with pytest.raises(RuntimeError):
        helper.read("deals", "contacts", ["a"])


@pytest.mark.parametrize("generated", [False, True])
def test_get_later_parent_failure_does_not_return_partial_results(generated):
    helper = association_class(generated)("https://example.invalid", Mock(return_value=missing_objects()),
        Mock(), get=Mock(side_effect=[get_page("2"), RuntimeError("read failed")]))
    with pytest.raises(RuntimeError, match="read failed"):
        helper.read("deals", "contacts", ["a", "b"])


@pytest.mark.parametrize("generated", [False, True])
def test_get_path_segments_encoded_and_missing_parent_fails(generated):
    get = Mock(side_effect=[get_page(), RuntimeError("parent unavailable")])
    helper = association_class(generated)("https://example.invalid", Mock(return_value=missing_objects()),
                                          Mock(), get=get)
    with pytest.raises(RuntimeError, match="parent unavailable"):
        helper.read("2-1", "contacts", ["a/b?x=1"])
    assert "/a%2Fb%3Fx%3D1/associations/contacts" in get.call_args_list[0].args[1]


def transport_connector(generated):
    from pathlib import Path
    from types import SimpleNamespace
    import runpy
    import databricks.labs.community_connector.sources.hubspot.hubspot as source
    if not generated:
        return source.HubspotLakeflowConnect({"access_token": "offline"})
    registry = Mock()
    path = Path(source.__file__).with_name("_generated_hubspot_python_source.py")
    runpy.run_path(str(path))["register_lakeflow_source"](SimpleNamespace(dataSource=registry))
    return registry.register.call_args.args[0]({"access_token": "offline"}).lakeflow_connect


class _HttpResponse:
    def __init__(self, payload=None, status_code=200):
        self.payload = payload
        self.status_code = status_code
        self.headers = {}

    def json(self):
        if isinstance(self.payload, Exception):
            raise self.payload
        return self.payload


@pytest.mark.parametrize("generated", [False, True])
def test_association_get_page_maps_404_to_none_and_raises_other_statuses(generated):
    """The 404->None branch only runs against the real transport statuses."""
    connector = transport_connector(generated)
    connector._http._sleep = Mock()
    url = "https://api.hubapi.com/crm/objects/2026-09/deals/1/associations/contacts"
    with patch("requests.get", return_value=_HttpResponse(status_code=404)) as get:
        assert connector._get_association_page(
            "associations", url, {"limit": 500}, 0
        ) is None
    assert get.call_args.kwargs["params"] == {"limit": 500}
    for status in (400, 403):
        with patch("requests.get", return_value=_HttpResponse(status_code=status)):
            with pytest.raises(RuntimeError, match=f"status={status}"):
                connector._get_association_page("associations", url, {}, 0)
    with patch("requests.get", return_value=_HttpResponse(status_code=500)):
        with pytest.raises(RuntimeError, match="status=500"):
            connector._get_association_page("associations", url, {}, 0)
    with patch("requests.get", return_value=_HttpResponse(payload=ValueError("bad"))):
        with pytest.raises(RuntimeError, match="Malformed HubSpot association GET JSON"):
            connector._get_association_page("associations", url, {}, 0)
    with patch("requests.get", return_value=_HttpResponse(payload=[1])):
        with pytest.raises(
            RuntimeError, match="Malformed HubSpot association GET response"
        ):
            connector._get_association_page("associations", url, {}, 0)


@pytest.mark.parametrize("generated", [False, True])
def test_failed_get_reconciliation_returns_no_connector_rows_or_checkpoint(generated):
    connector = transport_connector(generated)
    connector._non_crm_route = Mock(return_value=None)
    connector.list_tables = Mock(return_value=["deals"])
    connector.read_table_metadata = Mock(return_value={"property_names": [],
        "cursor_property_field": "hs_lastmodifieddate", "associations": ["contacts"]})
    records = [{"id": parent, "updatedAt": "2020-01-01T00:00:00Z"} for parent in ["a", "b"]]
    connector._fetch_incremental_batch = Mock(return_value=(records, None, None))
    connector._transform_records = Mock()
    connector._associations._post = Mock(return_value=missing_objects())
    connector._associations._sleep = Mock()
    connector._associations._get = Mock(side_effect=[get_page("2"), RuntimeError("second parent failed")])
    start = {"updatedAt": "1970-01-01T00:00:00Z"}
    with pytest.raises(RuntimeError, match="second parent failed"):
        connector.read_table("deals", start, {})
    assert start == {"updatedAt": "1970-01-01T00:00:00Z"}
    connector._transform_records.assert_not_called()


@pytest.mark.parametrize("generated", [False, True])
def test_get_reconciliation_preserves_parents_already_completed_by_batch(generated):
    post = Mock(side_effect=[batch(result("done", ["existing"]), result("a", ["stale"], "batch"))]
                           + [missing_objects()] * 6)
    get = Mock(return_value=get_page("fresh"))
    helper = association_class(generated)("https://example.invalid", post, Mock(), get=get)
    assert helper.read("deals", "contacts", ["done", "a"]) == {"done": ["existing"], "a": ["fresh"]}
    assert get.call_count == 1
    assert get.call_args.args[1].endswith("/a/associations/contacts")


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("extra", [
    {"status": "error", "errors": [{"category": "MISSING_SCOPES"}]},
    {"errors": [{"category": "OBJECT_NOT_FOUND"}]}, {"numErrors": 0},
    {"category": "PRIVATE_CATEGORY"}, {"status": None},
    {"status": {"private": "value"}},
])
def test_empty_get_rejects_error_bearing_parent_confirmation(generated, extra):
    get = Mock(side_effect=[get_page(), {"id": "a", "archived": False, **extra}])
    helper = association_class(generated)("https://example.invalid", Mock(return_value=missing_objects()),
                                          Mock(), get=get)
    with pytest.raises(RuntimeError, match="parent identity"):
        helper.read("deals", "contacts", ["a"])


def no_links(parent):
    """The shape HubSpot uses to say a parent has no associations at all."""
    return {
        "status": "error",
        "category": "OBJECT_NOT_FOUND",
        "subCategory": "crm.associations.NO_ASSOCIATIONS_FOUND",
        "message": f"No company is associated with contact {parent}.",
        "context": {"fromObjectId": [parent]},
    }


@pytest.mark.parametrize("generated", [False, True])
def test_no_associations_found_resolves_parents_without_retries_or_reads(generated):
    """A parent with no links is an answer, not a failure.

    HubSpot reports it as OBJECT_NOT_FOUND/NO_ASSOCIATIONS_FOUND naming that
    parent. Retrying and then reading each parent individually costs two HTTP
    requests per association-less record, which dominates a large snapshot.
    """
    helper, post, sleep = reader(
        batch(errors=[no_links("a"), no_links("b")], numErrors=2),
        generated=generated,
    )
    assert helper.read("contacts", "companies", ["a", "b"]) == {"a": [], "b": []}
    assert post.call_count == 1
    sleep.assert_not_called()


@pytest.mark.parametrize("generated", [False, True])
def test_no_associations_shortcut_requires_complete_batch(generated):
    helper, post, _ = reader(
        *([batch(
            status="PROCESSING", errors=[no_links("a")], numErrors=1,
        )] * 6),
        generated=generated,
    )
    with pytest.raises(RuntimeError):
        helper.read("contacts", "companies", ["a"])
    assert post.call_count == 6


@pytest.mark.parametrize("generated", [False, True])
def test_mixed_response_resolves_populated_and_empty_parents_together(generated):
    """A fully explained batch commits in one POST.

    NO_ASSOCIATIONS_FOUND errors name their parent in context.fromObjectId, so
    when every error is explained the batch carries no real failure: the empty
    parent resolves and the populated parent commits without a retry, sleep,
    or per-parent read.
    """
    helper, post, sleep = reader(
        batch(result("a", ["2", "3"]), errors=[no_links("b")], numErrors=1),
        generated=generated,
    )
    assert helper.read("contacts", "companies", ["a", "b"]) == {"a": ["2", "3"], "b": []}
    assert post.call_count == 1
    sleep.assert_not_called()


@pytest.mark.parametrize("generated", [False, True])
def test_only_the_explicit_no_associations_subcategory_is_trusted(generated):
    """A bare OBJECT_NOT_FOUND is still ambiguous: it must keep retrying."""
    helper, post, _ = reader(
        *([batch(errors=[{"category": "OBJECT_NOT_FOUND"}], numErrors=1)] * 6),
        generated=generated,
    )
    with pytest.raises(RuntimeError, match="exhausted retries"):
        helper.read("contacts", "companies", ["a"])
    assert post.call_count == 6


@pytest.mark.parametrize("generated", [False, True])
def test_no_associations_rejects_unhashable_parent_ids(generated):
    malformed = no_links("a")
    malformed["context"]["fromObjectId"] = [{}]
    helper, post, _ = reader(
        batch(errors=[malformed], numErrors=1), generated=generated
    )
    with pytest.raises(RuntimeError, match="Malformed HubSpot NO_ASSOCIATIONS_FOUND parent IDs"):
        helper.read("contacts", "companies", ["a"])
    assert post.call_count == 1


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("status", ["PROCESSING", "PENDING", "CANCELED", None])
@pytest.mark.parametrize("parents", [[{}], [["a"]], ["a", {"id": "a"}]])
def test_no_associations_rejects_unhashable_parent_ids_on_incomplete_batch(
    generated, status, parents
):
    """A non-COMPLETE batch still validates NO_ASSOCIATIONS_FOUND parent IDs.

    The batch cannot resolve parents, but a malformed payload must still fail
    closed with a wrapped RuntimeError rather than a raw TypeError.
    """
    malformed = no_links("a")
    malformed["context"]["fromObjectId"] = parents
    helper, post, _ = reader(
        batch(status=status, errors=[malformed], numErrors=1), generated=generated
    )
    with pytest.raises(RuntimeError, match="Malformed HubSpot NO_ASSOCIATIONS_FOUND parent IDs"):
        helper.read("contacts", "companies", ["a"])
    assert post.call_count == 1


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("status", ["COMPLETE", "PROCESSING"])
@pytest.mark.parametrize(
    ("context", "message"),
    [
        (["a"], "error context"),
        ("a", "error context"),
        ({"fromObjectId": "a"}, "parent IDs"),
        ({"fromObjectId": {"a": 1}}, "parent IDs"),
    ],
)
def test_no_associations_rejects_malformed_context_whatever_status(
    generated, status, context, message
):
    malformed = no_links("a")
    malformed["context"] = context
    helper, post, _ = reader(
        batch(status=status, errors=[malformed], numErrors=1), generated=generated
    )
    with pytest.raises(RuntimeError, match=f"Malformed HubSpot NO_ASSOCIATIONS_FOUND {message}"):
        helper.read("contacts", "companies", ["a"])
    assert post.call_count == 1


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.parametrize("status", ["COMPLETE", "PROCESSING"])
def test_no_associations_validates_parent_ids_for_any_category(generated, status):
    """Only OBJECT_NOT_FOUND resolves parents, but every category is validated."""
    malformed = no_links("a")
    malformed["category"] = "VALIDATION_ERROR"
    malformed["context"]["fromObjectId"] = [{}]
    helper, post, _ = reader(
        batch(status=status, errors=[malformed], numErrors=1), generated=generated
    )
    with pytest.raises(RuntimeError, match="Malformed HubSpot NO_ASSOCIATIONS_FOUND parent IDs"):
        helper.read("contacts", "companies", ["a"])
    assert post.call_count == 1


@pytest.mark.parametrize("generated", [False, True])
def test_no_associations_with_other_category_does_not_resolve_parents(generated):
    """A well-formed NO_ASSOCIATIONS_FOUND outside OBJECT_NOT_FOUND still retries."""
    unexplained = no_links("a")
    unexplained["category"] = "VALIDATION_ERROR"
    helper, post, _ = reader(
        *([batch(errors=[unexplained], numErrors=1)] * 6), generated=generated
    )
    with pytest.raises(RuntimeError, match="exhausted retries"):
        helper.read("contacts", "companies", ["a"])
    assert post.call_count == 6
