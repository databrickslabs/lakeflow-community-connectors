"""Mock-based unit tests for AzureDevopsLakeflowConnect.

These tests stub ``requests.Session`` responses to cover specific bug
scenarios and edge cases — complementing the live-API integration
suite in ``test_azure_devops_lakeflow_connect.py``. They run without
credentials and are therefore safe for CI.

Each test targets a specific past bug or contract so a future regression
surfaces here instead of being reported by a user.
"""

from unittest.mock import patch, MagicMock

import pytest

from databricks.labs.community_connector.sources.azure_devops.azure_devops import (
    AzureDevopsLakeflowConnect,
)


# ---------------------------------------------------------------------------
# Test helpers
# ---------------------------------------------------------------------------


def _response(status_code: int = 200, json_body=None, headers=None):
    """Build a mock ``requests.Response``-like object."""
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = json_body if json_body is not None else {}
    resp.headers = headers if headers is not None else {}
    resp.text = str(json_body) if json_body is not None else ""
    return resp


@pytest.fixture
def conn():
    """AzureDevopsLakeflowConnect with a stubbed ``requests.Session``.

    ``conn.project`` defaults to "proj1" so tests that don't exercise
    multi-project discovery skip the ``_read_projects`` API round-trip.
    """
    c = AzureDevopsLakeflowConnect(
        {
            "organization": "testorg",
            "project": "proj1",
            "personal_access_token": "fake-pat",
        }
    )
    c._session = MagicMock()
    return c


# ---------------------------------------------------------------------------
# _discover_workitem_ids — WIQL escaping and project scoping
# ---------------------------------------------------------------------------


def test_wiql_escapes_single_quote_in_project_name(conn):
    """Review comment #3: project names with apostrophes must be escaped."""
    conn._session.post.return_value = _response(json_body={"workItems": []})

    conn._discover_workitem_ids("Bob's Team")

    posted = conn._session.post.call_args
    query = posted.kwargs["json"]["query"]
    # Escaped form present
    assert "'Bob''s Team'" in query
    # Unescaped form (which would break WIQL parsing) absent
    assert "= 'Bob's Team'" not in query


def test_wiql_filters_by_team_project(conn):
    """Issue #8: WIQL must scope to a project via System.TeamProject."""
    conn._session.post.return_value = _response(json_body={"workItems": []})

    conn._discover_workitem_ids("myproject")

    query = conn._session.post.call_args.kwargs["json"]["query"]
    assert "[System.TeamProject] = 'myproject'" in query


# ---------------------------------------------------------------------------
# _read_users — drained-offset termination contract
# ---------------------------------------------------------------------------


def test_read_users_drained_returns_start_offset_unchanged(conn):
    """Review comment #4: no continuation token ⇒ return start_offset so
    end_offset == start_offset and pagination terminates cleanly."""
    conn._session.get.return_value = _response(
        json_body={"value": [{"descriptor": "abc", "displayName": "X"}]},
        headers={},  # no X-MS-ContinuationToken
    )

    start = {"prior": "state"}
    records, end = conn._read_users(start, {})
    records = list(records)

    assert len(records) == 1
    assert records[0]["descriptor"] == "abc"
    assert end is start or end == start  # unchanged offset


def test_read_users_passes_continuation_token_when_present(conn):
    """With a continuation token, the offset carries it forward."""
    conn._session.get.return_value = _response(
        json_body={"value": [{"descriptor": "a"}]},
        headers={"X-MS-ContinuationToken": "token-abc"},
    )

    _, offset = conn._read_users({}, {})
    assert offset == {"continuationToken": "token-abc"}


# ---------------------------------------------------------------------------
# _read_workitem_revisions — derived columns + isLastBatch semantics
# ---------------------------------------------------------------------------


def test_workitem_revisions_populates_derived_columns(conn):
    """Issue #9: workItemId, revisedDate, url must be populated."""
    conn._session.get.return_value = _response(
        json_body={
            "values": [
                {
                    "id": 42,
                    "rev": 3,
                    "fields": {
                        "System.Id": 42,
                        "System.RevisedDate": "2026-04-20T10:00:00Z",
                        "System.ChangedDate": "2026-04-20T10:00:00Z",
                    },
                }
            ],
            "isLastBatch": True,
            "continuationToken": "tok",
        }
    )
    # Skip the projects-list API call by passing project explicitly
    records, _ = conn._read_workitem_revisions({}, {"project": "proj1"})
    records = list(records)

    assert len(records) == 1
    rec = records[0]
    assert rec["workItemId"] == 42  # mirror of id
    assert rec["revisedDate"] == "2026-04-20T10:00:00Z"  # hoisted
    assert rec["url"] == (
        "https://dev.azure.com/testorg/proj1/_apis/wit/workItems/42/revisions/3"
    )


def test_workitem_revisions_isLastBatch_false_returns_resume(conn):
    """Phase 1 fix: isLastBatch=false ⇒ mid-pagination; offset carries resume."""
    conn._session.get.return_value = _response(
        json_body={
            "values": [{"id": 1, "rev": 1, "fields": {}}],
            "isLastBatch": False,
            "continuationToken": "mid-token",
        }
    )

    _, offset = conn._read_workitem_revisions({}, {"project": "proj1"})
    assert offset["resume"]["project"] == "proj1"
    assert offset["resume"]["continuationToken"] == "mid-token"


def test_workitem_revisions_mid_pagination_token_taken_from_next_link(conn):
    """A mid-pagination batch (isLastBatch false) with the token only in
    ``nextLink`` still saves a resume point; without it the next call would
    restart the project from the beginning."""
    conn._session.get.return_value = _response(
        json_body={
            "values": [{"id": 1, "rev": 1, "fields": {}}],
            "isLastBatch": False,
            "nextLink": (
                "https://dev.azure.com/testorg/proj1/_apis/wit/reporting/"
                "workItemRevisions?continuationToken=7;5;3&api-version=7.1"
            ),
        }
    )

    _, offset = conn._read_workitem_revisions({}, {"project": "proj1"})
    assert offset["resume"] == {"project": "proj1", "continuationToken": "7;5;3"}


def test_workitem_revisions_isLastBatch_true_finalizes_watermark(conn):
    """Phase 1 fix: isLastBatch=true ⇒ watermark advances, no resume key."""
    conn._session.get.return_value = _response(
        json_body={
            "values": [{"id": 1, "rev": 1, "fields": {}}],
            "isLastBatch": True,
            "continuationToken": "final-token",
        }
    )

    _, offset = conn._read_workitem_revisions({}, {"project": "proj1"})
    assert offset["watermarks"]["proj1"] == "final-token"
    assert "resume" not in offset


# ---------------------------------------------------------------------------
# _read_workitems — cross-project scoping
# ---------------------------------------------------------------------------


def test_workitems_wiql_scoped_to_project(conn):
    """Issue #8: WIQL must include TeamProject filter; otherwise items from
    other projects leak in and get labeled with the current loop's project."""
    conn._session.post.return_value = _response(json_body={"workItems": []})

    conn._read_workitems({}, {"project": "projA"})

    query = conn._session.post.call_args.kwargs["json"]["query"]
    assert "[System.TeamProject] = 'projA'" in query


# ---------------------------------------------------------------------------
# Offset must advance on every non-empty batch (#307). Spark's
# SimpleDataSourceStreamReader aborts a managed run with
# SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE otherwise.
# ---------------------------------------------------------------------------


def _items(*pairs):
    """Work items as the bulk GET returns them: ``fields`` is a dict."""
    return {
        "count": len(pairs),
        "value": [
            {"id": i, "rev": 1, "fields": {"System.Id": i, "System.ChangedDate": changed}}
            for i, changed in pairs
        ],
    }


def test_workitems_explicit_ids_first_call_advances_offset(conn):
    """With the ``ids`` option, the first call used to return the items with the
    unchanged offset ``{}``, aborting the first batch of a managed run."""
    conn._session.get.return_value = _response(
        json_body=_items((1, "2024-01-01T10:00:00Z"), (2, "2024-01-03T10:00:00Z"))
    )

    records, offset = conn._read_workitems({}, {"project": "proj1", "ids": "1,2"})

    assert [r["id"] for r in records] == [1, 2]
    assert offset == {"watermarks": {"proj1": "2024-01-03T10:00:00Z"}, "ids": "1,2"}
    conn._session.post.assert_not_called()  # explicit ids skip WIQL discovery


def test_workitems_explicit_ids_unchanged_returns_empty_batch(conn):
    """Nothing changed since the watermark: empty batch, same offset (converges)."""
    conn._session.get.return_value = _response(
        json_body=_items((1, "2024-01-01T10:00:00Z"), (2, "2024-01-03T10:00:00Z"))
    )
    start = {"watermarks": {"proj1": "2024-01-03T10:00:00Z"}, "ids": "1,2"}

    records, offset = conn._read_workitems(start, {"project": "proj1", "ids": "2, 1"})

    assert list(records) == []
    assert offset == start  # same selection, in any order or spacing


def test_workitems_new_ids_list_forces_one_batch(conn):
    """Adding item 15, which last changed before the watermark, must still land:
    a changed selection emits the selected items once, then converges."""
    conn._session.get.return_value = _response(
        json_body=_items(
            (2, "2024-01-01T10:00:00Z"), (10, "2024-01-03T10:00:00Z"), (15, "2023-06-01T10:00:00Z")
        )
    )
    start = {"watermarks": {"proj1": "2024-01-03T10:00:00Z"}, "ids": "2,10"}

    records, offset = conn._read_workitems(start, {"project": "proj1", "ids": "2,10,15"})
    assert sorted(r["id"] for r in records) == [2, 10, 15]
    assert offset == {"watermarks": {"proj1": "2024-01-03T10:00:00Z"}, "ids": "2,10,15"}

    again, offset2 = conn._read_workitems(offset, {"project": "proj1", "ids": "2,10,15"})
    assert list(again) == []
    assert offset2 == offset


def test_workitems_ids_across_projects_emit_each_item_once(conn):
    """With ``ids`` and no ``project``, every project is read and the bulk GET
    returns the listed items whatever project is in the URL. Each item must
    land once, under its own project, and only its project's watermark moves."""
    body = {
        "count": 2,
        "value": [
            {"id": 1, "rev": 1, "fields": {"System.Id": 1, "System.TeamProject": "ProjA",
                                           "System.ChangedDate": "2024-01-01T10:00:00Z"}},
            {"id": 2, "rev": 1, "fields": {"System.Id": 2, "System.TeamProject": "projB",
                                           "System.ChangedDate": "2024-02-01T10:00:00Z"}},
        ],
    }
    conn._session.get.return_value = _response(json_body=body)
    conn.project = None  # no project option: every project is read

    with patch.object(conn, "_resolve_projects", return_value=["projA", "projB"]):
        records, offset = conn._read_workitems({}, {"ids": "1,2"})

    records = list(records)
    assert sorted(r["id"] for r in records) == [1, 2]
    assert {r["id"]: r["project_name"] for r in records} == {1: "projA", 2: "projB"}
    assert offset["watermarks"] == {
        "projA": "2024-01-01T10:00:00Z", "projB": "2024-02-01T10:00:00Z",
    }


def test_workitems_ids_with_a_project_id_keeps_the_items(conn):
    """``project`` can be an ID, but ``System.TeamProject`` holds the name.
    With ``project`` set only one project is read, so nothing is filtered."""
    project_id = "6ce954b1-ce1f-45d1-b94d-e6bf2464ba2c"
    conn.project = project_id
    conn._session.get.return_value = _response(json_body={
        "count": 2,
        "value": [
            {"id": 2, "rev": 1, "fields": {"System.TeamProject": "Fabrikam",
                                           "System.ChangedDate": "2024-01-01T10:00:00Z"}},
            {"id": 10, "rev": 1, "fields": {"System.TeamProject": "Fabrikam",
                                            "System.ChangedDate": "2024-01-03T10:00:00Z"}},
        ],
    })

    records, offset = conn._read_workitems({}, {"ids": "2,10"})

    assert sorted(r["id"] for r in records) == [2, 10]
    assert offset["watermarks"] == {project_id: "2024-01-03T10:00:00Z"}


def test_workitems_ids_from_an_unlisted_project_are_reported(conn, caplog):
    """An item whose System.TeamProject isn't in the project list is kept under
    no project; until #360, that's logged rather than dropped silently."""
    conn.project = None
    conn._session.get.return_value = _response(json_body={"count": 1, "value": [
        {"id": 7, "rev": 1, "fields": {"System.TeamProject": "Elsewhere",
                                       "System.ChangedDate": "2024-01-01T10:00:00Z"}}]})
    with patch.object(conn, "_resolve_projects", return_value=["projA"]), \
            caplog.at_level("WARNING"):
        records, _ = conn._read_workitems({}, {"ids": "7"})
    assert list(records) == []
    assert "1 listed id(s) weren't returned under any of the 1 projects read (e.g. 7)" in caplog.text


def test_workitems_ids_across_projects_dedupe_items_without_a_team_project(conn):
    """Items without ``System.TeamProject`` pass the project filter, so only
    the id check keeps each one from landing once per project."""
    conn.project = None
    conn._session.get.return_value = _response(
        json_body=_items((1, "2024-01-01T10:00:00Z"), (2, "2024-01-02T10:00:00Z"))
    )

    with patch.object(conn, "_resolve_projects", return_value=["projA", "projB"]):
        records, _ = conn._read_workitems({}, {"ids": "1,2"})

    assert sorted(r["id"] for r in records) == [1, 2]


def test_workitems_unparseable_changed_date_warns(conn, caplog):
    conn._session.get.return_value = _response(json_body=_items((1, "not-a-date")))

    with caplog.at_level("WARNING"):
        records, offset = conn._read_workitems(
            {"watermarks": {}, "ids": "1"}, {"project": "proj1", "ids": "1"}
        )

    assert list(records) == []
    assert offset == {"watermarks": {}, "ids": "1"}
    assert "none of the 1 items read for project proj1 has a parseable" in caplog.text


def test_workitems_wiql_unchanged_watermark_returns_empty_batch(conn):
    """The WIQL path (no ``ids``) with nothing changed since the watermark must
    return an empty batch at the same offset, or Spark would abort on rows
    returned without advancing (the bug this PR fixes)."""
    conn._session.post.return_value = _response(json_body={"workItems": [{"id": 2}, {"id": 10}]})
    conn._session.get.return_value = _response(
        json_body=_items((2, "2024-01-01T10:00:00Z"), (10, "2024-01-03T10:00:00Z"))
    )
    start = {"watermarks": {"proj1": "2024-01-03T10:00:00Z"}}
    records, offset = conn._read_workitems(start, {"project": "proj1"})
    assert list(records) == []
    assert offset == start


def test_workitems_switch_from_ids_to_wiql_forces_one_batch(conn):
    conn._session.post.return_value = _response(json_body={"workItems": [{"id": 2}, {"id": 10}]})
    conn._session.get.return_value = _response(
        json_body=_items((2, "2024-01-01T10:00:00Z"), (10, "2024-01-03T10:00:00Z"))
    )
    start = {"watermarks": {"proj1": "2024-01-03T10:00:00Z"}, "ids": "2,10"}

    records, offset = conn._read_workitems(start, {"project": "proj1"})
    assert sorted(r["id"] for r in records) == [2, 10]
    assert offset == {"watermarks": {"proj1": "2024-01-03T10:00:00Z"}}


def test_workitems_offset_saved_before_ids_tracking_emits_once(conn):
    """A 0.1.0-era offset has no ``ids`` key: one batch re-reads the selection
    (CDC dedupes it on ``rev``), then the run converges."""
    conn._session.get.return_value = _response(
        json_body=_items((1, "2024-01-01T10:00:00Z"), (2, "2024-01-03T10:00:00Z"))
    )
    old = {"watermarks": {"proj1": "2024-01-03T10:00:00Z"}}

    records, offset = conn._read_workitems(old, {"project": "proj1", "ids": "1,2"})
    assert [r["id"] for r in records] == [1, 2]
    assert offset == {"watermarks": {"proj1": "2024-01-03T10:00:00Z"}, "ids": "1,2"}


def test_workitems_changed_date_compares_as_timestamp(conn):
    """As strings, ``.5Z`` sorts after ``.51Z``; as timestamps, .51 is later."""
    conn._session.get.return_value = _response(
        json_body=_items((1, "2024-01-03T10:00:00.51Z"))
    )
    start = {"watermarks": {"proj1": "2024-01-03T10:00:00.5Z"}, "ids": "1"}

    records, offset = conn._read_workitems(start, {"project": "proj1", "ids": "1"})
    assert [r["id"] for r in records] == [1]
    assert offset["watermarks"]["proj1"] == "2024-01-03T10:00:00.51Z"


def test_workitems_fraction_padding_matters(conn):
    """Here the unpadded fractions sort the wrong way (49 > 5): without the
    padding in _changed_date_key, a watermark at .49Z would hide an item at .5Z."""
    conn._session.get.return_value = _response(json_body=_items((1, "2024-01-03T10:00:00.5Z")))
    start = {"watermarks": {"proj1": "2024-01-03T10:00:00.49Z"}, "ids": "1"}

    records, offset = conn._read_workitems(start, {"project": "proj1", "ids": "1"})
    assert [r["id"] for r in records] == [1]
    assert offset["watermarks"]["proj1"] == "2024-01-03T10:00:00.5Z"


def test_workitems_ids_key_is_stable_for_equal_numbers(conn):
    """"1" and "01" sort as equal numbers; the text breaks the tie, so the saved
    ids key is the same whatever order the option lists them in."""
    conn._session.get.return_value = _response(json_body=_items((1, "2024-01-01T10:00:00Z")))
    _, a = conn._read_workitems({}, {"project": "proj1", "ids": "1,01"})
    _, b = conn._read_workitems({}, {"project": "proj1", "ids": "01,1"})
    assert a["ids"] == b["ids"] == "01,1"


def test_workitems_ids_with_non_numeric_values_sort_after_numbers(conn):
    """"²" is a digit to isdigit() but not decimal; int() would raise on it."""
    conn._session.get.return_value = _response(json_body=_items((2, "2024-01-01T10:00:00Z")))
    _, offset = conn._read_workitems({}, {"project": "proj1", "ids": "²,abc,2"})
    assert offset["ids"] == "2,abc,²"


@pytest.mark.parametrize("ids", [",", " , ,"])
def test_workitems_ids_with_no_ids_raises_instead_of_reading_everything(conn, ids):
    with pytest.raises(ValueError, match="lists no work item IDs"):
        conn._read_workitems({}, {"project": "proj1", "ids": ids})
    conn._session.post.assert_not_called()  # no WIQL fallback


@pytest.mark.parametrize("is_last", [True, False])
def test_workitem_revisions_records_without_any_token_raise(conn, is_last):
    conn._session.get.return_value = _response(
        json_body={"values": [{"id": 1, "rev": 1, "fields": {}}], "isLastBatch": is_last}
    )
    with pytest.raises(RuntimeError, match="1 revision\\(s\\) for project 'proj1' with no continuationToken"):
        conn._read_workitem_revisions({}, {"project": "proj1"})


def test_workitem_revisions_empty_last_batch_without_token_is_fine(conn):
    conn._session.get.return_value = _response(json_body={"values": [], "isLastBatch": True})
    records, offset = conn._read_workitem_revisions({}, {"project": "proj1"})
    assert list(records) == []
    assert offset == {"watermarks": {}}


def test_workitems_max_changed_date_uses_timestamp_order(conn):
    conn._session.get.return_value = _response(
        json_body=_items((1, "2024-01-03T10:00:00.51Z"), (2, "2024-01-03T10:00:00.5Z"))
    )
    _, offset = conn._read_workitems({}, {"project": "proj1", "ids": "1,2"})
    assert offset["watermarks"]["proj1"] == "2024-01-03T10:00:00.51Z"


def test_workitem_revisions_watermark_taken_from_next_link(conn):
    """Microsoft's documented last batch can carry the token only inside
    ``nextLink``. It used to be dropped, so no watermark was saved and the next
    run re-read everything with an unchanged offset."""
    conn._session.get.return_value = _response(
        json_body={
            "values": [{"id": 1, "rev": 1, "fields": {}}],
            "isLastBatch": True,
            "nextLink": (
                "https://dev.azure.com/testorg/proj1/_apis/wit/reporting/"
                "workItemRevisions?continuationToken=3;2;1&api-version=7.1"
            ),
        }
    )

    records, offset = conn._read_workitem_revisions({}, {"project": "proj1"})

    assert len(list(records)) == 1
    assert offset == {"watermarks": {"proj1": "3;2;1"}}


def test_workitem_revisions_top_level_token_wins_over_next_link(conn):
    """When both are present, the top-level ``continuationToken`` is the token
    saved; the one inside ``nextLink`` is only a fallback."""
    conn._session.get.return_value = _response(
        json_body={
            "values": [{"id": 1, "rev": 1, "fields": {}}],
            "isLastBatch": True,
            "continuationToken": "9;9;9",
            "nextLink": (
                "https://dev.azure.com/testorg/proj1/_apis/wit/reporting/"
                "workItemRevisions?continuationToken=3;2;1&api-version=7.1"
            ),
        }
    )

    _, offset = conn._read_workitem_revisions({}, {"project": "proj1"})

    assert offset == {"watermarks": {"proj1": "9;9;9"}}


def test_workitem_revisions_next_run_passes_watermark_and_converges(conn):
    """The saved watermark is sent back; no newer revisions means an empty batch
    with the same offset."""
    conn._session.get.return_value = _response(
        json_body={
            "values": [],
            "isLastBatch": True,
            "nextLink": (
                "https://dev.azure.com/testorg/proj1/_apis/wit/reporting/"
                "workItemRevisions?continuationToken=3;2;1&api-version=7.1"
            ),
        }
    )
    start = {"watermarks": {"proj1": "3;2;1"}}

    records, offset = conn._read_workitem_revisions(start, {"project": "proj1"})

    assert list(records) == []
    assert offset == start
    params = conn._session.get.call_args.kwargs.get("params") or conn._session.get.call_args.args[1]
    assert params["continuationToken"] == "3;2;1"


def test_token_from_next_link_handles_missing_and_absent_param():
    extract = AzureDevopsLakeflowConnect._token_from_next_link
    assert extract(None) is None
    assert extract("https://x/y?api-version=7.1") is None
    assert extract("https://x/y?continuationToken=abc&api-version=7.1") == "abc"


# ---------------------------------------------------------------------------
# _read_pullrequests — incremental watermarks
# ---------------------------------------------------------------------------


def _make_pullrequests_mock(conn, prs: list):
    """Prime the session.get queue for one project / one repo pullrequests fetch."""
    conn._session.get.side_effect = [
        # _resolve_repo_pairs -> _read_repositories for proj1
        _response(
            json_body={
                "value": [
                    {"id": "r1", "name": "r1", "project": {"name": "proj1"}}
                ]
            }
        ),
        # _fetch_pullrequests
        _response(json_body={"value": prs}),
    ]


def test_pullrequests_initial_fetch_sets_watermark(conn):
    """First run: watermark = max(closedDate ∨ creationDate)."""
    _make_pullrequests_mock(
        conn,
        [
            {
                "pullRequestId": 1,
                "status": "completed",
                "closedDate": "2026-04-20T10:00:00Z",
                "creationDate": "2026-04-19T09:00:00Z",
            },
            {
                "pullRequestId": 2,
                "status": "active",
                "creationDate": "2026-04-21T11:00:00Z",
            },
        ],
    )

    records, offset = conn._read_pullrequests({}, {})
    records = list(records)
    assert len(records) == 2
    assert offset["watermarks"]["proj1/r1"] == "2026-04-21T11:00:00Z"


def test_pullrequests_incremental_uses_updated_filter(conn):
    """With watermark present: searchCriteria.queryTimeRangeType=updated."""
    _make_pullrequests_mock(conn, [])

    prior = {"watermarks": {"proj1/r1": "2026-04-19T00:00:00Z"}}
    conn._read_pullrequests(prior, {})

    fetch_params = conn._session.get.call_args_list[-1].kwargs["params"]
    assert fetch_params["searchCriteria.queryTimeRangeType"] == "updated"
    assert fetch_params["searchCriteria.minTime"] == "2026-04-19T00:00:00Z"


def test_pullrequests_stable_offset_when_no_changes(conn):
    """No new PRs ⇒ end_offset == start_offset (termination)."""
    _make_pullrequests_mock(conn, [])

    prior = {"watermarks": {"proj1/r1": "2026-04-19T00:00:00Z"}}
    records, offset = conn._read_pullrequests(prior, {})
    assert list(records) == []
    assert offset == prior


# ---------------------------------------------------------------------------
# _read_pullrequest_threads — Option D hybrid
# ---------------------------------------------------------------------------


def _make_threads_mock(conn, pr_ids: list[int], threads_by_pr: dict):
    """Prime the session.get queue for threads auto-discovery path."""
    calls = [
        # _resolve_repo_pairs -> _read_repositories
        _response(
            json_body={
                "value": [
                    {"id": "r1", "name": "r1", "project": {"name": "proj1"}}
                ]
            }
        ),
        # _list_updated_pr_ids -> pullrequests
        _response(
            json_body={
                "value": [{"pullRequestId": pid} for pid in pr_ids]
            }
        ),
    ]
    # One /threads response per PR
    for pid in pr_ids:
        calls.append(_response(json_body={"value": threads_by_pr[pid]}))
    conn._session.get.side_effect = calls


def test_threads_uses_pullrequests_updated_filter_for_discovery(conn):
    """Option D: PR discovery via queryTimeRangeType=updated."""
    _make_threads_mock(
        conn,
        [42],
        {42: [{"id": 99, "lastUpdatedDate": "2026-04-21T12:00:00Z"}]},
    )

    prior = {"watermarks": {"proj1/r1": "2026-04-20T00:00:00Z"}}
    records, offset = conn._read_pullrequest_threads(prior, {})
    records = list(records)

    assert len(records) == 1
    assert records[0]["pullrequest_id"] == 42
    assert offset["watermarks"]["proj1/r1"] == "2026-04-21T12:00:00Z"

    # The 2nd call was the PR-discovery via pullrequests endpoint
    discovery_params = conn._session.get.call_args_list[1].kwargs["params"]
    assert discovery_params["searchCriteria.queryTimeRangeType"] == "updated"
    assert discovery_params["searchCriteria.minTime"] == "2026-04-20T00:00:00Z"


def test_threads_client_side_filter_drops_old_threads(conn):
    """Threads with lastUpdatedDate <= watermark are dropped client-side."""
    _make_threads_mock(
        conn,
        [1],
        {
            1: [
                # Before watermark — should be filtered out
                {"id": 1, "lastUpdatedDate": "2026-04-19T00:00:00Z"},
                # After watermark — should pass through
                {"id": 2, "lastUpdatedDate": "2026-04-21T00:00:00Z"},
            ]
        },
    )

    prior = {"watermarks": {"proj1/r1": "2026-04-20T00:00:00Z"}}
    records, _ = conn._read_pullrequest_threads(prior, {})
    records = list(records)

    assert len(records) == 1
    assert records[0]["id"] == 2


def test_threads_explicit_pr_bypasses_watermarks(conn):
    """repo_id + pr_id ⇒ fetch single PR's threads without touching offsets."""
    conn._session.get.return_value = _response(
        json_body={
            "value": [{"id": 1, "lastUpdatedDate": "2026-04-21T00:00:00Z"}]
        }
    )

    opts = {"repository_id": "r1", "pullrequest_id": "42"}
    prior = {"watermarks": {"something": "else"}}
    records, offset = conn._read_pullrequest_threads(prior, opts)
    records = list(records)

    assert len(records) == 1
    assert records[0]["pullrequest_id"] == 42
    assert offset == prior  # unchanged


# ---------------------------------------------------------------------------
# _read_commits — per-repo watermark + strict-dedup
# ---------------------------------------------------------------------------


def _make_commits_mock(conn, repos: list, commits_by_repo: dict):
    """Prime session.get for commits auto-discovery."""
    calls = [
        _response(json_body={"value": repos}),  # _read_repositories
    ]
    for repo in repos:
        calls.append(
            _response(json_body={"value": commits_by_repo[repo["id"]]})
        )
    conn._session.get.side_effect = calls


def test_commits_per_repo_watermarks(conn):
    """Each repo gets its own watermark, keyed by project/repo_id."""
    repos = [
        {"id": "r1", "name": "r1", "project": {"name": "proj1"}},
        {"id": "r2", "name": "r2", "project": {"name": "proj1"}},
    ]
    _make_commits_mock(
        conn,
        repos,
        {
            "r1": [
                {
                    "commitId": "abc",
                    "committer": {"date": "2026-04-20T10:00:00Z"},
                }
            ],
            "r2": [
                {
                    "commitId": "def",
                    "committer": {"date": "2026-04-21T11:00:00Z"},
                }
            ],
        },
    )

    records, offset = conn._read_commits({}, {})
    records = list(records)
    assert len(records) == 2
    assert offset["watermarks"]["proj1/r1"] == "2026-04-20T10:00:00Z"
    assert offset["watermarks"]["proj1/r2"] == "2026-04-21T11:00:00Z"


def test_commits_incremental_uses_fromDate(conn):
    """Subsequent runs must pass searchCriteria.fromDate."""
    _make_commits_mock(
        conn,
        [{"id": "r1", "name": "r1", "project": {"name": "proj1"}}],
        {"r1": []},
    )

    prior = {"watermarks": {"proj1/r1": "2026-04-20T00:00:00Z"}}
    conn._read_commits(prior, {})

    fetch_params = conn._session.get.call_args_list[-1].kwargs["params"]
    assert fetch_params["searchCriteria.fromDate"] == "2026-04-20T00:00:00Z"


def test_commits_client_side_strict_gt_dedups_boundary(conn):
    """ADO's inclusive >= filter + client-side > = strict overall.
    Records at exactly the watermark must be dropped, not duplicated."""
    _make_commits_mock(
        conn,
        [{"id": "r1", "name": "r1", "project": {"name": "proj1"}}],
        {
            "r1": [
                # At watermark ⇒ drop
                {
                    "commitId": "a",
                    "committer": {"date": "2026-04-20T00:00:00Z"},
                },
                # After watermark ⇒ keep
                {
                    "commitId": "b",
                    "committer": {"date": "2026-04-21T00:00:00Z"},
                },
            ]
        },
    )

    prior = {"watermarks": {"proj1/r1": "2026-04-20T00:00:00Z"}}
    records, _ = conn._read_commits(prior, {})
    records = list(records)
    assert len(records) == 1
    assert records[0]["commitId"] == "b"


# ---------------------------------------------------------------------------
# _read_pushes — same pattern as commits
# ---------------------------------------------------------------------------


def test_pushes_per_repo_watermarks(conn):
    """Pushes follow the commits pattern: per-repo watermarks."""
    repos = [{"id": "r1", "name": "r1", "project": {"name": "proj1"}}]
    conn._session.get.side_effect = [
        _response(json_body={"value": repos}),
        _response(
            json_body={
                "value": [
                    {"pushId": 1, "date": "2026-04-20T10:00:00.123Z"}
                ]
            }
        ),
    ]

    records, offset = conn._read_pushes({}, {})
    records = list(records)
    assert len(records) == 1
    assert offset["watermarks"]["proj1/r1"] == "2026-04-20T10:00:00.123Z"


# ---------------------------------------------------------------------------
# _for_all_repos — narrow exception handling
# ---------------------------------------------------------------------------


def test_for_all_repos_skips_runtime_error(conn):
    """Review comment #5: RuntimeError (403/404 etc.) is skipped gracefully."""
    conn._session.get.return_value = _response(
        json_body={
            "value": [
                {"id": "r1", "name": "r1", "project": {"name": "proj1"}},
                {"id": "r2", "name": "r2", "project": {"name": "proj1"}},
            ]
        }
    )

    calls = []

    def reader(start_offset, opts):
        calls.append(opts["repository_id"])
        if opts["repository_id"] == "r1":
            raise RuntimeError("simulated 403")
        return iter([{"commitId": "ok"}]), {}

    records, _ = conn._for_all_repos({}, {}, reader)
    records = list(records)
    assert len(records) == 1  # only r2 succeeded
    assert calls == ["r1", "r2"]  # both attempted


def test_for_all_repos_propagates_non_runtime_error(conn):
    """Review comment #5: non-RuntimeError (genuine bug) must propagate."""
    conn._session.get.return_value = _response(
        json_body={
            "value": [
                {"id": "r1", "name": "r1", "project": {"name": "proj1"}}
            ]
        }
    )

    def buggy_reader(start_offset, opts):
        raise AttributeError("genuine programming bug")

    with pytest.raises(AttributeError):
        conn._for_all_repos({}, {}, buggy_reader)


def test_batch_read_of_users_returns_every_page(conn):
    """A snapshot batch read of users follows X-MS-ContinuationToken; reading
    only the first page would make the snapshot apply delete the other users."""
    from databricks.labs.community_connector.sparkpds.lakeflow_datasource import (  # pylint: disable=import-outside-toplevel
        read_whole_table,
    )

    conn._session.get.side_effect = [
        _response(json_body={"value": [{"descriptor": "a"}, {"descriptor": "b"}]},
                  headers={"X-MS-ContinuationToken": "t2"}),
        _response(json_body={"value": [{"descriptor": "c"}]}, headers={}),
    ]

    records = list(read_whole_table(conn, "users", {}))

    assert [r["descriptor"] for r in records] == ["a", "b", "c"]
    assert conn._session.get.call_count == 2


def test_only_users_follows_offsets_in_batch_reads(conn):
    assert conn.batch_read_follows_offsets("users", {}) is True
    assert conn.batch_read_follows_offsets("pullrequests", {}) is False
