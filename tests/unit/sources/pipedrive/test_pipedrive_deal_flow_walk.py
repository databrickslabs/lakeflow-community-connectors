"""deal_flow parent walk: deals edited, archived or unarchived mid-walk.

Invariant: a deal that changes while the walk runs is still visited, so its
window entries are not lost.  Deals that share one update_time are walked as a
group, never split by the batch cap.
"""

from databricks.labs.community_connector.sources.pipedrive.pipedrive import (
    PipedriveLakeflowConnect,
)
from databricks.labs.community_connector.sources.pipedrive.pipedrive_utils import (
    PipedriveAPIError,
    normalize_ts,
    now_utc,
)

LOWER = "2024-01-01T00:00:00Z"
UNTIL = "2024-06-01T00:00:00Z"


class _FakeClient:
    """In-memory /deals, /deals/archived and /deals/{id}/flow with mutation hooks.

    v2 pages hold one deal each and are evaluated lazily, so a mutation made
    while one deal's flow is fetched is visible to the next page request.
    """

    def __init__(self, deals, flows, hooks):
        self.deals = deals  # id -> {"id", "update_time", "archived"}
        self.flows = flows  # id -> [entry dict]
        self.hooks = hooks  # id -> callable(client), run once on first flow fetch
        self.flow_calls = []

    def iter_v2_pages(self, path, params):
        """One deal per page, filtered and sorted like the v2 list endpoints."""
        archived = path.endswith("/archived")
        since = params["updated_since"]
        until = params.get("updated_until")
        emitted = set()
        while True:
            candidates = sorted(
                (
                    d
                    for d in self.deals.values()
                    if d["archived"] == archived
                    and d["update_time"] >= since
                    and (until is None or d["update_time"] <= until)
                    and d["id"] not in emitted
                ),
                key=lambda d: (d["update_time"], d["id"]),
            )
            if not candidates:
                return
            deal = candidates[0]
            emitted.add(deal["id"])
            yield [{"id": deal["id"], "update_time": deal["update_time"]}]

    def iter_v1_pages(self, path, params):  # pylint: disable=unused-argument
        """A deal's flow as one page; runs the deal's mutation hook first."""
        deal_id = int(path.split("/")[-2])
        self.flow_calls.append(deal_id)
        hook = self.hooks.pop(deal_id, None)
        if hook:
            hook(self)
        yield [
            {"object": "dealChange", "timestamp": e["log_time"], "data": dict(e)}
            for e in self.flows.get(deal_id, [])
        ]


def _entry(entry_id, deal_id, log_time):
    return {"id": entry_id, "item_id": deal_id, "log_time": log_time}


def _run_to_completion(connector, table_options, max_batches=100, start=None):
    offset = start or {"cursor": LOWER}
    rows = []
    for _ in range(max_batches):
        records, end = connector.read_table("deal_flow", offset, table_options)
        rows.extend(records)
        if end == offset:
            return rows, end
        offset = end
        if offset == {"cursor": UNTIL}:
            # One more call must be a no-op (stream caught up to init time).
            records, again = connector.read_table("deal_flow", offset, table_options)
            assert not list(records) and again == offset
            return rows, offset
    raise AssertionError("deal_flow did not converge")


def test_deals_changed_mid_walk_keep_their_window_entries():
    """Edited, archived and unarchived deals are all still visited."""
    deals = {
        1: {"id": 1, "update_time": "2024-02-01T00:00:00Z", "archived": False},
        2: {"id": 2, "update_time": "2024-03-01T00:00:00Z", "archived": False},
        3: {"id": 3, "update_time": "2024-04-01T00:00:00Z", "archived": False},
        4: {"id": 4, "update_time": "2024-01-15T00:00:00Z", "archived": True},
        5: {"id": 5, "update_time": "2024-02-15T00:00:00Z", "archived": True},
    }
    flows = {
        1: [_entry(101, 1, "2024-02-01 00:00:00")],
        2: [_entry(201, 2, "2024-03-01 00:00:00")],
        3: [_entry(301, 3, "2024-04-01 00:00:00")],
        4: [_entry(401, 4, "2024-01-15 00:00:00")],
        5: [_entry(501, 5, "2024-02-15 00:00:00")],
    }

    def edit_2_and_archive_3(client):
        # Edited after ``until``, before the walk reaches it.
        client.deals[2]["update_time"] = "2024-07-01T00:00:00Z"
        client.flows[2].append(_entry(202, 2, "2024-07-01 00:00:00"))
        # Archived mid-walk: leaves /deals with a bumped update_time.
        client.deals[3].update(archived=True, update_time="2024-07-02T00:00:00Z")

    def unarchive_5(client):
        # Unarchived while /deals/archived is walked: re-enters /deals,
        # which phase 0 already finished.
        client.deals[5].update(archived=False, update_time=normalize_ts(now_utc()))

    def edit_1_after_processing(client):
        # Already processed: moves to the end of the sort and is revisited.
        client.deals[1]["update_time"] = "2024-07-03T00:00:00Z"

    hooks = {1: edit_2_and_archive_3, 4: unarchive_5}
    client = _FakeClient(deals, flows, hooks)
    # Deal 1's own edit happens once deal 3 (archived) is fetched in phase 1.
    hooks[3] = edit_1_after_processing

    connector = PipedriveLakeflowConnect(
        {"api_token": "fake", "start_date": LOWER}
    )
    connector._client = client  # pylint: disable=protected-access
    connector._init_time = UNTIL  # pylint: disable=protected-access

    rows, final = _run_to_completion(
        connector, {"max_records_per_batch": "1", "lookback_seconds": "0"}
    )

    assert final == {"cursor": UNTIL}
    ids = {r["id"] for r in rows}
    # Every entry in (LOWER, UNTIL] is emitted; 202 is past ``until``.
    assert ids == {101, 201, 301, 401, 501}
    # Re-visits are allowed (deal_flow upserts on id); nothing is lost.
    assert set(client.flow_calls) == {1, 2, 3, 4, 5}


def test_deal_flow_is_upserted_on_id():
    """Revisited deals re-emit rows, so deal_flow must upsert on ``id``."""
    connector = PipedriveLakeflowConnect({"api_token": "fake"})
    metadata = connector.read_table_metadata("deal_flow", {})
    assert metadata["ingestion_type"] == "cdc"
    assert metadata["primary_keys"] == ["id"]
    assert metadata["cursor_field"] == "log_time"


def test_lookback_widens_the_entry_window_not_only_the_parent_walk():
    """An entry logged just before the cursor is emitted when lookback covers it.

    Regression for review finding: ``lookback_seconds`` used to widen only the
    parent deal walk, so an entry logged shortly before the stored cursor was
    still filtered out by ``log_time > cursor``.
    """
    cursor = "2024-03-01T00:00:00Z"
    # A deal's update_time is at or after its newest flow entry.  The parent walk
    # starts at cursor - lookback, so the deal is visited with 1h and skipped with 0.
    deals = {1: {"id": 1, "update_time": "2024-03-02T00:00:00Z", "archived": False}}
    flows = {
        1: [
            _entry(101, 1, "2024-02-29 23:30:00"),  # 30 min before cursor: inside 1h lookback
            _entry(102, 1, "2024-02-29 22:30:00"),  # 1.5h before cursor: outside lookback
            _entry(103, 1, "2024-03-02 00:00:00"),  # after cursor: always emitted
        ]
    }

    def run(lookback):
        connector = PipedriveLakeflowConnect({"api_token": "fake", "start_date": LOWER})
        connector._client = _FakeClient(deals, flows, {})  # pylint: disable=protected-access
        connector._init_time = UNTIL  # pylint: disable=protected-access
        rows, final = _run_to_completion(
            connector,
            {"max_records_per_batch": "1", "lookback_seconds": str(lookback)},
            start={"cursor": cursor},
        )
        assert final == {"cursor": UNTIL}
        return {r["id"] for r in rows}

    assert run(3600) == {101, 103}
    assert run(0) == {103}


def test_deals_tied_on_update_time_are_each_visited_once_under_a_one_record_cap():
    """The walk must not stop inside a group of deals that share one update_time.

    Deals 1 to 3 share a timestamp; a batch cap of one must still read all of them
    before the batch ends, so every entry is emitted exactly once.
    """
    tied = "2024-02-01T00:00:00Z"
    deals = {i: {"id": i, "update_time": tied, "archived": False} for i in (1, 2, 3)}
    deals[4] = {"id": 4, "update_time": "2024-03-01T00:00:00Z", "archived": False}
    flows = {i: [_entry(100 + i, i, "2024-02-01 00:00:00")] for i in (1, 2, 3)}
    flows[4] = [_entry(104, 4, "2024-03-01 00:00:00")]

    connector = PipedriveLakeflowConnect({"api_token": "fake", "start_date": LOWER})
    connector._client = _FakeClient(deals, flows, {})  # pylint: disable=protected-access
    connector._init_time = UNTIL  # pylint: disable=protected-access

    rows, final = _run_to_completion(
        connector,
        {"max_records_per_batch": "1", "lookback_seconds": "0"},
        start={"cursor": LOWER},
    )

    assert final == {"cursor": UNTIL}
    assert sorted(r["id"] for r in rows) == [101, 102, 103, 104]


def test_skipped_flow_call_logs_the_deal_id_and_the_rest_still_load(caplog):
    """A 404 on one deal's flow is skipped with a log line naming that deal."""
    deals = {
        7: {"id": 7, "update_time": "2024-02-01T00:00:00Z", "archived": False},
        8: {"id": 8, "update_time": "2024-02-02T00:00:00Z", "archived": False},
    }
    flows = {8: [_entry(801, 8, "2024-02-02 00:00:00")]}
    client = _FakeClient(deals, flows, {})
    flow_of = client.iter_v1_pages

    def flow_gone_for_7(path, params):
        if path.split("/")[-2] == "7":
            raise PipedriveAPIError("deal gone", status_code=404, is_json=True)
        return flow_of(path, params)

    client.iter_v1_pages = flow_gone_for_7
    connector = PipedriveLakeflowConnect({"api_token": "fake", "start_date": LOWER})
    connector._client = client  # pylint: disable=protected-access
    connector._init_time = UNTIL  # pylint: disable=protected-access

    with caplog.at_level("WARNING"):
        rows, _ = _run_to_completion(
            connector, {"max_records_per_batch": "5000", "lookback_seconds": "0"}
        )

    assert [r["id"] for r in rows] == [801]
    skipped = [r.getMessage() for r in caplog.records if "skipped deal" in r.getMessage()]
    assert skipped and all("deal 7" in message and "404" in message for message in skipped)

