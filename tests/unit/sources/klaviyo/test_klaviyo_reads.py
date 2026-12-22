"""Tests for Klaviyo ties across batches, the unified events path, paging and retries.

Reuses the filter-aware ``FakePages`` from ``test_klaviyo_paging``.
Covers rows sharing one timestamp across several capped batches, the
``events`` read path shared by ``read_table`` and the streaming
partitions (including the drained lookback and the 500-window limit),
``links.next`` pagination, the stop at the init time, the errors for rows
without a cursor or id, and HTTP retries on 429 / 503 / dropped connections.
"""

import logging

import pytest
import requests

from databricks.labs.community_connector.sources.klaviyo import klaviyo as kmod
from databricks.labs.community_connector.sources.klaviyo import klaviyo_utils as kutils
from databricks.labs.community_connector.sources.klaviyo.klaviyo_schemas import (
    EVENTS_MAX_WINDOWS_PER_BATCH,
    SEEN_IDS_WARN_THRESHOLD,
)
from tests.unit.sources.klaviyo.test_klaviyo_paging import (
    INIT_TS,
    FakePages,
    _connector,
    _drain,
    _record,
    _response,
    _stamp,
)

URL = "https://a.klaviyo.com/api/profiles/"


# --------------------------------------------------------------------------- #
# Ties across batches
# --------------------------------------------------------------------------- #


def test_five_rows_at_one_timestamp_are_each_emitted_once_across_batches(monkeypatch):
    # Arrange: five profiles share one ``updated`` second; a batch limit of 2
    # means three batches end inside that second, so ``seen_ids`` must
    # carry over between batches.
    tied = _stamp(5)
    recs = [_record(f"p{i}", "updated", tied) for i in range(5)]
    recs.append(_record("later", "updated", _stamp(6)))
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, "updated"))

    # Act
    rows, offset = _drain(_connector(), "profiles", {"max_records_per_batch": "2"})

    # Assert
    ids = [r["id"] for r in rows]
    assert len(ids) == len(set(ids)) == 6
    assert offset["cursor"] == _stamp(6)


def test_many_ids_at_one_timestamp_log_a_warning(monkeypatch, caplog):
    # Arrange
    count = SEEN_IDS_WARN_THRESHOLD + 1
    recs = [_record(f"p{i}", "updated", _stamp(5)) for i in range(count)]
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, "updated"))

    # Act
    with caplog.at_level(logging.WARNING, logger=kmod.__name__):
        _connector().read_table("profiles", {}, {"max_records_per_batch": str(count)})

    # Assert
    assert any("share cursor timestamp" in r.getMessage() for r in caplog.records)


# --------------------------------------------------------------------------- #
# Walk stops at the init time; rows without a cursor or id raise
# --------------------------------------------------------------------------- #


def test_walk_stops_at_the_first_row_past_the_init_time(monkeypatch):
    # Arrange: count how many records the walk pulls from the pages.
    pulled: list[str] = []
    recs = [
        _record("before", "updated", _stamp(5)),
        _record("after", "updated", "2026-05-21T00:00:00+00:00"),
        _record("later", "updated", "2026-05-22T00:00:00+00:00"),
    ]

    def counting_pages(_session, _url, _params, _label, pacer=None):
        del pacer
        for rec in recs:
            pulled.append(rec["id"])
            yield rec

    monkeypatch.setattr(kmod, "paginate_get", counting_pages)

    # Act
    records, _ = _connector().read_table("profiles", {}, {})

    # Assert: the row after INIT_TS is dropped, and nothing after it is read.
    assert [r["id"] for r in records] == ["before"]
    assert pulled == ["before", "after"]


@pytest.mark.parametrize(
    "bad",
    [
        {"type": "x", "id": "n1", "attributes": {}},
        {"type": "x", "id": "n1", "attributes": {"updated": "not a time"}},
        {"type": "x", "attributes": {"updated": "2026-05-01T00:05:00+00:00"}},
    ],
    ids=["no-cursor", "bad-cursor", "no-id"],
)
def test_a_row_without_a_cursor_or_id_raises_naming_the_table(monkeypatch, bad):
    # Arrange: skipping it would move the cursor past a row never read.
    recs = [bad, _record("ok", "updated", _stamp(5))]
    monkeypatch.setattr(kmod, "paginate_get", lambda *a, **k: iter(recs))

    # Act / Assert
    with pytest.raises(RuntimeError, match="profiles"):
        _connector().read_table("profiles", {}, {})


# --------------------------------------------------------------------------- #
# events: one read path for read_table and the streaming partitions
# --------------------------------------------------------------------------- #


def _events_fake(monkeypatch, days: int) -> FakePages:
    recs = [
        _record(f"e{day}", "datetime", f"2026-04-{day:02d}T12:00:00+00:00")
        for day in range(1, days + 1)
    ]
    fake = FakePages(recs, "datetime")
    monkeypatch.setattr(kmod, "paginate_get", fake)
    return fake


def test_events_read_table_and_partitions_read_the_same_rows_and_offset(monkeypatch):
    # Arrange
    _events_fake(monkeypatch, days=10)
    options = {"start_timestamp": "2026-04-01T00:00:00Z"}
    start = {"cursor": "2026-04-03T00:00:00Z", "drained": True}

    # Act
    batch_rows, batch_offset = _connector().read_table("events", start, options)
    connector = _connector()
    stream_end = connector.latest_offset("events", options, start)
    stream_rows = [
        row
        for part in connector.get_partitions("events", options, start, stream_end)
        for row in connector.read_partition("events", part, options)
    ]

    # Assert
    assert batch_offset == stream_end == {"cursor": INIT_TS, "drained": True}
    assert sorted(r["id"] for r in batch_rows) == sorted(r["id"] for r in stream_rows)


def test_events_drained_streaming_batch_starts_one_lookback_back(monkeypatch):
    # Arrange: the previous trigger drained at 2026-04-03; a back-dated
    # event at 02:30 that day arrived late.
    fake = FakePages(
        [
            _record("late", "datetime", "2026-04-02T23:30:00+00:00"),
            _record("new", "datetime", "2026-04-05T00:00:00+00:00"),
        ],
        "datetime",
    )
    monkeypatch.setattr(kmod, "paginate_get", fake)
    connector = _connector()
    start = {"cursor": "2026-04-03T00:00:00Z", "drained": True}

    # Act
    end = connector.latest_offset("events", {}, start)
    parts = connector.get_partitions("events", {}, start, end)
    ids = [r["id"] for p in parts for r in connector.read_partition("events", p, {})]

    # Assert
    assert parts[0]["start"] == "2026-04-02T23:00:00Z"
    assert sorted(ids) == ["late", "new"]


def test_events_drained_lookback_never_makes_a_batch_over_the_window_limit(monkeypatch):
    # Arrange: a drained offset far behind the init time, so the 500-window
    # limit applies; the lookback must not add a 501st window.
    monkeypatch.setattr(kmod, "paginate_get", FakePages([], "datetime"))
    connector = _connector()
    start = {"cursor": "2024-01-01T00:00:00Z", "drained": True}

    # Act
    end = connector.latest_offset("events", {}, start)
    parts = connector.get_partitions("events", {}, start, end)

    # Assert
    assert len(parts) == EVENTS_MAX_WINDOWS_PER_BATCH
    assert parts[0]["start"] == "2023-12-31T23:00:00Z"
    assert parts[-1]["end"] == end["cursor"]
    assert end["drained"] is False


def test_events_read_table_cap_stops_after_a_window_and_resumes(monkeypatch):
    # Arrange: one event per day, 1-day windows, batch limit of 3 rows.
    _events_fake(monkeypatch, days=10)
    options = {"start_timestamp": "2026-04-01T00:00:00Z", "max_records_per_batch": "3"}

    # Act
    batches, offset = _drain_batches(_connector(), "events", options)

    # Assert: the first batch stops after the third window; every event
    # once (no drained lookback mid-backfill), ending at the init time.
    first, _ = _connector().read_table("events", {}, options)
    assert len(list(first)) == 3
    _, first_offset = _connector().read_table("events", {}, options)
    assert first_offset == {"cursor": "2026-04-04T00:00:00Z", "drained": False}
    ids = [r["id"] for b in batches for r in b]
    assert len(ids) == len(set(ids)) == 10
    assert offset == {"cursor": INIT_TS, "drained": True}


def test_events_offset_at_the_init_time_does_not_move(monkeypatch):
    # Arrange
    monkeypatch.setattr(kmod, "paginate_get", FakePages([], "datetime"))
    at_init = {"cursor": INIT_TS, "drained": True}

    # Act
    records, offset = _connector().read_table("events", at_init, {})
    end = _connector().latest_offset("events", {}, at_init)

    # Assert
    assert not list(records)
    assert offset == end == at_init


# --------------------------------------------------------------------------- #
# Pagination via links.next
# --------------------------------------------------------------------------- #


def test_paginate_get_follows_links_next_with_page_cursor(monkeypatch):
    # Arrange
    pages = [
        {
            "data": [{"id": "a"}],
            "links": {"next": "https://a.klaviyo.com/api/lists/?page%5Bcursor%5D=abc"},
        },
        {"data": [{"id": "b"}], "links": {"next": None}},
    ]
    sent: list[dict] = []

    def fake_api_get(_session, _url, params, _label, pacer=None):
        del pacer
        sent.append(dict(params or {}))
        return pages.pop(0)

    monkeypatch.setattr(kutils, "api_get", fake_api_get)

    # Act
    ids = [
        r["id"] for r in kutils.paginate_get(requests.Session(), URL, {"page[size]": "10"}, "lists")
    ]

    # Assert
    assert ids == ["a", "b"]
    assert "page[cursor]" not in sent[0]
    assert sent[1] == {"page[size]": "10", "page[cursor]": "abc"}


# --------------------------------------------------------------------------- #
# HTTP retries
# --------------------------------------------------------------------------- #


def _scripted_session(monkeypatch, outcomes: list) -> requests.Session:
    def scripted_get(*_a, **_k):
        item = outcomes.pop(0) if len(outcomes) > 1 else outcomes[0]
        if isinstance(item, Exception):
            raise item
        return item

    session = requests.Session()
    monkeypatch.setattr(session, "get", scripted_get)
    monkeypatch.setattr(kutils.time, "sleep", lambda _s: None)
    return session


@pytest.mark.parametrize("status", [429, 503])
def test_retriable_status_is_retried_then_succeeds(monkeypatch, status):
    # Arrange
    session = _scripted_session(monkeypatch, [_response(status), _response(200)])

    # Act
    response = kutils.request_with_retry(session, URL)

    # Assert
    assert response.status_code == 200


def test_last_response_is_returned_when_retries_run_out(monkeypatch):
    # Arrange
    calls: list[int] = []
    session = _scripted_session(monkeypatch, [_response(503)])
    original = session.get

    def counting_get(*a, **k):
        calls.append(1)
        return original(*a, **k)

    monkeypatch.setattr(session, "get", counting_get)

    # Act
    response = kutils.request_with_retry(session, URL)

    # Assert
    assert response.status_code == 503
    assert len(calls) == kutils.MAX_RETRIES


def test_dropped_body_is_retried(monkeypatch):
    # Arrange
    session = _scripted_session(
        monkeypatch,
        [requests.exceptions.ChunkedEncodingError("connection broken"), _response(200)],
    )

    # Act
    response = kutils.request_with_retry(session, URL)

    # Assert
    assert response.status_code == 200


# --------------------------------------------------------------------------- #
# Option validation
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    ("table", "key", "value"),
    [
        ("profiles", "max_records_per_batch", "10k"),
        ("profiles", "max_records_per_batch", "0"),
        ("profiles", "page_size", "abc"),
        ("events", "window_seconds", "1d"),
        ("events", "lookback_seconds", "-5"),
        ("profiles", "lookback_seconds", "-5"),
        ("profiles", "lookback_seconds", str(7 * 86400 + 1)),
    ],
)
def test_bad_option_raises_naming_it(monkeypatch, table, key, value):
    # Arrange
    monkeypatch.setattr(kmod, "paginate_get", FakePages([], "updated"))
    options = {"start_timestamp": "2026-05-01T00:00:00Z", key: value}

    # Act / Assert
    with pytest.raises(ValueError, match=key):
        _connector().read_table(table, {}, options)


def test_page_size_above_the_endpoint_maximum_is_reduced_with_a_warning(monkeypatch, caplog):
    # Arrange: lists allow at most 10 per page.
    fake = FakePages([], "updated")
    monkeypatch.setattr(kmod, "paginate_get", fake)

    # Act
    with caplog.at_level(logging.WARNING, logger=kmod.__name__):
        _connector().read_table("lists", {}, {"page_size": "50"})

    # Assert
    assert fake.calls[0]["page[size]"] == "10"
    assert "page_size=50" in caplog.text


# --------------------------------------------------------------------------- #
# Round 4
# --------------------------------------------------------------------------- #


def _drain_batches(connector, table, options, offset=None):
    """Like ``_drain`` but returns each batch's rows separately."""
    batches, offset = [], offset or {}
    for _ in range(100):
        records, nxt = connector.read_table(table, offset, options)
        batches.append(list(records))
        if nxt == offset:
            return batches, offset
        offset = nxt
    pytest.fail("read_table did not converge")
    return batches, offset


def test_limited_batches_each_stay_within_the_batch_limit(monkeypatch):
    # Arrange
    recs = [_record(f"p{i}", "updated", _stamp(i)) for i in range(7)]
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, "updated"))

    # Act
    batches, _ = _drain_batches(_connector(), "profiles", {"max_records_per_batch": "3"})

    # Assert: the batch limit really splits the read, not just the total.
    non_empty = [b for b in batches if b]
    assert len(non_empty) > 1
    assert all(len(b) <= 3 for b in batches)
    ids = [r["id"] for b in batches for r in b]
    assert len(ids) == len(set(ids)) == 7


def test_campaign_partition_reads_only_since_up_to_until(monkeypatch):
    # Arrange: rows before ``since``, inside, at the init time and after it.
    recs = [
        _record("before", "updated_at", "2026-05-01T00:00:00+00:00"),
        _record("inside", "updated_at", "2026-05-10T00:00:00+00:00"),
        _record("at_init", "updated_at", INIT_TS.replace("Z", "+00:00")),
        _record("after", "updated_at", "2026-05-21T00:00:00+00:00"),
    ]
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, "updated_at"))
    partition = {"channel": "email", "since": "2026-05-05T00:00:00Z", "until": INIT_TS}

    # Act
    rows = list(_connector().read_partition("campaigns", partition, {}))

    # Assert
    assert [r["id"] for r in rows] == ["inside"]
    assert rows[0]["channel"] == "email"


def test_retry_backoff_grows_on_repeated_503(monkeypatch):
    # Arrange
    session = requests.Session()
    monkeypatch.setattr(session, "get", lambda *a, **k: _response(503))
    waits: list[float] = []
    monkeypatch.setattr(kutils.time, "sleep", waits.append)

    # Act
    kutils.request_with_retry(session, URL)

    # Assert: each wait is longer than the one before (±20% jitter).
    assert len(waits) == kutils.MAX_RETRIES - 1
    assert all(later > earlier for earlier, later in zip(waits, waits[1:]))


@pytest.mark.parametrize(
    ("table", "column"), [("profiles", "properties"), ("segments", "definition")]
)
def test_free_form_columns_are_sent_as_json(monkeypatch, table, column):
    # Arrange: nested values, lists and booleans.
    value = {"condition_groups": [{"conditions": [{"negate": False, "value": 500}]}], "tags": ["a"]}
    recs = [_record("x1", "updated", _stamp(1), **{column: value})]
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, "updated"))

    # Act
    (row,) = list(_connector().read_table(table, {}, {})[0])

    # Assert: valid JSON, not Python str() text.
    import json  # pylint: disable=import-outside-toplevel

    assert json.loads(row[column]) == value
    schema = _connector().get_table_schema(table, {})
    assert schema[column].dataType.typeName() == "variant"


def test_events_partition_skips_rows_outside_its_window(monkeypatch):
    # Arrange: a fake that ignores filters entirely, like the simulator.
    recs = [
        _record("early", "datetime", "2026-05-01T00:00:00+00:00"),
        _record("inside", "datetime", "2026-05-02T12:00:00+00:00"),
        _record("late", "datetime", "2026-05-03T00:00:00+00:00"),
    ]
    monkeypatch.setattr(kmod, "paginate_get", lambda *a, **k: iter(recs))
    window = {"start": "2026-05-02T00:00:00Z", "end": "2026-05-03T00:00:00Z"}

    # Act
    rows = list(_connector().read_partition("events", window, {}))

    # Assert
    assert [r["id"] for r in rows] == ["inside"]


def test_lookback_of_500_windows_or_more_is_rejected(monkeypatch):
    # Arrange: 1-second windows and the default 3600 s lookback.
    monkeypatch.setattr(kmod, "paginate_get", FakePages([], "datetime"))
    options = {"window_seconds": "1"}
    start = {"cursor": "2026-05-10T00:00:00Z", "drained": True}

    # Act / Assert
    with pytest.raises(ValueError, match="lookback_seconds"):
        _connector().latest_offset("events", options, start)
    with pytest.raises(ValueError, match="lookback_seconds"):
        _connector().get_partitions("events", options, start, {"cursor": INIT_TS})


@pytest.mark.parametrize("bad", ["not-a-date", "2024/01/01"])
def test_bad_start_timestamp_raises_naming_it(monkeypatch, bad):
    # Arrange
    monkeypatch.setattr(kmod, "paginate_get", FakePages([], "datetime"))

    # Act / Assert
    with pytest.raises(ValueError, match="start_timestamp"):
        _connector().read_table("events", {}, {"start_timestamp": bad})


def test_start_timestamp_is_sent_normalised_and_bounds_the_lookback(monkeypatch):
    # Arrange
    monkeypatch.setattr(kmod, "paginate_get", FakePages([], "datetime"))
    options = {"start_timestamp": "2026-05-10"}
    connector = _connector()

    # Act: a first read, and a drained read whose lookback would go before it.
    first = connector.get_partitions("events", options, {}, {"cursor": INIT_TS})
    drained = connector.get_partitions(
        "events",
        options,
        {"cursor": "2026-05-10T00:30:00Z", "drained": True},
        {"cursor": INIT_TS},
    )

    # Assert
    assert first[0]["start"] == "2026-05-10T00:00:00Z"
    assert drained[0]["start"] == "2026-05-10T00:00:00Z"


@pytest.mark.parametrize("table", ["profiles", "metrics"])
def test_batch_read_of_a_non_partitioned_table_is_one_whole_table_partition(monkeypatch, table):
    # Arrange: more rows than one batch.
    recs = [_record(f"r{i}", "updated", _stamp(i)) for i in range(5)]
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, "updated"))
    connector = _connector()
    options = {"max_records_per_batch": "2"}

    # Act: what the batch reader does (no offsets).
    parts = connector.get_partitions(table, options)
    rows = [r for p in parts for r in connector.read_partition(table, p, options)]

    # Assert: no fallback needed, and the whole table is read.
    assert parts == [{"whole_table": table}]
    assert sorted(r["id"] for r in rows) == [f"r{i}" for i in range(5)]


def test_batch_reads_follow_offsets_for_cursor_walk_tables():
    # Act / Assert
    connector = _connector()
    for table in ("profiles", "lists", "flows", "segments", "templates", "events", "campaigns"):
        assert connector.batch_read_follows_offsets(table, {})
    assert not connector.batch_read_follows_offsets("metrics", {})


# --------------------------------------------------------------------------- #
# Round 5
# --------------------------------------------------------------------------- #


def _campaign(rid: str, updated_at: str, channel: str | None = None) -> dict:
    extra = {"_channel": channel} if channel else {}
    return _record(rid, "updated_at", updated_at, **extra)


def test_campaigns_read_table_stops_after_the_window_that_reaches_the_batch_limit(monkeypatch):
    # Arrange: one campaign in each of three 30-day windows, one per channel.
    recs = [
        _campaign("jan", "2026-01-01T00:00:00+00:00", "email"),
        _campaign("feb", "2026-02-15T00:00:00+00:00", "sms"),
        _campaign("apr", "2026-04-01T00:00:00+00:00", "mobile_push"),
    ]
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, "updated_at"))
    options = {"max_records_per_batch": "1"}

    # Act
    batches, offset = _drain_batches(_connector(), "campaigns", options)

    # Assert: the first batch is the first window only; each campaign
    # once, on its own channel; the drained offset is the init time.
    assert [r["id"] for r in batches[0]] == ["jan"]
    _, first_offset = _connector().read_table("campaigns", {}, options)
    assert first_offset == {"cursor": "2026-01-31T00:00:00Z", "drained": False}
    pairs = sorted((r["channel"], r["id"]) for b in batches for r in b)
    assert pairs == [("email", "jan"), ("mobile_push", "apr"), ("sms", "feb")]
    assert offset == {"cursor": INIT_TS, "drained": True}


def test_campaigns_streaming_batch_spans_at_most_the_window_limit(monkeypatch):
    # Arrange: the oldest campaign is years before the init time.
    from databricks.labs.community_connector.sources.klaviyo.klaviyo_schemas import (  # pylint: disable=import-outside-toplevel
        CAMPAIGN_CHANNELS,
        CAMPAIGNS_MAX_WINDOWS_PER_BATCH,
    )

    recs = [_campaign("old", "2024-01-01T00:00:00+00:00")]
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, "updated_at"))
    connector = _connector()

    # Act
    end = connector.latest_offset("campaigns", {}, {})
    parts = connector.get_partitions("campaigns", {}, {}, end)
    resumed = connector.latest_offset("campaigns", {}, end)

    # Assert: 12 windows x 3 channels, ending at the batch end; the next
    # batch carries on from there.
    assert len(parts) == CAMPAIGNS_MAX_WINDOWS_PER_BATCH * len(CAMPAIGN_CHANNELS)
    assert parts[0]["since"] == "2024-01-01T00:00:00Z"
    assert parts[-1]["until"] == end["cursor"] == "2024-12-26T00:00:00Z"
    assert resumed["cursor"] > end["cursor"]


def test_campaigns_with_no_rows_go_straight_to_the_init_time(monkeypatch):
    # Arrange
    monkeypatch.setattr(kmod, "paginate_get", FakePages([], "updated_at"))

    # Act
    records, offset = _connector().read_table("campaigns", {}, {})

    # Assert
    assert not list(records)
    assert offset == {"cursor": INIT_TS, "drained": True}


@pytest.mark.parametrize(
    ("table", "field", "partition"),
    [
        ("events", "datetime", {"start": "2026-05-01T00:00:00Z", "end": "2026-05-02T00:00:00Z"}),
        (
            "campaigns",
            "updated_at",
            {"channel": "email", "since": "2026-05-01T00:00:00Z", "until": INIT_TS},
        ),
    ],
)
@pytest.mark.parametrize("missing", ["timestamp", "id"])
def test_a_partition_row_without_a_timestamp_or_id_raises_naming_the_table(
    monkeypatch, table, field, partition, missing
):
    # Arrange
    if missing == "timestamp":
        bad = {"type": "x", "id": "n1", "attributes": {}}
    else:
        bad = {"type": "x", "attributes": {field: "2026-05-01T06:00:00+00:00"}}
    recs = [bad, _record("ok", field, "2026-05-01T12:00:00+00:00")]
    monkeypatch.setattr(kmod, "paginate_get", lambda *a, **k: iter(recs))

    # Act / Assert
    with pytest.raises(RuntimeError, match=table):
        list(_connector().read_partition(table, partition, {}))


@pytest.mark.parametrize("table", ["profiles", "metrics"])
def test_latest_offset_rejects_a_table_that_is_not_partitioned(table):
    # Act / Assert: no events-shaped offset for another table.
    with pytest.raises(NotImplementedError, match=table):
        _connector().latest_offset(table, {}, {})


def test_json_columns_are_encoded_into_a_new_row():
    # Arrange
    row = {"id": "x", "properties": {"a": 1}}

    # Act
    encoded = kmod._json_encode_columns(row, ("properties",))  # pylint: disable=protected-access

    # Assert: the input row is left as it was.
    assert encoded == {"id": "x", "properties": '{"a": 1}'}
    assert row == {"id": "x", "properties": {"a": 1}}


def test_whole_table_read_that_never_settles_raises(monkeypatch):
    # Arrange: read_table returns a new offset on every call.
    from databricks.labs.community_connector.sparkpds import (  # pylint: disable=import-outside-toplevel
        lakeflow_datasource,
    )

    monkeypatch.setattr(lakeflow_datasource, "MAX_BATCH_READ_CALLS", 3)
    connector = _connector()
    calls = iter(range(100))
    monkeypatch.setattr(
        connector, "read_table", lambda *_a: (iter([]), {"cursor": str(next(calls))})
    )

    # Act / Assert: the framework's call limit applies.
    with pytest.raises(RuntimeError, match="profiles"):
        list(connector.read_partition("profiles", {"whole_table": "profiles"}, {}))


def test_flows_pacer_is_built_once_per_connector(monkeypatch):
    # Arrange
    built: list[str] = []
    real = kmod.make_pacer

    def counting(label):
        built.append(label)
        return real(label)

    monkeypatch.setattr(kmod, "make_pacer", counting)
    monkeypatch.setattr(kmod, "paginate_get", FakePages([], "updated"))
    connector = _connector()

    # Act
    connector.read_table("flows", {}, {})
    connector.read_table("flows", {}, {})

    # Assert: the 60/m budget carries over between batches.
    assert built == ["flows"]


def test_large_retry_after_is_clamped(monkeypatch):
    # Arrange
    session = requests.Session()
    responses = [_response(429, {"Retry-After": "100000"}), _response(200)]
    monkeypatch.setattr(session, "get", lambda *a, **k: responses.pop(0))
    waits: list[float] = []
    monkeypatch.setattr(kutils.time, "sleep", waits.append)

    # Act
    kutils.request_with_retry(session, URL)

    # Assert: at most the clamp plus its 20% positive jitter.
    assert kutils.MAX_RETRY_AFTER_SECONDS <= waits[0] <= kutils.MAX_RETRY_AFTER_SECONDS * 1.2


@pytest.mark.parametrize(
    ("value", "micro"),
    [
        ("2026-05-01T10:00:00.5Z", 500_000),
        ("2026-05-01T10:00:00.12+00:00", 120_000),
        ("2026-05-01T10:00:00.123456789Z", 123_456),
    ],
)
def test_fractional_seconds_of_any_length_parse(value, micro):
    # Act: Python 3.10's fromisoformat accepts only 3 or 6 digits.
    parsed = kmod._parse_iso(value)  # pylint: disable=protected-access

    # Assert
    assert parsed.microsecond == micro
    assert parsed.utcoffset().total_seconds() == 0


def test_cursor_walk_tables_are_the_non_partitioned_cdc_tables():
    # Act / Assert
    assert kmod.CURSOR_WALK_TABLES == {"profiles", "lists", "flows", "segments", "templates"}


# --------------------------------------------------------------------------- #
# Round 6
# --------------------------------------------------------------------------- #


def test_campaigns_first_read_starts_at_the_oldest_stamp_across_channels(monkeypatch):
    # Arrange: ``sms`` has an older campaign than ``email``.
    recs = [
        _campaign("mail", "2026-03-01T00:00:00+00:00", "email"),
        _campaign("text", "2026-01-01T00:00:00+00:00", "sms"),
    ]
    fake = FakePages(recs, "updated_at")
    monkeypatch.setattr(kmod, "paginate_get", fake)
    connector = _connector()

    # Act
    parts = connector.get_partitions("campaigns", {}, {}, {"cursor": INIT_TS})
    email_rows = [
        r for p in parts if p["channel"] == "email"
        for r in connector.read_partition("campaigns", p, {})
    ]

    # Assert: the first window starts at the ``sms`` stamp, and the
    # ``email`` partitions never see the ``sms`` campaign.
    assert parts[0]["since"] == "2026-01-01T00:00:00Z"
    assert [r["id"] for r in email_rows] == ["mail"]
    assert any("equals(messages.channel,'mobile_push')" in c["filter"] for c in fake.calls)


def test_out_of_order_rows_raise(monkeypatch):
    # Arrange: the API is asked for ``sort=updated`` but returns a row
    # older than the one before it.
    recs = [_record("b", "updated", _stamp(9)), _record("a", "updated", _stamp(5))]
    monkeypatch.setattr(kmod, "paginate_get", lambda *a, **k: iter(recs))

    # Act / Assert
    with pytest.raises(RuntimeError, match="out of updated order"):
        _connector().read_table("profiles", {}, {})


def test_every_attempt_timing_out_raises_naming_the_url(monkeypatch):
    # Arrange
    session = _scripted_session(monkeypatch, [requests.Timeout("slow")])

    # Act / Assert
    with pytest.raises(RuntimeError, match=f"{URL}.*Timeout"):
        kutils.request_with_retry(session, URL)


def test_a_400_names_the_label_and_the_revision(monkeypatch):
    # Arrange
    monkeypatch.setattr(kutils, "request_with_retry", lambda *a, **k: _response(400))
    session = requests.Session()
    session.headers["revision"] = "2026-07-15"

    # Act / Assert
    with pytest.raises(RuntimeError, match=r"profiles \(revision 2026-07-15\): 400"):
        kutils.api_get(session, URL, None, "profiles")


def test_pacer_makes_the_fourth_call_in_one_second_wait(monkeypatch):
    # Arrange: a fake clock that only moves when the pacer sleeps.
    clock = {"now": 1000.0}
    slept: list[float] = []

    def fake_sleep(seconds):
        slept.append(seconds)
        clock["now"] += seconds

    monkeypatch.setattr(kutils.time, "monotonic", lambda: clock["now"])
    monkeypatch.setattr(kutils.time, "sleep", fake_sleep)
    pacer = kutils.RatePacer(burst_per_sec=3, steady_per_min=60)

    # Act
    for _ in range(4):
        pacer.acquire()

    # Assert: three calls go straight through; the fourth waits about 1 s.
    assert len(slept) == 1
    assert 1.0 <= slept[0] <= 1.05


def test_pacer_holds_to_sixty_calls_a_minute(monkeypatch):
    # Arrange: time moves 0.4 s per call, so the per-second budget never binds.
    clock = {"now": 1000.0}
    slept: list[float] = []

    def fake_sleep(seconds):
        slept.append(seconds)
        clock["now"] += seconds

    monkeypatch.setattr(kutils.time, "monotonic", lambda: clock["now"])
    monkeypatch.setattr(kutils.time, "sleep", fake_sleep)
    pacer = kutils.RatePacer(burst_per_sec=3, steady_per_min=60)

    # Act
    for _ in range(61):
        pacer.acquire()
        clock["now"] += 0.4

    # Assert: the 61st call waits until the first leaves the 60 s window.
    assert len(slept) == 1
    assert slept[0] == pytest.approx(60.0 - 60 * 0.4, abs=0.05)


# --------------------------------------------------------------------------- #
# Code review: send_strategy on each revision, channels by revision, empty tables
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    ("send_strategy", "expected"),
    [
        # 2024-10-15 (verified live).
        (
            {
                "method": "static",
                "options_static": {
                    "datetime": "2026-01-10T15:32:00+00:00",
                    "is_local": True,
                    "send_past_recipients_immediately": True,
                },
                "options_throttled": None,
                "options_sto": None,
            },
            {"options_static.datetime": "2026-01-10T15:32:00+00:00"},
        ),
        # 2026-07-15 static (verified live).
        (
            {
                "method": "static",
                "datetime": "2026-01-10T15:32:00+00:00",
                "options": {"is_local": True, "send_past_recipients_immediately": True},
            },
            {"datetime": "2026-01-10T15:32:00+00:00", "options.is_local": True},
        ),
        # 2026-07-15 throttled and smart send time (Klaviyo's OpenAPI spec).
        (
            {"method": "throttled", "datetime": "2026-01-10T15:32:00+00:00", "throttle_percentage": 10},
            {"throttle_percentage": 10},
        ),
        ({"method": "smart_send_time", "date": "2026-01-10"}, {"date": "2026-01-10"}),
    ],
)
def test_send_strategy_of_each_revision_lands_in_the_schema(send_strategy, expected):
    # Arrange
    from databricks.labs.community_connector.libs.utils import (  # pylint: disable=import-outside-toplevel
        parse_value,
    )

    field = _connector().get_table_schema("campaigns", {})["send_strategy"].dataType

    # Act
    row = parse_value(send_strategy, field).asDict(recursive=True)

    # Assert: every value from the response is kept, none comes back null.
    for path, value in expected.items():
        got = row
        for part in path.split("."):
            got = got[part]
        assert got == value
    assert row["method"] == send_strategy["method"]


@pytest.mark.parametrize(
    ("revision", "channels"),
    [
        ("2024-10-15", ["email", "sms"]),
        ("2024-10-15.pre", ["email", "sms"]),
        ("2025-01-15", ["email", "sms", "mobile_push"]),
        ("2026-07-15", ["email", "sms", "mobile_push"]),
    ],
)
def test_mobile_push_is_read_only_on_revisions_that_accept_it(monkeypatch, revision, channels):
    # Arrange
    monkeypatch.setattr(kmod, "paginate_get", FakePages([], "updated_at"))
    connector = kmod.KlaviyoLakeflowConnect({"api_key": "pk_test", "api_revision": revision})
    connector._init_ts = INIT_TS  # pylint: disable=protected-access

    # Act
    parts = connector.get_partitions(
        "campaigns", {}, {"cursor": "2026-05-01T00:00:00Z"}, {"cursor": INIT_TS}
    )

    # Assert
    assert [p["channel"] for p in parts] == channels


def test_an_empty_cursor_walk_table_settles_on_its_first_read(monkeypatch):
    # Arrange
    monkeypatch.setattr(kmod, "paginate_get", FakePages([], "updated"))

    # Act
    records, offset = _connector().read_table("profiles", {}, {})

    # Assert: no new offset, so the read ends without a second request.
    assert not list(records)
    assert offset == {}


# --------------------------------------------------------------------------- #
# Short reads raise; a window includes its start
# --------------------------------------------------------------------------- #


def _paginate(monkeypatch, pages: list) -> list:
    monkeypatch.setattr(kutils, "api_get", lambda *_a, **_k: pages.pop(0))
    return list(kutils.paginate_get(requests.Session(), URL, {}, "metrics"))


@pytest.mark.parametrize("body", [{}, {"data": None}, {"errors": [{"detail": "x"}]}])
def test_a_page_without_a_data_list_raises(monkeypatch, body):
    # Act / Assert: never read as an empty page that would clear a snapshot.
    with pytest.raises(RuntimeError, match="no data list for metrics"):
        _paginate(monkeypatch, [body])


def test_a_next_link_without_a_cursor_raises(monkeypatch):
    # Arrange
    pages = [{"data": [{"id": "a"}], "links": {"next": "https://a.klaviyo.com/api/metrics/?x=1"}}]

    # Act / Assert: the later pages would otherwise be skipped silently.
    with pytest.raises(RuntimeError, match="next link without a page\\[cursor\\]"):
        _paginate(monkeypatch, pages)


def test_an_empty_last_page_still_ends_normally(monkeypatch):
    # Act
    rows = _paginate(monkeypatch, [{"data": [], "links": {"next": None}}])

    # Assert
    assert rows == []


def test_an_event_exactly_at_a_window_start_is_read(monkeypatch):
    # Arrange
    recs = [_record("at_start", "datetime", "2026-05-02T00:00:00+00:00")]
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, "datetime"))
    window = {"start": "2026-05-02T00:00:00Z", "end": "2026-05-03T00:00:00Z"}

    # Act
    rows = list(_connector().read_partition("events", window, {}))

    # Assert: windows are [start, end).
    assert [r["id"] for r in rows] == ["at_start"]


# --------------------------------------------------------------------------- #
# Code review: unsupported revisions, the first events window start
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("revision", ["2026-10-15", "2026-10-15.pre", "2027-01-15"])
@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.read_table("campaigns", {}, {}),
        lambda c: c.latest_offset("campaigns", {}, {}),
        lambda c: c.get_partitions("campaigns", {}, {}, {"cursor": INIT_TS}),
        lambda c: c.read_partition(
            "campaigns", {"channel": "email", "since": INIT_TS, "until": INIT_TS}, {}
        ),
    ],
)
def test_an_omnichannel_revision_is_rejected_on_every_campaigns_path(monkeypatch, revision, call):
    # Arrange
    monkeypatch.setattr(kmod, "paginate_get", FakePages([], "updated_at"))
    connector = kmod.KlaviyoLakeflowConnect({"api_key": "pk_test", "api_revision": revision})

    # Act / Assert: a clear error, not an opaque 400 from the channel filter.
    with pytest.raises(ValueError, match="omnichannel"):
        call(connector)


def test_an_omnichannel_revision_still_reads_the_other_tables(monkeypatch):
    # Arrange
    recs = [_record("p1", "updated", _stamp(1))]
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, "updated"))
    connector = kmod.KlaviyoLakeflowConnect({"api_key": "pk_test", "api_revision": "2026-10-15"})
    connector._init_ts = INIT_TS  # pylint: disable=protected-access

    # Act
    records, _ = connector.read_table("profiles", {}, {})

    # Assert
    assert [r["id"] for r in records] == ["p1"]


def test_the_first_events_window_starts_on_a_whole_second(monkeypatch):
    # Arrange: the oldest event has fractional seconds and an offset.
    oldest = _record("first", "datetime", "2026-05-01T10:11:12.345+00:00")
    monkeypatch.setattr(kmod, "paginate_get", FakePages([oldest], "datetime"))

    # Act
    parts = _connector().get_partitions("events", {})

    # Assert: the same form as every other boundary, and the event is still read.
    assert parts[0]["start"] == "2026-05-01T10:11:12Z"
    rows = list(_connector().read_partition("events", parts[0], {}))
    assert [r["id"] for r in rows] == ["first"]


# --------------------------------------------------------------------------- #
# Fresh review: campaigns lookback, batch window cap, campaigns first start
# --------------------------------------------------------------------------- #


def test_campaigns_rereads_the_lookback_after_reaching_the_init_time(monkeypatch):
    # Arrange: a campaign stamped 60 s before the saved (drained) cursor,
    # that the API only showed after that read.
    late = _campaign("late", "2026-05-19T23:59:00+00:00", "email")
    monkeypatch.setattr(kmod, "paginate_get", FakePages([late], "updated_at"))
    connector = _connector()
    connector._init_ts = "2026-05-21T00:00:00Z"  # pylint: disable=protected-access
    saved = {"cursor": INIT_TS, "drained": True}

    # Act
    records, offset = connector.read_table("campaigns", saved, {})
    parts = connector.get_partitions("campaigns", {}, saved, offset)

    # Assert: both paths start 300 s before the cursor and read it again.
    assert [r["id"] for r in records] == ["late"]
    assert parts[0]["since"] == "2026-05-19T23:55:00Z"
    assert offset == {"cursor": "2026-05-21T00:00:00Z", "drained": True}


def test_campaigns_lookback_can_be_turned_off_and_offsets_converge(monkeypatch):
    # Arrange
    late = _campaign("late", "2026-05-19T23:59:00+00:00", "email")
    monkeypatch.setattr(kmod, "paginate_get", FakePages([late], "updated_at"))
    saved = {"cursor": INIT_TS, "drained": True}

    # Act: same instance (init time == cursor), then a newer one with lookback 0.
    same = _connector().latest_offset("campaigns", {}, saved)
    newer = _connector()
    newer._init_ts = "2026-05-21T00:00:00Z"  # pylint: disable=protected-access
    records, _ = newer.read_table("campaigns", saved, {"lookback_seconds": "0"})

    # Assert: no progress at the init time; no re-read with lookback 0.
    assert same == saved
    assert not list(records)


def test_campaigns_lookback_of_a_whole_window_is_rejected():
    # Act / Assert
    with pytest.raises(ValueError, match="lookback_seconds"):
        _connector().latest_offset("campaigns", {"lookback_seconds": str(30 * 86400)}, {})


def test_a_batch_events_read_with_too_many_windows_raises(monkeypatch):
    # Arrange: one-minute windows over five years.
    monkeypatch.setattr(kmod, "paginate_get", FakePages([], "datetime"))
    options = {"window_seconds": "60", "start_timestamp": "2021-05-20T00:00:00Z"}

    # Act / Assert: raised before any windows are built.
    with pytest.raises(ValueError, match="window_seconds"):
        _connector().get_partitions("events", options)


def test_a_streaming_events_batch_is_not_affected_by_the_batch_window_cap(monkeypatch):
    # Arrange
    monkeypatch.setattr(kmod, "paginate_get", FakePages([], "datetime"))
    options = {"window_seconds": "60", "start_timestamp": "2021-05-20T00:00:00Z"}
    connector = _connector()

    # Act
    end = connector.latest_offset("events", options, {})
    parts = connector.get_partitions("events", options, {}, end)

    # Assert: streaming stays bounded by the 500-window limit.
    assert len(parts) == EVENTS_MAX_WINDOWS_PER_BATCH


def test_the_first_campaigns_window_starts_on_a_whole_second(monkeypatch):
    # Arrange
    oldest = _campaign("first", "2026-05-01T10:11:12.345+00:00", "email")
    monkeypatch.setattr(kmod, "paginate_get", FakePages([oldest], "updated_at"))
    connector = _connector()

    # Act
    parts = connector.get_partitions("campaigns", {}, {}, {"cursor": INIT_TS})
    rows = [r for p in parts for r in connector.read_partition("campaigns", p, {})]

    # Assert
    assert parts[0]["since"] == "2026-05-01T10:11:12Z"
    assert [r["id"] for r in rows] == ["first"]


# --------------------------------------------------------------------------- #
# Cursor-walk lookback; empty events account; batch window cap on read_table
# --------------------------------------------------------------------------- #

CURSOR_WALK = ["profiles", "lists", "flows", "segments", "templates"]
LATER_INIT_TS = "2026-05-21T00:00:00Z"


def _later_connector():
    connector = _connector()
    connector._init_ts = LATER_INIT_TS  # pylint: disable=protected-access
    return connector


@pytest.mark.parametrize("table", CURSOR_WALK)
def test_cursor_walk_rereads_the_lookback_after_a_drained_read(monkeypatch, table):
    # Arrange: the first run drains up to ``_stamp(10)``.  Then a row stamped
    # four minutes earlier becomes visible (inside the 300 s default), and
    # one stamped six minutes earlier (outside it).
    recs = [_record("a", "updated", _stamp(5)), _record("b", "updated", _stamp(10))]
    pages = FakePages(recs, "updated")
    monkeypatch.setattr(kmod, "paginate_get", pages)
    _, offset = _drain(_connector(), table, {})
    assert offset["drained"] is True
    pages.records = sorted(
        recs + [_record("late", "updated", _stamp(6)), _record("old", "updated", _stamp(4))],
        key=lambda r: r["attributes"]["updated"],
    )

    # Act: the next run (a new instance, later init time).
    rows, _ = _drain(_later_connector(), table, {}, offset)

    # Assert: the late row inside the lookback is read, and so is ``a``,
    # exactly 300 s before the cursor (pins the default); re-read rows
    # merge on id.
    ids = {r["id"] for r in rows}
    assert "late" in ids
    assert "a" in ids
    assert "old" not in ids


@pytest.mark.parametrize("table", CURSOR_WALK)
def test_cursor_walk_lookback_zero_reads_only_after_the_cursor(monkeypatch, table):
    # Arrange
    recs = [_record("a", "updated", _stamp(5)), _record("b", "updated", _stamp(10))]
    pages = FakePages(recs, "updated")
    monkeypatch.setattr(kmod, "paginate_get", pages)
    options = {"lookback_seconds": "0"}
    _, offset = _drain(_connector(), table, options)
    pages.records = sorted(
        recs + [_record("late", "updated", _stamp(9))],
        key=lambda r: r["attributes"]["updated"],
    )

    # Act
    rows, _ = _drain(_later_connector(), table, options, offset)

    # Assert: no lookback, and the rows already read are not repeated.
    assert not rows


def test_cursor_walk_drained_offset_on_the_same_instance_does_not_move(monkeypatch):
    # Arrange
    pages = FakePages([_record("a", "updated", _stamp(5))], "updated")
    monkeypatch.setattr(kmod, "paginate_get", pages)
    connector = _connector()
    _, offset = connector.read_table("profiles", {}, {})
    calls = len(pages.calls)

    # Act
    records, again = connector.read_table("profiles", offset, {})

    # Assert: converges with no rows and no request, so AvailableNow ends.
    assert not list(records)
    assert again == offset
    assert len(pages.calls) == calls


def test_cursor_walk_lookback_is_skipped_while_a_backfill_is_capped(monkeypatch):
    # Arrange: five rows a minute apart, read one per batch.
    recs = [_record(f"p{i}", "updated", _stamp(i)) for i in range(5)]
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, "updated"))

    # Act: each capped batch on a new instance (as a streaming trigger would).
    rows, offset = [], {}
    for _ in range(10):
        records, offset = _later_connector().read_table(
            "profiles", offset, {"max_records_per_batch": "1"}
        )
        rows.extend(records)
        if offset.get("drained"):
            break

    # Assert: no row repeats during the capped backfill.
    ids = [r["id"] for r in rows]
    assert ids == [f"p{i}" for i in range(5)]


def test_cursor_walk_lookback_of_seven_days_is_allowed(monkeypatch):
    # Arrange
    monkeypatch.setattr(kmod, "paginate_get", FakePages([], "updated"))

    # Act / Assert: the bound itself is accepted.
    _connector().read_table("profiles", {}, {"lookback_seconds": str(7 * 86400)})


def test_an_empty_lookback_read_keeps_the_saved_position(monkeypatch):
    # Arrange: drain two rows, then the source shows nothing at all.
    recs = [_record("a", "updated", _stamp(5)), _record("b", "updated", _stamp(10))]
    pages = FakePages(recs, "updated")
    monkeypatch.setattr(kmod, "paginate_get", pages)
    _, saved = _drain(_connector(), "profiles", {})
    pages.records = []

    # Act: the next run reads the lookback and finds no rows.
    records, offset = _later_connector().read_table("profiles", saved, {})

    # Assert: the cursor and the ids at it are the saved ones, never the
    # lookback start (which would move the offset back on every run), and
    # ``until`` is this run's init time, so the same run converges.
    assert not list(records)
    assert offset["cursor"] == saved["cursor"]
    assert offset["seen_ids"] == saved["seen_ids"]
    assert offset["until"] == LATER_INIT_TS
    assert offset["drained"] is True


def test_a_lookback_with_more_rows_than_the_batch_limit_reads_every_id(monkeypatch):
    # Arrange: five drained rows a minute apart, then a late row inside
    # the 300 s lookback.  The lookback window then holds six rows, more
    # than the batch limit of 1.
    recs = [_record(f"p{i}", "updated", _stamp(i)) for i in range(5)]
    pages = FakePages(recs, "updated")
    monkeypatch.setattr(kmod, "paginate_get", pages)
    _, offset = _drain(_connector(), "profiles", {})
    assert offset["drained"] is True
    pages.records = sorted(
        recs + [_record("late", "updated", _stamp(3, 500_000))],
        key=lambda r: r["attributes"]["updated"],
    )

    # Act: one row per batch, each on a new instance of the next run.
    rows, converged = [], False
    for _ in range(20):
        records, nxt = _later_connector().read_table(
            "profiles", offset, {"max_records_per_batch": "1"}
        )
        rows.extend(records)
        if nxt == offset:
            converged = True
            break
        offset = nxt

    # Assert: every id is read (repeats merge on id), and the offset converges.
    assert converged
    assert {r["id"] for r in rows} == {f"p{i}" for i in range(5)} | {"late"}


def test_events_latest_offset_and_read_table_agree_on_an_empty_account(monkeypatch):
    # Arrange: no events and no ``start_timestamp``.
    monkeypatch.setattr(kmod, "paginate_get", FakePages([], "datetime"))
    connector = _connector()

    # Act
    latest = connector.latest_offset("events", {}, {})
    records, offset = connector.read_table("events", {}, {})

    # Assert: both leave the offset where it was, so the next run looks again.
    assert not list(records)
    assert latest == offset == {}


def test_the_batch_window_cap_also_stops_the_read_table_fallback(monkeypatch):
    # Arrange: ``get_partitions`` raised, so the batch reader falls back to
    # ``read_whole_table``; it must fail at once too, not read 2.6M windows.
    from databricks.labs.community_connector.sparkpds.lakeflow_datasource import (
        read_whole_table,
    )

    pages = FakePages([], "datetime")
    monkeypatch.setattr(kmod, "paginate_get", pages)
    options = {"window_seconds": "60", "start_timestamp": "2021-05-20T00:00:00Z"}

    # Act / Assert
    with pytest.raises(ValueError, match="window_seconds"):
        list(read_whole_table(_connector(), "events", options))
    assert not pages.calls


def test_a_lookback_read_never_moves_the_cursor_behind_the_saved_one(monkeypatch):
    # Arrange: the first run drains to ``b`` at T = ``_stamp(10)``.  Before
    # the next run ``b`` is updated past that run's init time, so the
    # lookback re-read finds only rows before T (the last at T - 120 s).
    recs = [_record("a", "updated", _stamp(5)), _record("b", "updated", _stamp(10))]
    pages = FakePages(recs, "updated")
    monkeypatch.setattr(kmod, "paginate_get", pages)
    _, offset = _drain(_connector(), "profiles", {})
    assert offset["cursor"] == _stamp(10)
    pages.records = [_record("a", "updated", _stamp(5)), _record("late", "updated", _stamp(8))]

    # Act
    rows, end = _connector_at(LATER_INIT_TS).read_table("profiles", offset, {})

    # Assert: the re-read rows are emitted, but the cursor stays at T.
    assert {r["id"] for r in rows} == {"a", "late"}
    assert end["cursor"] == _stamp(10)
    assert end["seen_ids"] == ["b"]


def test_a_lookback_read_ending_at_the_saved_cursor_keeps_its_seen_ids(monkeypatch):
    # Arrange: ``b`` and ``c`` share T; ``c`` is gone by the next run.
    recs = [_record(r, "updated", _stamp(10)) for r in ("b", "c")]
    pages = FakePages(recs, "updated")
    monkeypatch.setattr(kmod, "paginate_get", pages)
    _, offset = _drain(_connector(), "profiles", {})
    pages.records = [_record("b", "updated", _stamp(10))]

    # Act
    _, end = _connector_at(LATER_INIT_TS).read_table("profiles", offset, {})

    # Assert
    assert end["cursor"] == _stamp(10)
    assert end["seen_ids"] == ["b", "c"]


def _connector_at(init_ts):
    connector = _connector()
    connector._init_ts = init_ts  # pylint: disable=protected-access
    return connector


@pytest.mark.parametrize("table", ["campaigns", "metrics"])
def test_page_size_on_a_table_without_one_logs_a_warning(monkeypatch, caplog, table):
    # Arrange
    field = "updated_at" if table == "campaigns" else "updated"
    recs = [_record("c1", field, "2026-05-10T00:00:00+00:00")]
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, field))

    # Act
    with caplog.at_level(logging.WARNING, logger=kmod.__name__):
        _connector().read_table(table, {}, {"page_size": "50"})

    # Assert
    assert f"page_size has no effect on {table}" in caplog.text


@pytest.mark.parametrize("table", ["campaigns", "metrics"])
def test_a_bad_page_size_on_a_table_without_one_still_raises(monkeypatch, table):
    # Arrange
    field = "updated_at" if table == "campaigns" else "updated"
    recs = [_record("c1", field, "2026-05-10T00:00:00+00:00")]
    monkeypatch.setattr(kmod, "paginate_get", FakePages(recs, field))

    # Act / Assert
    with pytest.raises(ValueError, match="page_size"):
        _connector().read_table(table, {}, {"page_size": "abc"})


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("bmV4dDo6+aWQ", "bmV4dDo6+aWQ"), ("bmV4dDo6%2BaWQ", "bmV4dDo6+aWQ"), ("a%3Db", "a=b")],
)
def test_the_next_cursor_keeps_a_plus_sign(raw, expected):
    # Arrange
    body = {"links": {"next": f"https://a.klaviyo.com/api/profiles/?page%5Bcursor%5D={raw}&x=1"}}

    # Act / Assert
    assert kutils.extract_next_cursor(body) == expected


def test_a_200_that_is_not_json_raises_naming_the_table_and_revision(monkeypatch):
    # Arrange
    response = requests.Response()
    response.status_code = 200
    response._content = b"<html>maintenance</html>"  # pylint: disable=protected-access
    monkeypatch.setattr(kutils, "request_with_retry", lambda *a, **k: response)
    session = requests.Session()
    session.headers["revision"] = "2026-07-15"

    # Act / Assert
    with pytest.raises(RuntimeError, match=r"profiles.*2026-07-15"):
        kutils.api_get(session, "https://a.klaviyo.com/api/profiles/", {}, "profiles")
