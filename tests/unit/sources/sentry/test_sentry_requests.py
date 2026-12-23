"""Focused tests asserting the requests the Sentry connector sends."""

from unittest import mock

from datetime import datetime, timezone

import pytest
import requests

from databricks.labs.community_connector.sources.sentry import sentry as sentry_mod
from databricks.labs.community_connector.sources.sentry.sentry import SentryLakeflowConnect

OPTS = {"auth_token": "fake", "organization": "org1"}


class FakeGet:
    """Records url and params of every call; replays queued responses."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def __call__(self, url, headers=None, params=None, timeout=None):
        self.calls.append((url, dict(params or {})))
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def resp(body, status=200, next_cursor=None, headers=None):
    r = requests.Response()
    r.status_code = status
    r._content = (body if isinstance(body, bytes) else __import__("json").dumps(body).encode())
    r.headers.update(headers or {})
    if next_cursor:
        r.headers["Link"] = f'<http://x/?cursor={next_cursor}>; rel="next"; results="true"; cursor="{next_cursor}"'
    return r


def run(connector, responses, table, offset=None, table_options=None):
    fake = FakeGet(responses)
    with mock.patch.object(sentry_mod.requests, "get", fake), mock.patch.object(
        sentry_mod.time, "sleep"
    ):
        records, end = connector.read_table(table, offset or {}, table_options or {})
        return list(records), end, fake


def test_snapshot_params_and_pagination():
    c = SentryLakeflowConnect(OPTS)
    recs, end, fake = run(c, [resp([{"id": "1"}], next_cursor="c2"), resp([{"id": "2"}])], "teams")
    assert [r["id"] for r in recs] == ["1", "2"] and end == {}
    assert fake.calls[0][0].endswith("/organizations/org1/teams/")
    assert fake.calls[0][1] == {"per_page": 100, "detailed": "0"}
    assert fake.calls[1][1]["cursor"] == "c2"


def test_members_sends_no_page_size():
    c = SentryLakeflowConnect(OPTS)
    _, _, fake = run(c, [resp([])], "organization_members")
    assert fake.calls[0][1] == {}


def test_issues_params_with_cursor_and_project_option():
    c = SentryLakeflowConnect({**OPTS, "projects": "a, b"})
    cursor = "2024-01-01T00:00:00.000000Z"
    recs, end, fake = run(
        c,
        [resp([{"id": "1", "lastSeen": "2024-02-01T00:00:00Z"}]), resp([{"id": "2", "lastSeen": "2024-03-01T00:00:00Z"}])],
        "issues",
        offset={"cursor": cursor},
    )
    assert [u.split("/")[-3] for u, _ in fake.calls] == ["a", "b"]
    assert fake.calls[0][1] == {
        "query": "lastSeen:>2023-12-31T23:59:00.000000Z", "sort": "date", "limit": 100, "collapse": "stats",
    }
    assert end == {"cursor": "2024-03-01T00:00:00Z", "seq": 1} and len(recs) == 2


def test_issues_discovers_projects_and_uses_start_timestamp():
    c = SentryLakeflowConnect(OPTS)
    recs, _, fake = run(
        c,
        [resp([{"slug": "p1"}]), resp([{"id": "1", "lastSeen": "2024-02-01T00:00:00Z"}])],
        "issues",
        table_options={"start_timestamp": "2024-01-01T00:00:00Z"},
    )
    assert fake.calls[0][0].endswith("/organizations/org1/projects/")
    assert fake.calls[1][1]["query"] == "lastSeen:>2023-12-31T23:59:00.000000Z"
    assert len(recs) == 1


def test_issues_no_cursor_sends_empty_query():
    c = SentryLakeflowConnect({**OPTS, "projects": "a"})
    _, end, fake = run(c, [resp([])], "issues")
    assert fake.calls[0][1]["query"] == "" and end == {}


def test_releases_params_first_and_incremental():
    c = SentryLakeflowConnect({**OPTS, "projects": "7,8"})
    _, _, fake = run(c, [resp([])], "releases")
    assert fake.calls[0][1] == {"per_page": 100, "sort": "date", "project": ["7", "8"]}

    recs, end, fake = run(
        c,
        [resp([{"id": "1", "dateCreated": "2024-01-01T00:00:00Z"},
               {"id": "2", "dateCreated": "2024-01-05T00:00:00Z"}])],
        "releases",
        offset={"cursor": "2024-01-01T00:00:00Z"},
    )
    params = fake.calls[0][1]
    assert params["start"] == "2024-01-01T00:00:00.000000Z" and "end" in params
    assert [r["id"] for r in recs] == ["2"]  # inclusive boundary row dropped
    assert end == {"cursor": "2024-01-05T00:00:00Z"}


def test_cursor_at_or_after_init_time_short_circuits():
    c = SentryLakeflowConnect(OPTS)
    offset = {"cursor": "2999-01-01T00:00:00Z"}
    for table in ("issues", "releases"):
        recs, end, fake = run(c, [], table, offset=offset)
        assert recs == [] and end == offset and fake.calls == []


def test_invalid_start_timestamp_raises():
    c = SentryLakeflowConnect(OPTS)
    with pytest.raises(ValueError, match="Invalid timestamp"):
        run(c, [], "releases", table_options={"start_timestamp": "nope"})


def test_retry_on_429_then_success_uses_retry_after():
    c = SentryLakeflowConnect(OPTS)
    fake = FakeGet([resp(b"slow", 429, headers={"Retry-After": "3"}), resp([{"id": "1"}])])
    with mock.patch.object(sentry_mod.requests, "get", fake), mock.patch.object(
        sentry_mod.time, "sleep"
    ) as sleep:
        records, _ = c.read_table("projects", {}, {})
        assert [r["id"] for r in records] == ["1"]
    sleep.assert_called_once_with(3.0)
    assert len(fake.calls) == 2


def test_retry_on_connection_error_then_exhaustion():
    c = SentryLakeflowConnect(OPTS)
    fake = FakeGet([requests.ConnectionError("boom")] * (sentry_mod._MAX_RETRIES + 1))
    with mock.patch.object(sentry_mod.requests, "get", fake), mock.patch.object(
        sentry_mod.time, "sleep"
    ):
        with pytest.raises(RuntimeError, match="failed"):
            c.read_table("projects", {}, {})
    assert len(fake.calls) == sentry_mod._MAX_RETRIES + 1


def test_5xx_exhaustion_and_4xx_no_retry():
    c = SentryLakeflowConnect(OPTS)
    fake = FakeGet([resp(b"no", 500)] * (sentry_mod._MAX_RETRIES + 1))
    with mock.patch.object(sentry_mod.requests, "get", fake), mock.patch.object(
        sentry_mod.time, "sleep"
    ):
        with pytest.raises(RuntimeError, match="after retries"):
            c.read_table("projects", {}, {})
    fake = FakeGet([resp(b"forbidden", 403)])
    with mock.patch.object(sentry_mod.requests, "get", fake):
        with pytest.raises(RuntimeError, match="403"):
            c.read_table("projects", {}, {})
    assert len(fake.calls) == 1


def test_missing_options_and_unknown_table():
    with pytest.raises(ValueError):
        SentryLakeflowConnect({"organization": "o"})
    with pytest.raises(ValueError):
        SentryLakeflowConnect({"auth_token": "t"})
    with pytest.raises(ValueError, match="Unsupported"):
        SentryLakeflowConnect(OPTS).read_table("nope", {}, {})


def _issue(i, last_seen):
    return {"id": str(i), "lastSeen": last_seen}


def test_max_records_cuts_only_where_cursor_changes_and_resumes():
    c = SentryLakeflowConnect({**OPTS, "projects": "p"})
    rows = [  # newest first, as Sentry returns them; ids 2 and 3 share a cursor value
        _issue(4, "2024-01-03T00:00:00Z"),
        _issue(3, "2024-01-02T00:00:00+00:00"),
        _issue(2, "2024-01-02T00:00:00Z"),
        _issue(1, "2024-01-01T00:00:00Z"),
    ]
    recs, end, fake = run(c, [resp(rows)], "issues", table_options={"max_records_per_batch": "2"})
    assert [r["id"] for r in recs] == ["1", "3", "2"]
    assert end == {"cursor": recs[-1]["lastSeen"]}
    assert "max_records_per_batch" not in fake.calls[0][1]

    recs, end, fake = run(
        c, [resp([rows[0]])], "issues", offset=end, table_options={"max_records_per_batch": "2"}
    )
    assert [r["id"] for r in recs] == ["4"] and end == {"cursor": "2024-01-03T00:00:00Z"}
    assert fake.calls[0][1]["query"].startswith("lastSeen:>2024-01-02T00:00:00")


def test_max_records_larger_than_rows_returns_everything():
    c = SentryLakeflowConnect({**OPTS, "projects": "p"})
    rows = [_issue(2, "2024-01-02T00:00:00Z"), _issue(1, "2024-01-01T00:00:00Z")]
    recs, end, _ = run(c, [resp(rows)], "issues", table_options={"max_records_per_batch": "10"})
    assert len(recs) == 2 and end == {"cursor": "2024-01-02T00:00:00Z"}


@pytest.mark.parametrize("value", ["abc", "0"])
def test_invalid_max_records_raises(value):
    c = SentryLakeflowConnect({**OPTS, "projects": "p"})
    with pytest.raises(ValueError):
        run(c, [resp([_issue(1, "2024-01-01T00:00:00Z")])], "issues",
            table_options={"max_records_per_batch": value})


def test_lookback_applies_once_per_connector_then_strict_cursor():
    c = SentryLakeflowConnect({**OPTS, "projects": "a"})
    offset = {"cursor": "2024-01-01T00:00:00Z"}
    _, _, fake = run(c, [resp([])], "issues", offset=offset)
    assert fake.calls[0][1]["query"] == "lastSeen:>2023-12-31T23:59:00.000000Z"
    _, _, fake = run(c, [resp([])], "issues", offset=offset)
    assert fake.calls[0][1]["query"] == "lastSeen:>2024-01-01T00:00:00.000000Z"


def test_lookback_batch_changes_offset_so_late_rows_are_kept_then_run_ends():
    c = SentryLakeflowConnect({**OPTS, "projects": "a"})
    start = {"cursor": "2024-01-01T00:00:00Z"}
    rows = [{"id": "9", "lastSeen": "2024-01-01T00:00:00Z"}, {"id": "8", "lastSeen": "2023-12-31T23:59:30Z"}]
    recs, end, _ = run(c, [resp(rows)], "issues", offset=start)
    assert sorted(r["id"] for r in recs) == ["8", "9"]
    assert end == {"cursor": "2024-01-01T00:00:00Z", "seq": 1} and end != start

    recs, end2, fake = run(c, [resp([])], "issues", offset=end)
    assert recs == [] and end2 == end
    assert fake.calls[0][1]["query"] == "lastSeen:>2024-01-01T00:00:00.000000Z"

    c2 = SentryLakeflowConnect({**OPTS, "projects": "a"})  # next run: seq keeps increasing
    _, end3, _ = run(c2, [resp(rows[:1])], "issues", offset=end)
    assert end3 == {"cursor": "2024-01-01T00:00:00Z", "seq": 2}


def _windowed(projects="a"):
    c = SentryLakeflowConnect({**OPTS, "projects": projects})
    c._init_ts = datetime(2024, 1, 3, tzinfo=timezone.utc)
    return c


def test_capped_issues_read_is_windowed_and_skips_empty_windows():
    c = _windowed()
    opts = {"max_records_per_batch": "5", "window_seconds": "86400"}
    recs, end, fake = run(
        c,
        [resp([]), resp([{"id": "1", "lastSeen": "2024-01-02T10:00:00Z"}])],
        "issues",
        offset={"cursor": "2024-01-01T00:00:00Z"},
        table_options=opts,
    )
    assert [call[1]["query"] for call in fake.calls] == [
        "lastSeen:>2023-12-31T23:59:00.000000Z lastSeen:<=2024-01-01T23:59:00.000000Z",
        "lastSeen:>2024-01-01T23:59:00.000000Z lastSeen:<=2024-01-02T23:59:00.000000Z",
    ]
    assert len(recs) == 1 and end == {"cursor": "2024-01-02T10:00:00Z"}


def test_capped_read_advances_offset_over_empty_windows_and_ends_unbounded():
    c = _windowed()
    c._init_ts = datetime(2024, 1, 2, 12, tzinfo=timezone.utc)
    recs, end, fake = run(
        c,
        [resp([]), resp([])],
        "issues",
        offset={"cursor": "2024-01-01T00:00:00Z"},
        table_options={"max_records_per_batch": "5", "window_seconds": "86400"},
    )
    assert recs == [] and end == {"cursor": "2024-01-01T23:59:00.000000Z"}
    assert "<=" in fake.calls[0][1]["query"] and "<=" not in fake.calls[1][1]["query"]


def test_capped_releases_window_params():
    c = _windowed("7")
    recs, end, fake = run(
        c,
        [resp([{"id": 1, "dateCreated": "2024-01-01T05:00:00Z"}])],
        "releases",
        offset={"cursor": "2024-01-01T00:00:00Z"},
        table_options={"max_records_per_batch": "5", "window_seconds": "86400"},
    )
    params = fake.calls[0][1]
    assert params["start"] == "2024-01-01T00:00:00.000000Z"
    assert params["end"] == "2024-01-02T00:00:00.000000Z"
    assert len(recs) == 1 and end == {"cursor": "2024-01-01T05:00:00Z"}


@pytest.mark.parametrize("value", ["abc", "0"])
def test_invalid_window_seconds_raises(value):
    c = _windowed()
    with pytest.raises(ValueError):
        run(c, [], "issues", offset={"cursor": "2024-01-01T00:00:00Z"},
            table_options={"max_records_per_batch": "5", "window_seconds": value})


def test_releases_project_slugs_are_resolved_to_ids():
    c = SentryLakeflowConnect({**OPTS, "projects": "alpha,12"})
    _, _, fake = run(c, [resp([{"slug": "alpha", "id": "5"}]), resp([])], "releases")
    assert fake.calls[0][0].endswith("/organizations/org1/projects/")
    assert fake.calls[1][1]["project"] == ["5", "12"]


def test_releases_unknown_project_slug_raises():
    c = SentryLakeflowConnect({**OPTS, "projects": "nope"})
    with pytest.raises(ValueError):
        run(c, [resp([{"slug": "alpha", "id": "5"}])], "releases")


@pytest.mark.parametrize("host", ["https://de.sentry.io/", "sentry.io/evil", "a@evil.com", "x.io?y=1"])
def test_invalid_hostname_rejected(host):
    with pytest.raises(ValueError):
        SentryLakeflowConnect({**OPTS, "hostname": host})


def test_hostname_with_port_accepted():
    c = SentryLakeflowConnect({**OPTS, "hostname": "sentry.internal:9000"})
    _, _, fake = run(c, [resp([])], "teams")
    assert fake.calls[0][0].startswith("https://sentry.internal:9000/api/0/")
