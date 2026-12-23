import pytest

from databricks.labs.community_connector.sources.microsoft_teams import microsoft_teams as teams_module
from databricks.labs.community_connector.sources.microsoft_teams.microsoft_teams import MicrosoftTeamsLakeflowConnect
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestMicrosoftTeamsConnector(LakeflowConnectTests):
    connector_class = MicrosoftTeamsLakeflowConnect
    simulator_source = "microsoft_teams"
    # Known: `messages` returns records without advancing the offset, which would
    # abort a managed incremental pipeline (SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE).
    # The simulator returns one fixed delta link for every channel and ignores the
    # link the connector saved, so reads 2 and 3 return the same records at the
    # same offset. Graph changes the link on every response, so this may come from
    # the fixture and not from the delta reader. Not confirmed against Graph.
    # Pending owner confirmation/fix; tracked in #307. Remove when fixed.
    # `message_replies` is no longer exempt: `_resolve_cdc_batch` fixed it.
    offset_advance_exempt_tables = frozenset({"messages"})
    replay_config = {
        "tenant_id": "00000000-0000-0000-0000-000000000000",
        "client_id": "00000000-0000-0000-0000-000000000000",
        "client_secret": "simulator-fake-secret",
    }


class TestResolveCdcBatch:
    """A legacy CDC read must not return records together with an unchanged offset."""

    CURSOR = "2026-07-24T07:59:48.941Z"

    def test_stalled_reread_returns_an_empty_batch_and_keeps_the_offset(self):
        offset = {"cursor": self.CURSOR}
        records, next_offset = MicrosoftTeamsLakeflowConnect._resolve_cdc_batch(
            ["m1"], offset, dict(offset),
        )
        assert list(records) == []
        assert next_offset == offset

    def test_dropping_records_logs_a_warning(self, caplog):
        offset = {"cursor": self.CURSOR}
        with caplog.at_level("WARNING", logger=teams_module.__name__):
            MicrosoftTeamsLakeflowConnect._resolve_cdc_batch(["m1", "m2"], offset, dict(offset))
        assert "2 record(s)" in caplog.text
        assert self.CURSOR in caplog.text

    def test_empty_stalled_read_does_not_warn(self, caplog):
        offset = {"cursor": self.CURSOR}
        with caplog.at_level("WARNING", logger=teams_module.__name__):
            MicrosoftTeamsLakeflowConnect._resolve_cdc_batch([], offset, dict(offset))
        assert caplog.text == ""

    def test_advancing_read_keeps_its_records(self):
        records, next_offset = MicrosoftTeamsLakeflowConnect._resolve_cdc_batch(
            ["m1", "m2"],
            {"cursor": "2026-07-01T00:00:00Z"},
            {"cursor": "2026-07-24T08:00:00Z"},
        )
        assert list(records) == ["m1", "m2"]
        assert next_offset == {"cursor": "2026-07-24T08:00:00Z"}

    def test_read_without_a_start_offset_is_never_emptied(self):
        records, _ = MicrosoftTeamsLakeflowConnect._resolve_cdc_batch(["m1"], {}, {})
        assert list(records) == ["m1"]

    def test_overlap_reread_through_compute_next_offset(self):
        connector = MicrosoftTeamsLakeflowConnect.__new__(MicrosoftTeamsLakeflowConnect)
        connector._init_time = "2099-01-01T00:00:00Z"
        start = {"cursor": self.CURSOR}
        next_offset = connector._compute_next_offset(self.CURSOR, self.CURSOR, start, ["m1"])
        records, final_offset = connector._resolve_cdc_batch(["m1"], start, next_offset)
        assert list(records) == []
        assert final_offset == start


class TestLegacyReadersStalledReread:
    """The real legacy readers, with the Graph fetches mocked, around a stalled re-read."""

    CURSOR = "2026-07-24T07:59:48.941Z"
    LATER = "2026-07-24T08:30:00.000Z"

    def _read(self, monkeypatch, reader, start_offset, records, max_modified):
        connector = MicrosoftTeamsLakeflowConnect.__new__(MicrosoftTeamsLakeflowConnect)
        connector._init_time = "2099-01-01T00:00:00Z"
        connector._client = object()
        monkeypatch.setattr(teams_module, "resolve_team_channel_pairs", lambda *a, **k: [("t", "c")])
        monkeypatch.setattr(teams_module, "_resolve_message_triples", lambda *a, **k: [("t", "c", "m")])

        def fetch(*args, **kwargs):
            return list(records), max_modified

        monkeypatch.setattr(connector, "_fetch_channel_messages", fetch)
        monkeypatch.setattr(connector, "_fetch_replies_for_message", fetch)
        read = getattr(connector, reader)
        batch, offset = read(start_offset, {})
        return list(batch), offset

    @pytest.mark.parametrize("reader", ["_read_messages_legacy", "_read_message_replies_legacy"])
    def test_reread_that_cannot_advance_returns_no_records(self, monkeypatch, reader):
        start = {"cursor": self.CURSOR}
        batch, offset = self._read(monkeypatch, reader, start, [{"id": "m1"}], self.CURSOR)
        assert batch == []
        assert offset == start

    @pytest.mark.parametrize("reader", ["_read_messages_legacy", "_read_message_replies_legacy"])
    def test_read_with_a_newer_record_keeps_its_records_and_advances(self, monkeypatch, reader):
        start = {"cursor": self.CURSOR}
        records = [{"id": "m1"}, {"id": "m2"}]
        batch, offset = self._read(monkeypatch, reader, start, records, self.LATER)
        assert batch == records
        assert offset == {"cursor": self.LATER}

    @pytest.mark.parametrize("reader", ["_read_messages_legacy", "_read_message_replies_legacy"])
    def test_first_read_without_an_offset_keeps_its_records(self, monkeypatch, reader):
        batch, offset = self._read(monkeypatch, reader, {}, [{"id": "m1"}], None)
        assert batch == [{"id": "m1"}]
        assert offset == {}


class TestEmptiedBatchWarning:
    """The start-time warning counts only records newer than the start time."""

    INIT = "2026-07-24T08:00:00Z"
    OVERLAP = "2026-07-24T07:59:00Z"
    NEWER = "2026-07-24T08:30:00Z"

    def _resolve(self, records, caplog):
        start = {"cursor": self.INIT}
        with caplog.at_level("WARNING", logger=teams_module.__name__):
            batch, offset = MicrosoftTeamsLakeflowConnect._resolve_cdc_batch(
                records, start, start, self.INIT,
            )
        assert list(batch) == []
        assert offset == start
        return caplog.text

    def test_counts_only_records_newer_than_the_start_time(self, caplog):
        records = [
            {"id": "a", "lastModifiedDateTime": self.OVERLAP},
            {"id": "b", "lastModifiedDateTime": self.NEWER},
        ]
        text = self._resolve(records, caplog)
        assert "found 1 record(s) newer than the connector's start time" in text

    def test_lookback_overlap_alone_uses_the_overlap_message(self, caplog):
        text = self._resolve([{"id": "a", "lastModifiedDateTime": self.OVERLAP}], caplog)
        assert "found 1 record(s) at or before the checkpoint cursor" in text
        assert "found 1 record(s) newer than" not in text


class TestSkippedScopesAreLogged:
    """A 403 or 404 skips a channel or thread, and each skip names its ids."""

    PARAMS = {"cursor": None, "top": 50, "max_pages": 1}

    @staticmethod
    def _connector(error):
        class Denied:
            base_url = "https://graph.test"

            def make_request(self, *args, **kwargs):
                raise RuntimeError(error)

        connector = MicrosoftTeamsLakeflowConnect.__new__(MicrosoftTeamsLakeflowConnect)
        connector._client = Denied()
        return connector

    def test_denied_channel_is_logged_with_its_ids(self, caplog):
        connector = self._connector("HTTP 403 Forbidden for url")
        with caplog.at_level("WARNING", logger=teams_module.__name__):
            records, _ = connector._fetch_channel_messages("t1", "c1", self.PARAMS)
        assert records == []
        assert "team t1 channel c1" in caplog.text

    def test_missing_thread_is_logged_with_its_ids(self, caplog):
        connector = self._connector("HTTP 404 Not Found for url")
        with caplog.at_level("WARNING", logger=teams_module.__name__):
            records, _ = connector._fetch_replies_for_message("t1", "c1", "m1", self.PARAMS)
        assert records == []
        assert "team t1 channel c1 message m1" in caplog.text


class _FakeGraphClient:
    """Stands in for the Graph client: serves one page of replies per call."""

    base_url = "https://graph.test/v1.0"

    def __init__(self, replies):
        self.replies = replies

    def make_request(self, url, params=None):
        return {"value": [dict(r) for r in self.replies]}


class TestMessageRepliesStalledRereadThroughTheClient:
    """The real reader, filter and offset clamp, with only the Graph client mocked.

    A reply older than the cursor but inside ``lookback_seconds`` is returned by
    the re-read, and does not move the cursor. The batch is returned empty and
    the offset is kept. The next read that has a newer reply returns the held-back
    reply too, so the delay does not lose it.
    """

    CURSOR = "2026-07-24T07:59:48.941Z"
    MINUS_60S = "2026-07-24T07:58:48.941Z"
    MINUS_600S = "2026-07-24T07:49:48.941Z"
    LATER = "2026-07-24T08:30:00.000Z"

    def _read(self, monkeypatch, start_offset, replies, init_time="2099-01-01T00:00:00Z"):
        connector = MicrosoftTeamsLakeflowConnect.__new__(MicrosoftTeamsLakeflowConnect)
        connector._init_time = init_time
        connector._client = _FakeGraphClient(replies)
        monkeypatch.setattr(teams_module, "resolve_team_channel_pairs", lambda *a, **k: [("t", "c")])
        monkeypatch.setattr(teams_module, "_resolve_message_triples", lambda *a, **k: [("t", "c", "m")])
        batch, offset = connector._read_message_replies_legacy(start_offset, {})
        return list(batch), offset

    def test_stalled_reread_is_empty_and_a_later_read_returns_the_held_back_reply(self, monkeypatch):
        start = {"cursor": self.CURSOR}
        old = [
            {"id": "r-60", "lastModifiedDateTime": self.MINUS_60S},
            {"id": "r-600", "lastModifiedDateTime": self.MINUS_600S},
        ]

        batch, offset = self._read(monkeypatch, start, old)
        assert batch == []
        assert offset == start

        newer = old + [{"id": "r-new", "lastModifiedDateTime": self.LATER}]
        batch, offset = self._read(monkeypatch, start, newer)
        assert sorted(r["id"] for r in batch) == ["r-60", "r-new"]
        assert offset == {"cursor": self.LATER}

    def test_init_time_cap_holds_the_batch_until_a_later_run(self, monkeypatch, caplog):
        cursor = "2026-07-24T08:00:00Z"
        reply = [{"id": "r-new", "lastModifiedDateTime": "2026-07-24T08:30:00Z"}]
        start = {"cursor": cursor}

        with caplog.at_level("WARNING", logger=teams_module.__name__):
            batch, offset = self._read(monkeypatch, start, reply, init_time=cursor)
        assert batch == []
        assert offset == start
        assert "start time" in caplog.text

        batch, offset = self._read(
            monkeypatch, start, reply, init_time="2026-07-24T09:00:00Z",
        )
        assert [r["id"] for r in batch] == ["r-new"]
        assert offset == {"cursor": "2026-07-24T08:30:00Z"}


class _Response:
    def __init__(self, status_code, headers=None, body=None):
        self.status_code = status_code
        self.headers = headers or {}
        self._body = body or {}
        self.text = ""

    def json(self):
        return self._body


class TestRetryAfterCap:
    """A throttled call waits for `Retry-After`, but never longer than the cap."""

    def _client(self, monkeypatch, responses, sleeps):
        from datetime import datetime, timedelta, timezone

        from databricks.labs.community_connector.sources.microsoft_teams import (
            microsoft_teams_utils as utils,
        )

        client = utils.MicrosoftGraphClient("tenant", "client", "secret")
        client._access_token = "token"
        client._token_expiry = datetime.now(timezone.utc) + timedelta(hours=1)
        replies = iter(responses)
        monkeypatch.setattr(utils.requests, "get", lambda *a, **k: next(replies))
        monkeypatch.setattr(utils.time, "sleep", sleeps.append)
        return client, utils

    def test_long_retry_after_is_capped(self, monkeypatch):
        sleeps = []
        client, utils = self._client(
            monkeypatch,
            [_Response(429, {"Retry-After": "86400"}), _Response(200, body={"value": []})],
            sleeps,
        )
        assert client.make_request("https://graph.test/x") == {"value": []}
        assert sleeps == [utils.MAX_RETRY_AFTER_SECONDS]

    def test_short_retry_after_is_honoured(self, monkeypatch):
        sleeps = []
        client, _ = self._client(
            monkeypatch,
            [_Response(429, {"Retry-After": "7"}), _Response(200, body={"value": []})],
            sleeps,
        )
        client.make_request("https://graph.test/x")
        assert sleeps == [7]

    def test_http_date_retry_after_uses_the_default(self, monkeypatch):
        sleeps = []
        client, _ = self._client(
            monkeypatch,
            [
                _Response(429, {"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}),
                _Response(200, body={"value": []}),
            ],
            sleeps,
        )
        client.make_request("https://graph.test/x")
        assert sleeps == [60]

    def test_negative_retry_after_does_not_sleep_a_negative_time(self, monkeypatch):
        sleeps = []
        client, _ = self._client(
            monkeypatch,
            [_Response(429, {"Retry-After": "-5"}), _Response(200, body={"value": []})],
            sleeps,
        )
        client.make_request("https://graph.test/x")
        assert sleeps == [0]
