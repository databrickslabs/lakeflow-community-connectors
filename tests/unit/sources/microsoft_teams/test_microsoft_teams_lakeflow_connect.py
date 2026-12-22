import pytest

from databricks.labs.community_connector.sources.microsoft_teams import microsoft_teams as teams_module
from databricks.labs.community_connector.sources.microsoft_teams.microsoft_teams import MicrosoftTeamsLakeflowConnect
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestMicrosoftTeamsConnector(LakeflowConnectTests):
    connector_class = MicrosoftTeamsLakeflowConnect
    simulator_source = "microsoft_teams"
    # Known: `messages` returns records without advancing the offset, which would
    # abort a managed incremental pipeline (SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE).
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
        assert offset != start

    @pytest.mark.parametrize("reader", ["_read_messages_legacy", "_read_message_replies_legacy"])
    def test_first_read_without_an_offset_keeps_its_records(self, monkeypatch, reader):
        batch, _ = self._read(monkeypatch, reader, {}, [{"id": "m1"}], self.CURSOR)
        assert batch == [{"id": "m1"}]
