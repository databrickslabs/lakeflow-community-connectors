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
