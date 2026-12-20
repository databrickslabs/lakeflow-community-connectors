"""Tests for the harness checks themselves (offset-advance, full-drain
completeness, termination, exemptions), run against small fake connectors.

They live under ``example/`` because CI's test-example job runs this directory
whenever ``test_suite.py`` changes, so an edit that disables a check fails here.
The harness methods are driven directly: no simulator, a temporary corpus dir.
"""

import json

import pytest

from tests.unit.sources import test_suite
from tests.unit.sources.test_suite import LakeflowConnectTests

ROWS = [{"id": "1", "v": "a"}, {"id": "2", "v": "b"}, {"id": "3", "v": "c"}]


class _Fake:
    """A one-table connector; subclasses override ``read_table``."""

    ingestion_type = "cdc"
    primary_keys = ["id"]

    def __init__(self, table="items"):
        self.table = table
        self.calls = 0

    def list_tables(self):
        return [self.table]

    def read_table_metadata(self, table, options):
        return {"primary_keys": self.primary_keys, "cursor_field": "n", "ingestion_type": self.ingestion_type}


class Good(_Fake):
    """Pages two rows at a time and converges: the control."""

    def read_table(self, table, start, options):
        self.calls += 1
        n = (start or {}).get("n", 0)
        if n >= len(ROWS):
            return iter([]), dict(start)
        return iter(ROWS[n:n + 2]), {"n": min(n + 2, len(ROWS))}


class NotAdvancing(_Fake):
    """Re-emits the boundary row at an unchanged offset (an inclusive cursor)."""

    def read_table(self, table, start, options):
        if not start:
            return iter(ROWS[:2]), {"n": 2}
        return iter(ROWS[1:2]), dict(start)


class Truncating(_Fake):
    """Returns the first page and stops, as if a continuation link were missing."""

    def read_table(self, table, start, options):
        if not start:
            return iter(ROWS[:2]), {"n": 2}
        return iter([]), dict(start)


class NoMatch(_Fake):
    """Returns rows whose keys are comparable but match nothing in the corpus."""

    def read_table(self, table, start, options):
        if not start:
            return iter([{"id": "x1", "v": "a"}, {"id": "x2", "v": "b"}, {"id": "x3", "v": "c"}]), {"n": 3}
        return iter([]), dict(start)


class Crashing(_Fake):
    def read_table(self, table, start, options):
        raise KeyError("boom")


class NeverConverges(_Fake):
    def read_table(self, table, start, options):
        n = (start or {}).get("n", 0)
        return iter([{"id": str(n), "v": "z"}]), {"n": n + 1}


class Empty(_Fake):
    def read_table(self, table, start, options):
        return iter([]), dict(start or {})


class SnapshotFirstPageOnly(_Fake):
    """A snapshot read from None returns only page one (production's path)."""

    ingestion_type = "snapshot"

    def read_table(self, table, start, options):
        if start is None:
            return iter(ROWS[:2]), None
        return iter(ROWS), None


class Restamping(_Fake):
    """Overwrites the ``parent`` part of the key with the parent it iterated."""

    primary_keys = ["id", "parent"]
    drop_last = False

    def read_table(self, table, start, options):
        if start:
            return iter([]), dict(start)
        rows = ROWS[:-1] if self.drop_last else ROWS
        return iter({**r, "parent": "iterated"} for r in rows), {"n": len(rows)}


class RestampingTruncated(Restamping):
    drop_last = True


class DerivedKey(_Fake):
    """The key is derived, so it isn't in the raw corpus: completeness can only
    compare distinct counts."""

    primary_keys = ["derived"]
    keep = 3

    def read_table(self, table, start, options):
        if start:
            return iter([]), dict(start)
        rows = ROWS[: self.keep]
        return iter({**r, "derived": f"d{r['id']}"} for r in rows), {"n": len(rows)}


class DerivedKeyTruncated(DerivedKey):
    keep = 2


class _Harness(LakeflowConnectTests):
    """Not collected (no Test prefix); configured per test."""

    read_termination_max_iterations = 10


@pytest.fixture
def harness(tmp_path, monkeypatch):
    monkeypatch.setattr(test_suite, "_resolve_env_mode_for_simulator", lambda _src: test_suite.MODE_SIMULATE)
    test_suite._OFFSET_ADVANCE_FROM_TERMINATION.clear()
    (tmp_path / "items.json").write_text(json.dumps(ROWS))

    def make(connector, **attrs):
        cls = type("_H", (_Harness,), {
            "_simulator_corpus_dir": classmethod(lambda c: tmp_path),
            **attrs,
        })
        h = cls()
        h.connector = connector
        h.table_configs = {}
        return h

    yield make
    test_suite._OFFSET_ADVANCE_FROM_TERMINATION.clear()


def _fails(test, match):
    with pytest.raises(pytest.fail.Exception, match=match):
        test()


# --------------------------------------------------------------- control


def test_correct_connector_passes_every_check(harness):
    h = harness(Good())
    h.test_read_terminates()
    h.test_read_offset_advances_with_records()
    h.test_read_drains_full_corpus()


# --------------------------------------------------------- offset advance


def test_non_advancing_offset_fails_and_names_the_exemption_attribute(harness):
    h = harness(NotAdvancing())
    _fails(h.test_read_offset_advances_with_records, r"did not advance the offset[\s\S]*offset_advance_exempt_tables")


def test_offset_advance_runs_outside_simulate_mode(harness, monkeypatch):
    monkeypatch.setattr(test_suite, "_resolve_env_mode_for_simulator", lambda _src: test_suite.MODE_LIVE)
    _fails(harness(NotAdvancing()).test_read_offset_advances_with_records, "did not advance")


def test_offset_advance_reuses_the_termination_drain(harness):
    # pytest runs each test method on a fresh instance of the same class.
    connector = Good()
    first = harness(connector)
    first.test_read_terminates()
    calls = connector.calls
    second = type(first)()
    second.connector, second.table_configs = connector, {}
    second.test_read_offset_advances_with_records()
    assert connector.calls == calls


def test_cached_termination_result_still_fails_a_non_advancing_connector(harness):
    # The offset check reads the result test_read_terminates cached for this
    # class; that cached result must carry the failure, not a pass.
    class CountingNotAdvancing(NotAdvancing):
        def read_table(self, table, start, options):
            self.calls += 1
            return super().read_table(table, start, options)

    connector = CountingNotAdvancing()
    first = harness(connector)
    first.test_read_terminates()
    assert connector.calls > 0
    calls = connector.calls
    second = type(first)()
    second.connector, second.table_configs = connector, {}
    _fails(second.test_read_offset_advances_with_records, "did not advance")
    assert connector.calls == calls  # answered from the cache


class MutatesStartInPlace(_Fake):
    """Advances by editing the start offset it was given and returning it.
    Spark serializes the start after read() returns, so it sees no advance."""

    def read_table(self, table, start, options):
        n = start.get("n", 0)
        if n >= len(ROWS):
            return iter([]), start
        start["n"] = n + 2
        return iter(ROWS[n:n + 2]), start


def test_in_place_edit_of_the_start_offset_is_caught(harness):
    _fails(harness(MutatesStartInPlace()).test_read_offset_advances_with_records,
           "did not advance")


def test_exempt_table_that_passes_live_is_not_reported(harness, monkeypatch):
    # A small live account may not have data at the exempted boundary.
    monkeypatch.setattr(test_suite, "_resolve_env_mode_for_simulator", lambda _src: test_suite.MODE_LIVE)
    harness(Good(), offset_advance_exempt_tables=frozenset({"items"})).test_read_offset_advances_with_records()


def test_drain_error_result_is_cached_for_the_offset_check(harness):
    """A drain that hits its cap still records what it saw, so the offset
    check doesn't read the table again (a live run would repeat every call)."""
    class Counting(NeverConverges):
        calls = 0

        def read_table(self, table, start, options):
            Counting.calls += 1
            return super().read_table(table, start, options)

    connector = Counting()
    first = harness(connector)
    _fails(first.test_read_terminates, "did not converge")
    calls = Counting.calls
    second = type(first)()
    second.connector, second.table_configs = connector, {}
    second.test_read_offset_advances_with_records()
    assert Counting.calls == calls


def test_exemption_covers_a_known_violation(harness):
    harness(NotAdvancing(), offset_advance_exempt_tables=frozenset({"items"})).test_read_offset_advances_with_records()


# ------------------------------------------------------------- exemptions


def test_exempt_table_that_now_passes_is_reported(harness):
    h = harness(Good(), offset_advance_exempt_tables=frozenset({"items"}))
    _fails(h.test_read_offset_advances_with_records, "now passes")


def test_unknown_exempt_name_is_reported(harness):
    h = harness(Good(), completeness_exempt_tables=frozenset({"nope"}))
    _fails(h.test_read_drains_full_corpus, r"doesn't run on: \['nope'\]")


class TwoTables(Good):
    """``other`` is a real table but has no corpus file, so completeness skips it."""

    def list_tables(self):
        return ["items", "other"]


def test_exempt_name_filtered_out_by_the_check_is_reported(harness):
    h = harness(TwoTables(), completeness_exempt_tables=frozenset({"other"}))
    _fails(h.test_read_drains_full_corpus, r"doesn't run on: \['other'\]")


def test_crash_is_reported_with_type_and_fix_and_never_exempted(harness):
    for exempt in (frozenset(), frozenset({"items"})):
        h = harness(Crashing(), offset_advance_exempt_tables=exempt)
        _fails(h.test_read_offset_advances_with_records, r"crashed: KeyError: 'boom'[\s\S]*Fix:")


# ------------------------------------------------------------ completeness


def test_truncated_drain_fails_completeness(harness):
    _fails(harness(Truncating()).test_read_drains_full_corpus, r"returned 2 of the 3 distinct keys")


def test_comparable_keys_with_no_overlap_fail(harness):
    _fails(harness(NoMatch()).test_read_drains_full_corpus, "none of them among the 3 keys")


def test_snapshot_is_read_once_from_none(harness):
    _fails(harness(SnapshotFirstPageOnly()).test_read_drains_full_corpus, r"returned 2 of the 3 distinct keys")


def test_exempt_table_with_no_records_warns_instead_of_now_passing(harness):
    # A table with no rows can't show either way, so its entry isn't flagged.
    h = harness(Empty(), offset_advance_exempt_tables=frozenset({"items"}))
    with pytest.warns(UserWarning, match="read no records for it, so there was nothing to check"):
        h.test_read_offset_advances_with_records()


def test_exempt_empty_drain_warns_instead_of_now_passing(harness):
    h = harness(Empty(), completeness_exempt_tables=frozenset({"items"}))
    with pytest.warns(UserWarning, match="nothing to check"):
        h.test_read_drains_full_corpus()


class PagedSnapshotOptIn(_Fake):
    """A snapshot that pages across calls and opts in to offset-following, as
    production reads it with read_whole_table."""

    ingestion_type = "snapshot"

    def batch_read_follows_offsets(self, table, options):
        return True

    def read_table(self, table, start, options):
        if start is None:
            return iter(ROWS[:2]), {"page": 1}
        if start == {"page": 1}:
            return iter(ROWS[2:]), {"page": 2}
        return iter([]), dict(start)


def test_opted_in_paged_snapshot_is_drained_like_production(harness):
    harness(PagedSnapshotOptIn()).test_read_drains_full_corpus()


def test_empty_drain_is_not_checked_but_warns(harness):
    with pytest.warns(UserWarning, match="completeness not checked"):
        harness(Empty()).test_read_drains_full_corpus()


def test_empty_drain_fails_for_a_table_listed_as_nonempty(harness):
    h = harness(Empty(), nonempty_drain_tables=frozenset({"items"}))
    _fails(h.test_read_drains_full_corpus, r"\[items\] the default read returned no records")


def test_nonempty_listing_passes_a_full_drain(harness):
    harness(Good(), nonempty_drain_tables=frozenset({"items"})).test_read_drains_full_corpus()


def test_nonempty_listing_still_catches_truncation(harness):
    h = harness(Truncating(), nonempty_drain_tables=frozenset({"items"}))
    _fails(h.test_read_drains_full_corpus, r"returned 2 of the 3 distinct keys")


def test_nonempty_listing_for_an_unknown_table_is_reported(harness):
    h = harness(Good(), nonempty_drain_tables=frozenset({"ghost"}))
    _fails(h.test_read_drains_full_corpus, r"nonempty_drain_tables lists tables .* \['ghost'\]")


# ------------------------------------------------------------- termination


def test_drain_cap_is_an_error_not_a_partial_pass(harness):
    h = harness(NeverConverges())
    _fails(h.test_read_terminates, "did not converge in 10 iterations")
    _fails(h.test_read_drains_full_corpus, "did not converge in 10 iterations")


# ------------------------------------------------------- key field overrides


def _corpus_with_parent(tmp_path):
    rows = [{**r, "parent": "corpus"} for r in ROWS]
    (tmp_path / "items.json").write_text(json.dumps(rows))


def test_derived_key_falls_back_to_counts_and_catches_truncation(harness):
    _fails(harness(DerivedKeyTruncated()).test_read_drains_full_corpus, "counts were compared")


def test_derived_key_full_drain_passes_the_count_check(harness):
    harness(DerivedKey()).test_read_drains_full_corpus()


def test_restamped_key_fails_without_an_override(harness, tmp_path):
    _corpus_with_parent(tmp_path)
    _fails(harness(Restamping()).test_read_drains_full_corpus, "none of them among")


def test_key_override_compares_on_the_unchanged_field(harness, tmp_path):
    _corpus_with_parent(tmp_path)
    harness(Restamping(), completeness_key_fields={"items": ["id"]}).test_read_drains_full_corpus()


def test_key_override_still_catches_truncation(harness, tmp_path):
    _corpus_with_parent(tmp_path)
    h = harness(RestampingTruncated(), completeness_key_fields={"items": ["id"]})
    _fails(h.test_read_drains_full_corpus, r"returned 2 of the 3 distinct keys")


def test_key_override_naming_a_missing_field_fails_instead_of_counting(harness, tmp_path):
    _corpus_with_parent(tmp_path)
    h = harness(Restamping(), completeness_key_fields={"items": ["nope"]})
    _fails(h.test_read_drains_full_corpus, r"not every record in corpus/items.json has those fields")


def test_key_override_for_an_unknown_table_is_reported(harness):
    h = harness(Good(), completeness_key_fields={"ghost": ["id"]})
    _fails(h.test_read_drains_full_corpus, r"doesn't run on: \['ghost'\]")


def test_key_override_with_repeating_values_is_rejected(harness, tmp_path):
    # Same "id" under two parents: comparing on id alone can't see a dropped one.
    rows = [{"id": "1", "v": "a", "parent": "p1"}, {"id": "1", "v": "a2", "parent": "p2"},
            {"id": "2", "v": "b", "parent": "p1"}]
    (tmp_path / "items.json").write_text(json.dumps(rows))
    h = harness(Restamping(), completeness_key_fields={"items": ["id"]})
    _fails(h.test_read_drains_full_corpus, r"repeat across records")


def test_empty_key_override_is_an_error(harness, tmp_path):
    _corpus_with_parent(tmp_path)
    h = harness(Restamping(), completeness_key_fields={"items": []})
    _fails(h.test_read_drains_full_corpus, "lists no fields")


class NullKeys(_Fake):
    """Returns the string "None" where the corpus has a null key."""

    def read_table(self, table, start, options):
        if start:
            return iter([]), dict(start)
        return iter([{"id": "None", "v": "a"}]), {"n": 1}


def test_null_key_does_not_match_the_string_none(harness, tmp_path):
    (tmp_path / "items.json").write_text(json.dumps([{"id": None, "v": "a"}]))
    _fails(harness(NullKeys()).test_read_drains_full_corpus, "none of them among")


class WithDeletes(Good):
    ingestion_type = "cdc_with_deletes"

    def __init__(self):
        super().__init__()
        self.delete_calls = 0

    def read_table_deletes(self, table, start, options):
        self.delete_calls += 1
        return iter([]), dict(start or {})


def test_delete_path_is_drained_in_simulate_mode(harness):
    connector = WithDeletes()
    harness(connector).test_read_offset_advances_with_records()
    assert connector.delete_calls > 0


class DeletesNotAdvancing(WithDeletes):
    def read_table_deletes(self, table, start, options):
        self.delete_calls += 1
        return iter([{"id": "gone"}]), dict(start or {})


def test_delete_path_that_does_not_advance_fails(harness):
    _fails(harness(DeletesNotAdvancing()).test_read_offset_advances_with_records,
           r"read_table_deletes[\s\S]*did not advance")


def test_delete_path_makes_no_live_calls(harness, monkeypatch):
    monkeypatch.setattr(test_suite, "_resolve_env_mode_for_simulator", lambda _src: test_suite.MODE_LIVE)
    connector = WithDeletes()
    harness(connector).test_read_offset_advances_with_records()
    assert connector.delete_calls == 0
