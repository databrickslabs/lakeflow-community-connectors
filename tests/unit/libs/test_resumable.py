"""Unit tests for the reusable resumable-CDC helper (``libs.resumable``).

Exercise the state machine directly, independent of any connector: fresh-pass
drain, page-granular cap + resume, watermark-advances-only-on-completion, a
frozen snapshot bound across resumes, convergence when caught up, and the
incremental window. Cursors are compared with plain ordering, so the helper is
type-agnostic — covered here with both int and ISO-string cursors.
"""

import pytest

from databricks.labs.community_connector.libs.resumable import (
    RESUMABLE_RESUME_TOKEN as RESUME_TOKEN,
    RESUMABLE_SNAPSHOT_TS as SNAPSHOT_TS,
    RESUMABLE_WATERMARK as WATERMARK,
    resumable_cdc_read,
)


def _paginator(pages):
    """Build a ``paginate(resume_token)`` over ``pages``.

    ``pages`` is a list of ``(batch, next_token)``; ``next_token`` is the token
    to resume *after* that page (``None`` on the last page). ``paginate`` starts
    at the page whose incoming token matches ``resume_token`` (``""`` = first),
    and records the tokens it was called with on ``paginate.calls``.
    """
    incoming = [""]
    for _, next_token in pages[:-1]:
        incoming.append(next_token)
    calls = []

    def paginate(resume_token):
        calls.append(resume_token)
        start = incoming.index(resume_token) if resume_token in incoming else 0
        for i in range(start, len(pages)):
            yield pages[i]

    paginate.calls = calls
    return paginate


def _rec(rec_id, ts):
    return {"id": rec_id, "ts": ts}


def _run(paginate, start_offset, snapshot_ts, max_records):
    records, end_offset = resumable_cdc_read(
        start_offset=start_offset,
        snapshot_ts=snapshot_ts,
        paginate=paginate,
        cursor_of=lambda r: r.get("ts"),
        shape=lambda r: r,
        max_records=max_records,
    )
    return [r["id"] for r in records], end_offset


# --------------------------------------------------------------------------- #
# Fresh pass
# --------------------------------------------------------------------------- #


def test_fresh_pass_no_cap_drains_all_and_advances_watermark():
    pages = [
        ([_rec("a", 10), _rec("b", 20)], "t1"),
        ([_rec("c", 30)], None),
    ]
    ids, off = _run(_paginator(pages), None, snapshot_ts=100, max_records=None)
    assert ids == ["a", "b", "c"]
    # Whole space scanned under one snapshot -> watermark jumps to the bound.
    assert off == {WATERMARK: 100}


def test_empty_source_completes_and_advances_to_snapshot():
    ids, off = _run(_paginator([([], None)]), None, snapshot_ts=100, max_records=None)
    assert ids == []
    assert off == {WATERMARK: 100}


# --------------------------------------------------------------------------- #
# Page-granular cap + resume
# --------------------------------------------------------------------------- #


def test_cap_stops_mid_pass_and_persists_resume_token():
    pages = [
        ([_rec("a", 10), _rec("b", 10)], "t1"),
        ([_rec("c", 10), _rec("d", 10)], "t2"),
        ([_rec("e", 10), _rec("f", 10)], None),
    ]
    paginate = _paginator(pages)

    ids1, off1 = _run(paginate, None, snapshot_ts=100, max_records=2)
    assert ids1 == ["a", "b"]
    assert off1[RESUME_TOKEN] == "t1"
    assert off1[SNAPSHOT_TS] == 100
    # Watermark not advanced mid-pass (nothing proven complete yet).
    assert off1.get(WATERMARK) is None

    ids2, off2 = _run(paginate, off1, snapshot_ts=999, max_records=2)
    assert ids2 == ["c", "d"]
    assert off2[RESUME_TOKEN] == "t2"

    ids3, off3 = _run(paginate, off2, snapshot_ts=999, max_records=2)
    assert ids3 == ["e", "f"]
    # Last page's cap hit but next_token is None -> pass completes, token cleared.
    assert RESUME_TOKEN not in off3
    assert off3 == {WATERMARK: 100}

    allids = ids1 + ids2 + ids3
    assert allids == ["a", "b", "c", "d", "e", "f"]
    assert len(allids) == len(set(allids))


def test_snapshot_ts_frozen_across_resume():
    """Once a pass starts, its snapshot bound is kept across resumes even if the
    connector's live snapshot_ts moves on."""
    pages = [
        ([_rec("a", 10), _rec("b", 10)], "t1"),
        ([_rec("c", 10)], None),
    ]
    paginate = _paginator(pages)
    _, off1 = _run(paginate, None, snapshot_ts=100, max_records=2)
    assert off1[SNAPSHOT_TS] == 100
    # Resume with a *different* live snapshot_ts; the frozen 100 must win.
    _, off2 = _run(paginate, off1, snapshot_ts=555, max_records=2)
    assert off2 == {WATERMARK: 100}


def test_cap_on_last_page_completes_without_false_resume():
    pages = [([_rec("a", 10), _rec("b", 10), _rec("c", 10)], None)]
    ids, off = _run(_paginator(pages), None, snapshot_ts=100, max_records=2)
    assert ids == ["a", "b", "c"]  # last page drained despite cap
    assert off == {WATERMARK: 100}


# --------------------------------------------------------------------------- #
# Incremental window + convergence
# --------------------------------------------------------------------------- #


def test_incremental_window_excludes_committed_and_future():
    pages = [
        (
            [
                _rec("old", 50),  # <= watermark -> excluded
                _rec("keep1", 150),
                _rec("future", 250),  # > snapshot_ts -> excluded
                _rec("keep2", 200),
            ],
            None,
        )
    ]
    ids, off = _run(
        _paginator(pages), {WATERMARK: 100}, snapshot_ts=200, max_records=None
    )
    assert ids == ["keep1", "keep2"]
    assert off == {WATERMARK: 200}


def test_caught_up_converges_without_paging():
    paginate = _paginator([([_rec("a", 10)], None)])
    ids, off = _run(paginate, {WATERMARK: 100}, snapshot_ts=100, max_records=None)
    assert ids == []
    assert off == {WATERMARK: 100}
    # Already caught up: the source must not be paged at all.
    assert not paginate.calls


def test_record_without_cursor_is_emitted_and_does_not_move_watermark():
    pages = [([_rec("a", 20), {"id": "nocursor"}], None)]
    ids, off = _run(_paginator(pages), None, snapshot_ts=100, max_records=None)
    assert set(ids) == {"a", "nocursor"}
    # Pass completed -> watermark advances to the snapshot bound regardless.
    assert off == {WATERMARK: 100}


# --------------------------------------------------------------------------- #
# Type-agnostic: ISO-8601 string cursors (Purview-style)
# --------------------------------------------------------------------------- #


def test_iso_string_cursors_are_supported():
    pages = [
        (
            [
                _rec("a", "2026-01-01T00:00:00+00:00"),  # <= watermark -> excluded
                _rec("b", "2026-05-01T00:00:00+00:00"),
            ],
            None,
        )
    ]
    ids, off = _run(
        _paginator(pages),
        {WATERMARK: "2026-01-01T00:00:00+00:00"},
        snapshot_ts="2026-12-31T23:59:59+00:00",
        max_records=None,
    )
    assert ids == ["b"]
    assert off == {WATERMARK: "2026-12-31T23:59:59+00:00"}


# --------------------------------------------------------------------------- #
# Resumed pass: the committed floor and the frozen bound still apply
# --------------------------------------------------------------------------- #


def test_resumed_pass_holds_the_committed_watermark_floor():
    """A capped pass must keep filtering at the committed watermark when it
    resumes; dropping it mid-pass would re-emit everything at or below it."""
    pages = [
        ([_rec("a", 150)], "t1"),
        ([_rec("old", 50), _rec("b", 160)], None),
    ]
    paginate = _paginator(pages)

    ids1, off1 = _run(paginate, {WATERMARK: 100}, snapshot_ts=200, max_records=1)
    assert ids1 == ["a"]
    assert off1 == {WATERMARK: 100, RESUME_TOKEN: "t1", SNAPSHOT_TS: 200}

    ids2, off2 = _run(paginate, off1, snapshot_ts=999, max_records=1)
    assert ids2 == ["b"]  # "old" (50) is at or below the floor
    assert off2 == {WATERMARK: 200}


def test_resumed_pass_skips_records_above_the_frozen_bound():
    pages = [
        ([_rec("a", 150)], "t1"),
        ([_rec("future", 250), _rec("b", 160)], None),
    ]
    paginate = _paginator(pages)

    _, off1 = _run(paginate, {WATERMARK: 100}, snapshot_ts=200, max_records=1)
    ids2, off2 = _run(paginate, off1, snapshot_ts=999, max_records=1)
    assert ids2 == ["b"]  # 250 is above the bound frozen at pass start (200)
    assert off2 == {WATERMARK: 200}


def test_empty_string_next_token_marks_the_last_page():
    """An API that returns "" (not None) on its last page must complete the
    pass; treating "" as a resume point would restart from page 1 forever."""
    pages = [
        ([_rec("a", 10)], "t1"),
        ([_rec("b", 20)], ""),
    ]
    paginate = _paginator(pages)

    _, off1 = _run(paginate, None, snapshot_ts=100, max_records=1)
    ids2, off2 = _run(paginate, off1, snapshot_ts=999, max_records=1)
    assert ids2 == ["b"]
    assert off2 == {WATERMARK: 100}



def test_cap_inside_a_page_keeps_the_rest_of_the_page():
    pages = [
        ([_rec("a", 10), _rec("b", 10), _rec("c", 10)], "t1"),
        ([_rec("d", 10)], None),
    ]
    paginate = _paginator(pages)
    ids1, off1 = _run(paginate, None, snapshot_ts=100, max_records=2)
    # The cap is page-granular: the whole first page lands, then it stops there.
    assert ids1 == ["a", "b", "c"]
    assert off1 == {WATERMARK: None, RESUME_TOKEN: "t1", SNAPSHOT_TS: 100}
    ids2, _ = _run(paginate, off1, snapshot_ts=999, max_records=2)
    assert ids1 + ids2 == ["a", "b", "c", "d"]


def _run_with(paginate, start_offset, snapshot_ts, **kwargs):
    records, end_offset = resumable_cdc_read(
        start_offset=start_offset, snapshot_ts=snapshot_ts, paginate=paginate,
        cursor_of=lambda r: r.get("ts"), shape=lambda r: r, **kwargs,
    )
    return [r["id"] for r in records], end_offset


def test_page_cap_stops_at_a_page_boundary_with_no_matching_records():
    pages = [
        ([_rec("a", 5)], "t1"),
        ([_rec("b", 5)], "t2"),
        ([_rec("c", 5)], None),
    ]
    paginate = _paginator(pages)
    ids1, off1 = _run_with(paginate, {WATERMARK: 100}, 200, max_records=None, max_pages=2)
    assert ids1 == []
    assert off1 == {WATERMARK: 100, RESUME_TOKEN: "t2", SNAPSHOT_TS: 200}
    ids2, off2 = _run_with(paginate, off1, 999, max_records=None, max_pages=2)
    assert ids2 == []
    assert off2 == {WATERMARK: 200}


def test_lookback_lowers_the_read_floor_not_the_saved_watermark():
    pages = [([_rec("old", 50), _rec("late", 95), _rec("new", 150)], None)]
    ids, off = _run_with(_paginator(pages), {WATERMARK: 100}, 200, max_records=None, lookback=10)
    assert ids == ["late", "new"]   # 95 is within 10 below the watermark
    assert off == {WATERMARK: 200}  # the offset still advances


def test_lookback_applies_on_a_resumed_pass_too():
    pages = [([_rec("a", 150)], "t1"), ([_rec("late", 95), _rec("b", 160)], None)]
    paginate = _paginator(pages)
    _, off1 = _run_with(paginate, {WATERMARK: 100}, 200, max_records=1, lookback=10)
    # The saved watermark is the committed one, not the lowered read floor.
    assert off1 == {WATERMARK: 100, RESUME_TOKEN: "t1", SNAPSHOT_TS: 200}
    ids2, off2 = _run_with(paginate, off1, 999, max_records=1, lookback=10)
    assert ids2 == ["late", "b"]
    assert off2 == {WATERMARK: 200}


def test_lookback_with_a_non_subtractable_cursor_raises_value_error():
    pages = [([_rec("a", "2026-01-02T00:00:00Z")], None)]
    start = {WATERMARK: "2026-01-01T00:00:00Z"}
    with pytest.raises(ValueError, match=r"lookback 600 can't lower the str cursor"):
        _run_with(_paginator(pages), start, "2026-01-03T00:00:00Z", max_records=None,
                  lookback=600)


def test_lookback_with_a_non_subtractable_cursor_fails_on_the_first_run_too():
    """Checked against snapshot_ts before the first page, so a wrong setup
    fails on the first run instead of after a full pass is committed."""
    paginate = _paginator([([_rec("a", "2026-01-02T00:00:00Z")], None)])
    with pytest.raises(ValueError, match="can't lower the str cursor"):
        _run_with(paginate, None, "2026-01-03T00:00:00Z", max_records=None, lookback=600)
    assert not paginate.calls


def test_error_on_a_later_page_propagates_and_returns_no_offset():
    """A failure after the first page must surface, not be swallowed into a
    partial batch with an offset that would skip the failed page."""
    def paginate(_token):
        yield [_rec("a", 150)], "t1"
        raise RuntimeError("page 2 failed")

    with pytest.raises(RuntimeError, match="page 2 failed"):
        _run_with(paginate, {WATERMARK: 100}, 200, max_records=None)


@pytest.mark.parametrize("cap", ["max_records", "max_pages"])
def test_zero_cap_means_off_and_negative_raises(cap):
    pages = [([_rec("a", 150)], "t1"), ([_rec("b", 160)], None)]
    ids, off = _run_with(_paginator(pages), {WATERMARK: 100}, 200, **{"max_records": None, cap: 0})
    assert ids == ["a", "b"] and off == {WATERMARK: 200}
    with pytest.raises(ValueError, match=f"{cap} must be a positive integer"):
        _run_with(_paginator(pages), {WATERMARK: 100}, 200, **{"max_records": None, cap: -1})


def test_paginator_ending_with_a_token_still_set_raises():
    """A last page that still returns a next token means the iterator stopped
    early: completing the pass would move the watermark past unread pages."""
    def paginate(_token):
        yield [_rec("a", 150)], "t1"  # announces more, then ends

    with pytest.raises(ValueError, match="paginate stopped after a page that returned next token 't1'"):
        _run_with(paginate, {WATERMARK: 100}, 200, max_records=None)


def test_log_counts_records_outside_the_window(caplog):
    pages = [([_rec("old", 50), _rec("in", 150), _rec("future", 999)], None)]
    with caplog.at_level("INFO"):
        _run_with(_paginator(pages), {WATERMARK: 100}, 200, max_records=None, label="t")
    assert "1 records, 1 pages, 1 below the floor, 1 above the snapshot" in caplog.text


def test_negative_lookback_is_rejected():
    paginate = _paginator([([_rec("a", 150)], None)])
    with pytest.raises(ValueError, match="lookback must not be negative, got -5"):
        _run_with(paginate, {WATERMARK: 100}, 200, max_records=None, lookback=-5)
    assert not paginate.calls


def test_resume_token_without_snapshot_ts_starts_a_fresh_pass():
    """A token with no frozen bound can't resume safely: start over from page 1
    under the new snapshot bound."""
    pages = [([_rec("a", 150)], "t1"), ([_rec("b", 160)], None)]
    paginate = _paginator(pages)
    ids, off = _run_with(paginate, {WATERMARK: 100, RESUME_TOKEN: "t1"}, 200, max_records=None)
    assert paginate.calls == [""]
    assert ids == ["a", "b"]
    assert off == {WATERMARK: 200}


def test_paginate_with_no_pages_completes_the_pass():
    def paginate(_token):
        return iter([])

    ids, off = _run_with(paginate, {WATERMARK: 100}, 200, max_records=10)
    assert ids == []
    assert off == {WATERMARK: 200}


def test_iso_cursor_without_lookback_still_works_on_a_second_pass():
    pages = [([_rec("a", "2026-01-02T00:00:00Z")], None)]
    start = {WATERMARK: "2026-01-01T00:00:00Z"}
    ids, off = _run_with(_paginator(pages), start, "2026-01-03T00:00:00Z", max_records=None)
    assert ids == ["a"]
    assert off == {WATERMARK: "2026-01-03T00:00:00Z"}


def test_offset_keys_rename_the_saved_and_read_keys():
    keys = {WATERMARK: "cursor", RESUME_TOKEN: "page_token", SNAPSHOT_TS: "pass_ts"}
    pages = [([_rec("a", 150)], "t1"), ([_rec("b", 160)], None)]
    paginate = _paginator(pages)
    ids1, off1 = _run_with(paginate, {"cursor": 100}, 200, max_records=1, offset_keys=keys)
    assert (ids1, off1) == (["a"], {"cursor": 100, "page_token": "t1", "pass_ts": 200})
    ids2, off2 = _run_with(paginate, off1, 999, max_records=1, offset_keys=keys)
    assert (ids2, off2) == (["b"], {"cursor": 200})
    assert paginate.calls == ["", "t1"]


def test_offset_keys_map_only_some_keys():
    pages = [([_rec("a", 150)], "t1"), ([_rec("b", 160)], None)]
    _, off = _run_with(_paginator(pages), None, 200, max_records=1,
                       offset_keys={WATERMARK: "cursor"})
    assert off == {"cursor": None, RESUME_TOKEN: "t1", SNAPSHOT_TS: 200}


@pytest.mark.parametrize("keys, match", [
    ({"cursor": "x"}, "unknown keys"),
    ({WATERMARK: "same", RESUME_TOKEN: "same"}, "same name"),
])
def test_bad_offset_keys_are_rejected(keys, match):
    with pytest.raises(ValueError, match=match):
        _run_with(_paginator([([], None)]), None, 200, max_records=None, offset_keys=keys)


def test_failing_resume_token_logs_a_warning(caplog):
    def paginate(token):
        raise RuntimeError("cursor expired")
        yield  # pragma: no cover

    start = {WATERMARK: 100, RESUME_TOKEN: "stale", SNAPSHOT_TS: 200}
    with caplog.at_level("WARNING"):
        try:
            _run_with(paginate, start, 999, max_records=1, label="assets")
        except RuntimeError:
            pass
        else:
            raise AssertionError("the paginate error must propagate")
    assert "assets: resuming from saved token 'stale' failed" in caplog.text
