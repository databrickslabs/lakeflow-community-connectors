"""Reusable resumable-CDC read helper for community connectors.

Many sources expose a keyset- or continuation-paginated list endpoint that is
*sorted by a stable key* (an id, or an opaque page token) but filtered
*incrementally on a different field* (a ``lastModified`` cursor). Those are two
independent dimensions, so a run killed partway through a scan — commonly an
m2m OAuth token expiring on a long full-load — cannot simply advance the
modified-since watermark: a partial slice has an arbitrary max cursor, and
advancing the watermark to it would silently drop not-yet-seen records.

``resumable_cdc_read`` implements that resumable state machine once, so a
connector supplies only the source-specific pieces:

  * ``paginate``  — a page iterator yielding ``(batch, next_token)`` per page,
                    resumable from an opaque token (``""`` = first page; any
                    falsy ``next_token``, ``None`` or ``""``, marks the last
                    page). The token is replayed on a later trigger, possibly
                    hours later, so it must be a durable keyset token, not one
                    that expires with an API session.
  * ``cursor_of`` — extract the incremental cursor from a raw record.
  * ``shape``     — transform a raw record into an output row.

The framework already checkpoints the returned offset dict across runs and
re-supplies it as ``start_offset`` (see ``interface/lakeflow_connect.py`` and
``sparkpds/lakeflow_datasource.py``): this helper persists nothing itself. It
only decides *what* to put in the offset so that

  * within a pass, progress is by the stable page key, so truncation never
    skips a record;
  * the modified-since watermark advances ONLY after a complete pass, to the
    pass's ``snapshot_ts``; and
  * ``max_records`` (records emitted) and ``max_pages`` (pages scanned) cap the
    batch at a *page* boundary and persist the page token, so the next run
    resumes there instead of restarting. The page cap matters for sources
    without a server-side modified-since filter: a pass that pages the whole
    collection but emits few records would otherwise save no resume point.

Assumptions behind the watermark. Advancing it to ``snapshot_ts`` is safe only
if every record with ``cursor <= snapshot_ts`` was visible when its page was
read: the source stamps a record no earlier than it becomes visible, and the
clock that sets ``snapshot_ts`` (usually the driver's) does not run ahead of the
source's. Neither holds exactly in practice (clock skew, indexing lag), so
``lookback`` re-reads a window below the watermark on the next pass; the CDC
merge on the primary key deduplicates the re-read rows. ``lookback`` lowers only
the read filter, never the saved watermark, so the offset still advances.

Offset schema (generic keys; a pre-existing connector may translate to its own
persisted keys — see the Collibra ``assets`` reader):

  * ``watermark``    — committed modified-since floor (advances on completion)
  * ``resume_token`` — opaque page token to resume an in-progress pass
  * ``snapshot_ts``  — upper bound frozen at pass start, kept across resumes

Cursor values are compared with the standard ordering operators, so any
consistently ordered, JSON-serialisable type works (int epoch ms, ISO-8601 UTC
strings, ...). ``cursor_of`` and ``snapshot_ts`` must yield the same type.
"""

import logging
from typing import Any, Callable, Iterator, Optional

# Offset keys. Prefixed so that, once the merge script inlines this module into
# a connector's single-file source, a connector name like ``WATERMARK`` can't
# change the helper's keys.
_RESUMABLE_WATERMARK = "watermark"
_RESUMABLE_RESUME_TOKEN = "resume_token"
_RESUMABLE_SNAPSHOT_TS = "snapshot_ts"

_RESUMABLE_LOG = logging.getLogger(__name__)

# A page iterator yields (batch, next_token) per page; a falsy next_token marks
# the last page (no resume point after it).
ResumablePageIterator = Iterator[tuple[list[dict[str, Any]], Optional[str]]]


def resumable_cdc_read(
    *,
    start_offset: Optional[dict],
    snapshot_ts: Any,
    paginate: Callable[[str], ResumablePageIterator],
    cursor_of: Callable[[dict], Any],
    shape: Callable[[dict], dict],
    max_records: Optional[int],
    max_pages: Optional[int] = None,
    lookback: Any = None,
    label: str = "resumable_cdc_read",
) -> tuple[Iterator[dict], dict]:
    """Run one resumable incremental batch over a keyset/continuation source.

    Args:
        start_offset: The checkpointed offset from the previous call (``None``/
            empty on the first ever call). Uses the ``watermark`` /
            ``resume_token`` / ``snapshot_ts`` keys.
        snapshot_ts: Upper bound for a *fresh* pass — the connector's init-time
            timestamp, so a Trigger.AvailableNow microbatch only drains data
            that existed when the connector started and therefore terminates.
        paginate: ``resume_token -> Iterator[(batch, next_token)]``. Begins
            paging from ``resume_token`` (``""`` = first page). The token must
            stay valid across triggers.
        cursor_of: ``raw -> cursor`` (or ``None`` when a record has no
            comparable cursor; such records are always emitted and never move
            the watermark).
        shape: ``raw -> output row``.
        max_records: Page-granular batch cap, or ``None`` to drain the whole
            pass in one batch. With ``None`` the whole pass is held in memory,
            so large collections need a bounded cap (as Collibra does with
            ``_parse_max_records``).
        max_pages: Page cap, counted on pages *scanned* whether or not their
            records fall in the window, or ``None`` for no page cap. Bounds the
            time of one batch (e.g. inside an access token's lifetime) on a
            source that must page the whole collection every pass.
        lookback: Re-read window below the committed watermark, in the cursor's
            units (``watermark - lookback`` must be valid, e.g. ms for int
            epoch-ms cursors), or ``None`` for no re-read. See the module
            docstring for why it exists.
        label: Name used in log lines (e.g. the table name).

    Returns:
        ``(records, end_offset)``. On a completed pass the offset carries only
        the advanced ``watermark``; mid-pass it carries the held watermark plus
        the ``resume_token`` and frozen ``snapshot_ts``. When already caught up,
        ``end_offset`` echoes the committed watermark so the trigger converges.
    """
    start_offset = start_offset or {}
    watermark = start_offset.get(_RESUMABLE_WATERMARK)
    resume_token = start_offset.get(_RESUMABLE_RESUME_TOKEN) or ""
    pass_ts = start_offset.get(_RESUMABLE_SNAPSHOT_TS)

    # Fresh pass whenever no pass is in flight (no resume token, or no frozen
    # snapshot bound to resume under). Freeze the bound at the pass start.
    if not resume_token or pass_ts is None:
        resume_token = ""
        pass_ts = snapshot_ts

    # Already caught up: the floor reached the snapshot bound and no pass is in
    # flight — nothing new can be emitted, so converge (echo the watermark).
    if not resume_token and watermark is not None and watermark >= pass_ts:
        return iter([]), {_RESUMABLE_WATERMARK: watermark}

    # Read filter floor: the committed watermark, lowered by ``lookback``.
    floor = watermark
    if watermark is not None and lookback:
        floor = watermark - lookback

    records: list[dict[str, Any]] = []
    next_resume: Optional[str] = None
    pass_complete = True
    pages_read = 0
    pages = _open_pages(
        paginate, resume_token, label, f"watermark {watermark}, snapshot {pass_ts}"
    )
    for batch, next_token in pages:
        pages_read += 1
        for raw in batch:
            cursor = cursor_of(raw)
            # Incremental window: (floor, snapshot_ts].
            if floor is not None and cursor is not None and cursor <= floor:
                continue
            if cursor is not None and cursor > pass_ts:
                continue
            records.append(shape(raw))

        # Page-granular cap: stop at this boundary and resume here next run.
        # Only a page with a real next_token is a resume point; a falsy token
        # (None, or "" passed through from an API's last page) means this was
        # the last page, so the pass has actually completed. Treating "" as a
        # resume point would restart the pass from page 1 on every trigger.
        records_cap = max_records is not None and len(records) >= max_records
        pages_cap = max_pages is not None and pages_read >= max_pages
        if (records_cap or pages_cap) and next_token:
            next_resume = next_token
            pass_complete = False
            break

    if pass_complete:
        # Whole key-space scanned under one snapshot: advance the committed
        # watermark to the snapshot bound and clear the pass state.
        new_watermark = pass_ts if watermark is None else max(watermark, pass_ts)
        _RESUMABLE_LOG.info(
            "%s: pass complete, watermark %s -> %s (snapshot %s), %d records, "
            "%d pages", label, watermark, new_watermark, pass_ts, len(records), pages_read,
        )
        return iter(records), {_RESUMABLE_WATERMARK: new_watermark}

    # Mid-pass: hold the watermark, persist the resume point + frozen bound.
    _RESUMABLE_LOG.info(
        "%s: mid-pass, watermark held at %s (snapshot %s), %d records, %d pages, "
        "resuming next trigger", label, watermark, pass_ts, len(records), pages_read,
    )
    return iter(records), {
        _RESUMABLE_WATERMARK: watermark,
        _RESUMABLE_RESUME_TOKEN: next_resume,
        _RESUMABLE_SNAPSHOT_TS: pass_ts,
    }


def _open_pages(
    paginate: Callable[[str], ResumablePageIterator], resume_token: str, label: str, state: str
) -> ResumablePageIterator:
    """Fetch the first page eagerly, then yield it followed by the rest.

    Every trigger replays a saved resume token, so a token that fails on its
    first page is logged as a warning before the error surfaces.
    """
    try:
        page_iter = iter(paginate(resume_token))
        first_page = next(page_iter, None)
    except Exception:
        if resume_token:
            _RESUMABLE_LOG.warning(
                "%s: resuming from saved token %r failed on its first page (%s)",
                label, resume_token, state,
            )
        raise
    return _chain_first([] if first_page is None else [first_page], page_iter)


def _chain_first(first: list, rest: Iterator) -> Iterator:
    """Yield the already-fetched first page, then the rest of the iterator."""
    yield from first
    yield from rest
