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

Offset schema. These keys are the saved checkpoint format and are stable:
changing them would stop existing checkpoints from resuming. They are exported
as ``RESUMABLE_WATERMARK``, ``RESUMABLE_RESUME_TOKEN`` and
``RESUMABLE_SNAPSHOT_TS``. A connector that already saves the same state under
other names passes ``offset_keys`` to map them (see the Collibra ``assets``
reader):

  * ``watermark``    — committed modified-since floor (advances on completion)
  * ``resume_token`` — opaque page token to resume an in-progress pass
  * ``snapshot_ts``  — upper bound frozen at pass start, kept across resumes

Cursor values are compared with the standard ordering operators, so any
consistently ordered, JSON-serialisable type works, but ordering must match
time order. Numbers (e.g. int epoch ms) always do. Strings compare as text, so
string cursors are only safe in one fixed-width format: ISO-8601 strings with
varying fractional digits or offsets sort wrongly (``...00.5Z`` before
``...00Z``), which would skip records. When the source's spelling varies,
parse it to a number in ``cursor_of``. ``cursor_of`` and ``snapshot_ts`` must
yield the same type. ``lookback`` additionally needs ``snapshot_ts - lookback``
to be valid and must not be negative; otherwise the call raises ``ValueError``
before reading.
"""

import itertools
import logging
from typing import Any, Callable, Iterator, NamedTuple, Optional

# Offset keys: the stable, saved checkpoint format (see the module docstring).
# Prefixed so that, once the merge script inlines this module into a
# connector's single-file source, a connector name like ``WATERMARK`` can't
# change the helper's keys.
RESUMABLE_WATERMARK = "watermark"
RESUMABLE_RESUME_TOKEN = "resume_token"
RESUMABLE_SNAPSHOT_TS = "snapshot_ts"


class _ResumableOffsetKeys(NamedTuple):
    watermark: str
    resume_token: str
    snapshot_ts: str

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
    offset_keys: Optional[dict[str, str]] = None,
) -> tuple[Iterator[dict], dict]:
    """Run one resumable incremental batch over a keyset/continuation source.

    Args:
        start_offset: The checkpointed offset from the previous call (``None``/
            empty on the first ever call). Uses the ``watermark`` /
            ``resume_token`` / ``snapshot_ts`` keys, or their ``offset_keys``
            names.
        snapshot_ts: Upper bound for a *fresh* pass — the connector's init-time
            timestamp, so a Trigger.AvailableNow microbatch only drains data
            that existed when the connector started and therefore terminates.
            It must use the cursor's type **and units** (e.g. epoch ms for
            epoch-ms cursors): a bound in seconds against ms cursors would
            filter out every record without an error.
        paginate: ``resume_token -> Iterator[(batch, next_token)]``. Begins
            paging from ``resume_token`` (``""`` = first page). The token must
            stay valid across triggers.
        cursor_of: ``raw -> cursor`` (or ``None`` when a record has no
            comparable cursor; such records are always emitted and never move
            the watermark).
        shape: ``raw -> output row``.
        max_records: Page-granular batch cap, or ``None`` / ``0`` to drain the whole
            pass in one batch. With ``None`` the whole pass is held in memory,
            so large collections need a bounded cap (as Collibra does with
            ``_parse_max_records``).
        max_pages: Page cap, counted on pages *scanned* whether or not their
            records fall in the window, or ``None`` / ``0`` for no page cap. Bounds the
            time of one batch (e.g. inside an access token's lifetime) on a
            source that must page the whole collection every pass.
        lookback: Re-read window below the committed watermark, in the cursor's
            units (``watermark - lookback`` must be valid, e.g. ms for int
            epoch-ms cursors), or ``None`` for no re-read. See the module
            docstring for why it exists. Raises ``ValueError`` when the
            watermark can't be lowered by it (e.g. an ISO-8601 string cursor).
        label: Name used in log lines (e.g. the table name).
        offset_keys: Optional map from a generic key (``RESUMABLE_WATERMARK``,
            ``RESUMABLE_RESUME_TOKEN``, ``RESUMABLE_SNAPSHOT_TS``) to the name a
            connector already saves it under, used for both the read and the
            returned offset. Unmapped keys keep their generic names.

    Replay after a restart: a batch that started a fresh pass takes its
    ``snapshot_ts`` from the process that runs it, so when Spark replays such a
    batch after a driver restart, the bound differs and the replay can't land
    on the logged end offset. ``readBetweenOffsets`` then reads on to the end
    of the pass, and the next batch re-reads from the logged resume point. No
    row is lost; re-read rows are deduplicated by the CDC merge on the primary
    key (an append-only target would store them twice).

    Returns:
        ``(records, end_offset)``. On a completed pass the offset carries only
        the advanced ``watermark``; mid-pass it carries the held watermark plus
        the ``resume_token`` and frozen ``snapshot_ts``. When already caught up,
        ``end_offset`` echoes the committed watermark so the trigger converges.
    """
    keys = _resumable_offset_keys(offset_keys)
    _resumable_check_lookback(lookback, snapshot_ts, label)
    max_records = _resumable_cap(max_records, "max_records", label)
    max_pages = _resumable_cap(max_pages, "max_pages", label)
    start_offset = start_offset or {}
    watermark = start_offset.get(keys.watermark)
    resume_token = start_offset.get(keys.resume_token) or ""
    pass_ts = start_offset.get(keys.snapshot_ts)

    # Fresh pass whenever no pass is in flight (no resume token, or no frozen
    # snapshot bound to resume under). Freeze the bound at the pass start.
    if not resume_token or pass_ts is None:
        resume_token = ""
        pass_ts = snapshot_ts

    # Already caught up: the floor reached the snapshot bound and no pass is in
    # flight — nothing new can be emitted, so converge (echo the watermark).
    if not resume_token and watermark is not None and watermark >= pass_ts:
        return iter([]), {keys.watermark: watermark}

    floor = _resumable_read_floor(watermark, lookback, label)

    records: list[dict[str, Any]] = []
    next_resume: Optional[str] = None
    pages_read = 0
    pages = _resumable_open_pages(
        paginate, resume_token, label, f"watermark {watermark}, snapshot {pass_ts}"
    )
    # Records left out of the window (for the log), and the last page's token.
    dropped: dict[str, Any] = {"below_floor": 0, "above_snapshot": 0, "last_token": None}
    for batch, next_token in pages:
        pages_read += 1
        dropped["last_token"] = next_token
        for raw in batch:
            cursor = cursor_of(raw)
            # Incremental window: (floor, snapshot_ts].
            if floor is not None and cursor is not None and cursor <= floor:
                dropped["below_floor"] += 1
                continue
            if cursor is not None and cursor > pass_ts:
                dropped["above_snapshot"] += 1
                continue
            records.append(shape(raw))

        # Page-granular cap: stop at this boundary and resume here next run.
        # Only a page with a real next_token is a resume point; a falsy token
        # (None, or "" passed through from an API's last page) means this was
        # the last page, so the pass has actually completed. Treating "" as a
        # resume point would restart the pass from page 1 on every trigger.
        if next_token and (
            (max_records is not None and len(records) >= max_records)
            or (max_pages is not None and pages_read >= max_pages)
        ):
            next_resume = next_token
            break

    if next_resume is None and dropped["last_token"]:
        # The iterator ended although its last page announced another: it
        # stopped early, so the pass isn't complete and the watermark mustn't move.
        raise ValueError(
            f"{label}: paginate stopped after a page that returned next token "
            f"{dropped['last_token']!r}; the last page must return a falsy token (None or \"\")"
        )
    if next_resume is None:
        # No cap stopped the pass, so the whole key-space was scanned under
        # one snapshot: advance the committed watermark to the snapshot bound
        # and clear the pass state.
        new_watermark = pass_ts if watermark is None else max(watermark, pass_ts)
        _RESUMABLE_LOG.info(
            "%s: pass complete, watermark %s -> %s (snapshot %s), %d records, "
            "%d pages, %d below the floor, %d above the snapshot", label, watermark,
            new_watermark, pass_ts, len(records), pages_read, dropped["below_floor"],
            dropped["above_snapshot"],
        )
        return iter(records), {keys.watermark: new_watermark}

    # Mid-pass: hold the watermark, persist the resume point + frozen bound.
    _RESUMABLE_LOG.info(
        "%s: mid-pass, watermark held at %s (snapshot %s), %d records, %d pages, "
        "%d below the floor, %d above the snapshot, resuming next trigger", label,
        watermark, pass_ts, len(records), pages_read, dropped["below_floor"],
        dropped["above_snapshot"],
    )
    return iter(records), {
        keys.watermark: watermark,
        keys.resume_token: next_resume,
        keys.snapshot_ts: pass_ts,
    }


def _resumable_offset_keys(offset_keys: Optional[dict[str, str]]) -> _ResumableOffsetKeys:
    """The offset key names to read and write, after ``offset_keys`` renames."""
    names = {
        RESUMABLE_WATERMARK: RESUMABLE_WATERMARK,
        RESUMABLE_RESUME_TOKEN: RESUMABLE_RESUME_TOKEN,
        RESUMABLE_SNAPSHOT_TS: RESUMABLE_SNAPSHOT_TS,
    }
    unknown = sorted(set(offset_keys or {}) - set(names))
    if unknown:
        raise ValueError(
            f"offset_keys has unknown keys {unknown}; expected some of {sorted(names)}"
        )
    names.update(offset_keys or {})
    if len(set(names.values())) != len(names):
        raise ValueError(f"offset_keys maps two keys to the same name: {names}")
    return _ResumableOffsetKeys(
        names[RESUMABLE_WATERMARK], names[RESUMABLE_RESUME_TOKEN], names[RESUMABLE_SNAPSHOT_TS]
    )


def _resumable_cap(value: Optional[int], name: str, label: str) -> Optional[int]:
    """A batch cap: ``None`` or ``0`` turns it off (as ``lookback=0`` does); a
    negative value is a mistake, so it raises instead of capping oddly."""
    if not value:
        return None
    if value < 0:
        raise ValueError(f"{label}: {name} must be a positive integer, 0 or None; got {value!r}")
    return value


def _resumable_check_lookback(lookback: Any, snapshot_ts: Any, label: str) -> None:
    """Reject an unusable ``lookback`` before the first page, on every run:
    a negative one (it would raise the floor above the watermark and skip
    records), or one the cursor type can't be lowered by."""
    if lookback is None or lookback == 0:
        return
    try:
        negative = lookback < 0
    except TypeError:
        negative = False
    if negative:
        raise ValueError(f"{label}: lookback must not be negative, got {lookback!r}")
    _resumable_lower(snapshot_ts, lookback, label)


def _resumable_read_floor(watermark: Any, lookback: Any, label: str) -> Any:
    """The read filter floor: the committed watermark, lowered by ``lookback``."""
    if watermark is None or not lookback:
        return watermark
    return _resumable_lower(watermark, lookback, label)


def _resumable_lower(cursor: Any, lookback: Any, label: str) -> Any:
    """``cursor - lookback``, or a ``ValueError`` naming both when the cursor
    type doesn't support subtraction (e.g. an ISO-8601 string)."""
    try:
        return cursor - lookback
    except TypeError as exc:
        raise ValueError(
            f"{label}: lookback {lookback!r} can't lower the {type(cursor).__name__} "
            f"cursor {cursor!r}. lookback needs a cursor that supports subtraction "
            "(e.g. int epoch ms); leave it unset for other cursor types."
        ) from exc


def _resumable_open_pages(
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
    return itertools.chain([] if first_page is None else [first_page], page_iter)
