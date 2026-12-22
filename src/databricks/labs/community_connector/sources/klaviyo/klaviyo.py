"""Klaviyo Lakeflow connector.

Implements ``LakeflowConnect`` against the Klaviyo JSON:API for eight
tables: profiles, events, lists, campaigns, metrics, flows, segments,
templates.  See ``klaviyo_api_doc.md`` for endpoint details.

Terms: the *init time* (``_init_ts``) is when the connector instance was
created; no read goes past it.  The *batch limit* is
``max_records_per_batch`` (default 10,000), the most rows one
single-driver batch aims to return.

Incremental reads go oldest first from the stored cursor up to the init
time.  The offset holds the cursor timestamp plus the ``id``s already
emitted at exactly that timestamp, so a batch can stop anywhere at the
batch limit without losing or repeating rows that share a timestamp.
Timestamps are compared as datetimes.

``events`` is CDC and is read in ``window_seconds`` time windows on
both paths: the streaming partitions and ``read_table`` build the same
windows from the same offset, ``{"cursor": <end of the range read>,
"drained": <reached the init time>}``, at most 500 windows per
microbatch.  After a read reaches the init time, the next re-reads
``lookback_seconds``
(default 3600) before the cursor to catch events recorded late with a
back-dated ``datetime``; re-read rows merge on ``id``.  ``campaigns``
is read the same way in 30-day ``updated_at`` windows, one partition per
window and channel, with the offset ``{"cursor": <end of the range read>,
"drained": <reached the init time>}``, at most 12 windows per microbatch
and a 300 s default lookback.  Other tables use ``read_table``; the
cursor-walk tables add ``"drained"`` and ``"until"`` (the init time of
the read that drained) to their offset and, on the next instance,
re-read ``lookback_seconds`` (default 300) before the cursor.

Records ``{type, id, attributes, relationships}`` are flattened to
``{id, type, ...attributes}`` so primary keys are flat columns.
"""

import json
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterator

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import (
    LakeflowConnect,
    SupportsPartitionedStream,
)
# ``read_whole_table`` lives in ``sparkpds/`` and needs framework 0.2.0 or
# later (``pyproject.toml``); update this import if it moves.
from databricks.labs.community_connector.sparkpds.lakeflow_datasource import read_whole_table
from databricks.labs.community_connector.sources.klaviyo.klaviyo_schemas import (
    campaign_channels,
    CAMPAIGNS_MAX_WINDOWS_PER_BATCH,
    CAMPAIGNS_WINDOW_SECONDS,
    CURSOR_FIELD,
    CURSOR_WALK_MAX_LOOKBACK_SECONDS,
    DEFAULT_MAX_RECORDS_PER_BATCH,
    EVENTS_DEFAULT_LOOKBACK_SECONDS,
    EVENTS_DEFAULT_WINDOW_SECONDS,
    EVENTS_MAX_BATCH_WINDOWS,
    EVENTS_MAX_WINDOWS_PER_BATCH,
    GREATER_THAN_ONLY_TABLES,
    LATE_UPDATE_DEFAULT_LOOKBACK_SECONDS,
    MAX_PAGE_SIZE,
    SEEN_IDS_WARN_THRESHOLD,
    SUPPORTED_TABLES,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)
from databricks.labs.community_connector.sources.klaviyo.klaviyo_utils import (
    flatten_record,
    make_pacer,
    paginate_get,
    parse_int_option,
    relationship_id,
)


_LOG = logging.getLogger(__name__)


BASE_URL = "https://a.klaviyo.com/api"
DEFAULT_API_REVISION = "2026-07-15"
# From this revision campaigns are omnichannel (no messages.channel filter).
OMNICHANNEL_CAMPAIGNS_REVISION = "2026-10-15"
_ONE_SECOND = timedelta(seconds=1)

# Tables read through ``SupportsPartitionedStream`` (time windows /
# channels); every other table uses ``read_table``.
PARTITIONED_TABLES: frozenset[str] = frozenset({"events", "campaigns"})

# Incremental tables read by the single-driver cursor walk: every cdc
# table that is not partitioned, derived from ``TABLE_METADATA``.
CURSOR_WALK_TABLES: frozenset[str] = frozenset(
    table
    for table, meta in TABLE_METADATA.items()
    if meta.get("ingestion_type") == "cdc" and table not in PARTITIONED_TABLES
)

# Free-form JSON columns sent as JSON strings and stored as VARIANT, for
# the cursor-walk tables.  ``events.event_properties`` is VARIANT too and
# is encoded in ``_event_row``.
VARIANT_COLUMNS: dict[str, tuple[str, ...]] = {
    "profiles": ("properties",),
    "segments": ("definition",),
}


def _now_iso() -> str:
    """Return the current UTC time as an RFC 3339 string."""
    return _format_iso(datetime.now(timezone.utc))


# Fractional seconds before the zone (or the end).  Python 3.10's
# ``fromisoformat`` accepts only 3 or 6 digits, so they are padded or cut to 6.
_FRACTION = re.compile(r"\.(\d+)(?=[+-]\d{2}:\d{2}$|$)")


def _parse_iso(value: str) -> datetime:
    """Parse RFC 3339 (``Z`` / ``+hh:mm``, fractional seconds) to aware UTC."""
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    value = _FRACTION.sub(lambda m: "." + (m.group(1) + "000000")[:6], value)
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _try_parse_iso(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        return _parse_iso(value)
    except ValueError:
        return None


def _format_iso(value: datetime) -> str:
    """Format a ``datetime`` as whole-second RFC 3339 with ``Z``."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _subtract_seconds(iso_value: str, seconds: int) -> str:
    if seconds <= 0:
        return iso_value
    return _format_iso(_parse_iso(iso_value) - timedelta(seconds=seconds))


def _add_seconds(iso_value: str, seconds: int) -> str:
    if seconds <= 0:
        return iso_value
    return _format_iso(_parse_iso(iso_value) + timedelta(seconds=seconds))


def _time_windows(start: str, end: str, seconds: int) -> list[dict]:
    """Split ``[start, end)`` into ``seconds``-long windows (the last may be shorter)."""
    windows: list[dict] = []
    cur = start
    while _parse_iso(cur) < _parse_iso(end):
        nxt = _add_seconds(cur, seconds)
        nxt = nxt if _parse_iso(nxt) < _parse_iso(end) else end
        windows.append({"start": cur, "end": nxt})
        cur = nxt
    return windows


def _json_encode_columns(row: dict, columns: tuple[str, ...]) -> dict:
    """Send free-form JSON columns as JSON strings (the schema stores VARIANT).

    Without this the framework would turn nested values into Python
    ``str()`` text, which is not JSON and cannot be parsed later.
    """
    encoded = {
        column: json.dumps(row[column])
        for column in columns
        if row.get(column) is not None and not isinstance(row[column], str)
    }
    return {**row, **encoded} if encoded else row


def _campaign_window_parts(window: dict, channels: tuple[str, ...]) -> list[dict]:
    """The ``campaigns`` partitions for one window: one per channel."""
    return [
        {"channel": channel, "since": window["start"], "until": window["end"]}
        for channel in channels
    ]


def _row_stamp(row: dict, cursor_field: str, label: str) -> datetime:
    """The row's ``cursor_field`` as a datetime; raise if it or the ``id`` is missing.

    Such a row cannot be placed on the cursor, and skipping it would move
    the cursor past a row that is never read, so the read stops instead.
    """
    stamp = _try_parse_iso(row.get(cursor_field))
    if row.get("id") is None:
        raise RuntimeError(f"Klaviyo returned a {label} record without an id; stopping the read")
    if stamp is None:
        raise RuntimeError(
            f"Klaviyo returned {label} record {row['id']!r} without a parsable "
            f"{cursor_field} ({row.get(cursor_field)!r}); stopping the read so the "
            "cursor does not move past it"
        )
    return stamp


def _not_behind(end_offset: dict, saved: dict) -> dict:
    """``end_offset``, but never behind the ``saved`` cursor-walk position.

    A lookback read starts before the saved cursor.  If every row it
    re-reads sits before that cursor (a row at the cursor was updated
    later, say), the cursor would move back; keep the saved position
    instead.  At the same timestamp, keep the ids of both.
    """
    saved_cursor, saved_seen = _cursor_state(saved)
    cursor, seen = _cursor_state(end_offset)
    if not saved_cursor or not cursor:
        return end_offset
    saved_dt, end_dt = _parse_iso(saved_cursor), _parse_iso(cursor)
    if end_dt < saved_dt:
        return {"cursor": saved_cursor, "seen_ids": sorted(saved_seen)}
    if end_dt == saved_dt:
        return {**end_offset, "seen_ids": sorted(seen | saved_seen)}
    return end_offset


def _read_windows_until_limit(
    windows: list[dict], read_window: Callable[[dict], Iterator[dict]], max_records: int
) -> tuple[list[dict], str | None]:
    """Read ``windows`` in order, stopping after the one that reaches ``max_records``.

    Returns the rows and the end of the last window read, or ``None``
    when every window was read.  Each window is read in full, so a batch
    can go over ``max_records`` by up to one window's rows.  Shared by
    the ``events`` and ``campaigns`` single-driver reads.
    """
    rows: list[dict] = []
    for index, window in enumerate(windows):
        rows.extend(read_window(window))
        if len(rows) >= max_records and index < len(windows) - 1:
            return rows, window["end"]
    return rows, None


def _cursor_state(state: dict | None) -> tuple[str | None, frozenset[str]]:
    """Unpack ``(cursor, seen_ids)`` from a cursor-walk offset."""
    state = state or {}
    return state.get("cursor"), frozenset(state.get("seen_ids") or [])


def _lookback_start(
    cursor: str | None, drained: bool, lookback: int, floor: str | None = None
) -> str | None:
    """Where a read after ``cursor`` starts: the one lookback rule for every cdc table.

    After a read that reached the init time (``drained``), the next one
    starts ``lookback`` seconds before the cursor (re-read rows merge on
    ``id``), but never before ``floor``.  Otherwise it starts at the
    cursor.
    """
    if not (cursor and drained and lookback > 0):
        return cursor
    start = _subtract_seconds(cursor, lookback)
    if floor and _parse_iso(start) < _parse_iso(floor):
        return floor
    return start


def _lookback_state(state: dict, lookback: int) -> dict:
    """The walk state to read from: ``lookback`` seconds back when drained."""
    cursor = state.get("cursor")
    start = _lookback_start(cursor, bool(state.get("drained")), lookback)
    if start == cursor:
        return state
    return {"cursor": start}


def _parse_lookback(table_options: dict[str, str], default: int) -> int:
    """``lookback_seconds`` (0 turns it off); a bad value raises naming it."""
    return parse_int_option(table_options, "lookback_seconds", default, allow_zero=True)


def _next_cursor_state(new_rows: list[dict], cursor_field: str, state: dict | None) -> dict:
    """Offset after emitting ``new_rows`` (ascending) on top of ``state``.

    ``{}`` while nothing has been read, so an empty table's offset does
    not change and the read ends at once.
    """
    cursor, seen = _cursor_state(state)
    if new_rows:
        last = new_rows[-1][cursor_field]
        last_dt = _parse_iso(last)
        at_last = {r["id"] for r in new_rows if _parse_iso(r[cursor_field]) == last_dt}
        if cursor is not None and _parse_iso(cursor) == last_dt:
            at_last |= seen
        cursor, seen = last, frozenset(at_last)
        if len(seen) > SEEN_IDS_WARN_THRESHOLD:
            _LOG.warning(
                "%d records share cursor timestamp %s; the offset keeps all their ids "
                "so none is lost or repeated, but it grows with that count",
                len(seen),
                cursor,
            )
    if cursor is None:
        return {}
    return {"cursor": cursor, "seen_ids": sorted(seen)}


class KlaviyoLakeflowConnect(LakeflowConnect, SupportsPartitionedStream):
    """LakeflowConnect implementation for Klaviyo.

    Connection options:
        api_key       (required, secret) — Klaviyo private API key
                      (prefix ``pk_``).
        api_revision  (optional, default ``2026-07-15``) — API revision
                      sent as the ``revision`` header.

    Per-table options (read from ``table_options`` per call):
        max_records_per_batch — the batch limit for single-driver reads
                                (default 10,000); events and campaigns
                                stop after the window that reaches it.
        page_size             — page size (clamped to the endpoint max).
        lookback_seconds      — re-read window for every cdc table
                                (profiles, lists, flows, segments,
                                templates, campaigns, events) after a
                                read reaches the init time (default 3600
                                for events, 300 for the others; 0 turns
                                it off).
        window_seconds        — events partition window (default 86400).
        start_timestamp       — events backfill start (default: the
                                account's oldest event).
    """

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)

        api_key = options.get("api_key")
        if not api_key:
            raise ValueError("Klaviyo connector requires 'api_key'")

        self._api_key = api_key
        self._api_revision = options.get("api_revision") or DEFAULT_API_REVISION
        self._campaign_channels = campaign_channels(self._api_revision)

        self._session = requests.Session()
        self._session.headers.update(
            {
                "Authorization": f"Klaviyo-API-Key {self._api_key}",
                "revision": self._api_revision,
                "Accept": "application/json",
            }
        )

        # The init time.  Incremental reads stop at this value so ``Trigger.AvailableNow``
        # converges even on a busy account: once the stream drains to
        # ``_init_ts`` the next ``latest_offset`` / ``read_table`` call
        # returns a stable (no-progress) offset.  A subsequent trigger
        # creates a fresh connector instance with a newer ``_init_ts``
        # and picks up the gap.
        self._init_ts = _now_iso()
        # One pacer per table for the connector's lifetime, so a rate
        # budget (``flows``: 60/m) is not reset between batches.
        self._pacers: dict[str, Any] = {}

    # ------------------------------------------------------------------ #
    # LakeflowConnect interface
    # ------------------------------------------------------------------ #

    def list_tables(self) -> list[str]:
        return list(SUPPORTED_TABLES)

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        if table_name not in TABLE_SCHEMAS:
            raise ValueError(f"Unsupported table: {table_name!r}")
        return TABLE_SCHEMAS[table_name]

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        if table_name not in TABLE_METADATA:
            raise ValueError(f"Unsupported table: {table_name!r}")
        return TABLE_METADATA[table_name]

    def read_table(
        self,
        table_name: str,
        start_offset: dict,
        table_options: dict[str, str],
    ) -> tuple[Iterator[dict], dict]:
        if table_name not in SUPPORTED_TABLES:
            raise ValueError(f"Unsupported table: {table_name!r}")

        start_offset = start_offset or {}
        table_options = table_options or {}

        if table_name == "metrics":
            return self._read_snapshot_table(table_name, table_options)
        if table_name == "campaigns":
            self._require_channel_campaigns()
            return self._read_campaigns(start_offset, table_options)
        if table_name == "events":
            return self._read_events(start_offset, table_options)
        # All remaining tables share the same paginated incremental
        # pattern with a cursor-bearing filter.
        return self._read_incremental(table_name, start_offset, table_options)

    # ------------------------------------------------------------------ #
    # SupportsPartitionedStream
    # ------------------------------------------------------------------ #

    def is_partitioned(self, table_name: str) -> bool:
        """Return True only for tables that benefit from parallel reads.

        * ``events`` — XL rate limit (350/s), high volume, supports
          ``greater-or-equal(datetime,...) AND less-than(datetime,...)``
          which we use to split the cursor range into windows.
        * ``campaigns`` — split by 30-day ``updated_at`` window and by
          channel (the API requires a ``messages.channel`` filter; see
          ``campaign_channels``); each partition is one window of one
          channel.

        Every other table falls back to the single-driver
        ``read_table`` path: their per-second budgets are too low to
        benefit from parallelism (lists/segments allow 10 per page;
        metrics is a snapshot lookup), or they have strict rate limits
        (flows: 3/s).
        """
        return table_name in PARTITIONED_TABLES

    def latest_offset(
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None = None,
    ) -> dict:
        """End offset for the next microbatch.

        ``campaigns``: see :meth:`_campaigns_end_offset`.  ``events``:
        see :meth:`_events_end_offset`.
        """
        if table_name not in PARTITIONED_TABLES:
            raise NotImplementedError(f"Table '{table_name}' does not support partitioned reads")
        if table_name == "campaigns":
            self._require_channel_campaigns()
            return self._campaigns_end_offset(table_options or {}, start_offset)
        return self._events_end_offset(table_options or {}, start_offset)

    def get_partitions(  # type: ignore[override]
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None = None,
        end_offset: dict | None = None,
    ) -> list[dict]:
        """Split a streaming offset range into per-executor partitions.

        * ``events`` — split ``[read start, end cursor)`` into
          ``window_seconds`` windows, where the read start is the saved
          cursor (minus the lookback once drained) or the first start;
          each window ``[start, end)`` is one partition, queried with
          ``greater-or-equal``/``less-than`` filters.
        * ``campaigns`` — one partition per ``updated_at`` window and
          channel (the API requires a channel filter).

        For all other tables, partitioned streaming is opted out via
        ``is_partitioned``.  A batch read (no offsets) still calls this
        method, so it returns one ``whole_table`` partition, which
        ``read_partition`` reads through the framework's
        ``read_whole_table``.  A streaming call (with offsets) raises,
        so the bug surfaces.
        """
        if table_name not in PARTITIONED_TABLES:
            if start_offset is None and end_offset is None:
                # A batch read: one partition that reads the whole table
                # through read_table (no "get_partitions failed" fallback).
                return [{"whole_table": table_name}]
            raise NotImplementedError(f"Table '{table_name}' does not support partitioned reads")

        table_options = table_options or {}

        if table_name == "campaigns":
            self._require_channel_campaigns()
            return self._campaigns_partitions(table_options, start_offset, end_offset)

        # events — time-window split.
        return self._events_partitions(table_options, start_offset, end_offset)

    def read_partition(  # type: ignore[override]
        self,
        table_name: str,
        partition: dict,
        table_options: dict[str, str],
    ) -> Iterator[dict]:
        """Stream one partition's records page by page (runs on an executor)."""
        if partition.get("whole_table") == table_name:
            return read_whole_table(self, table_name, table_options or {})
        if table_name not in PARTITIONED_TABLES:
            raise NotImplementedError(f"Table '{table_name}' does not support partitioned reads")

        table_options = table_options or {}

        if table_name == "events":
            return self._read_events_partition(partition, table_options)
        # campaigns
        self._require_channel_campaigns()
        return self._read_campaigns_partition(partition, table_options)

    def batch_read_follows_offsets(self, table_name: str, table_options: dict[str, str]) -> bool:
        """A batch read of any incremental table follows the offsets to the end.

        Otherwise a direct ``spark.read`` would stop after the batch
        limit: for the cursor-walk tables always, and for ``events`` /
        ``campaigns`` when the framework falls back to ``read_table``
        (``get_partitions`` failed).  Every reader returns its start
        offset once it reaches the init time, so following the offsets
        ends.
        """
        return table_name in CURSOR_WALK_TABLES or table_name in PARTITIONED_TABLES

    # ================================================================== #
    # Snapshot tables (metrics)
    # ================================================================== #

    def _read_snapshot_table(
        self, table_name: str, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Full-refresh paginated read, streamed page by page (``metrics``)."""
        url = f"{BASE_URL}/{table_name}/"
        params = self._initial_params(table_name, table_options)
        rows = (flatten_record(raw) for raw in paginate_get(self._session, url, params, table_name))
        return rows, {}

    # ================================================================== #
    # Shared cursor walk (all incremental single-driver reads)
    # ================================================================== #

    def _walk_cursor(  # pylint: disable=too-many-arguments
        self,
        *,
        url: str,
        params: dict[str, str],
        label: str,
        cursor_field: str,
        state: dict | None,
        max_records: int,
        transform: Callable[[dict], dict],
    ) -> tuple[list[dict], dict, bool]:
        """Walk pages oldest first; return ``(rows, next_state, drained)``.

        Emits rows after the stored cursor (plus rows at the cursor
        timestamp whose ``id`` was not yet emitted) and before the init
        time, stopping after ``max_records`` rows.  Rows come back oldest
        first, so the walk stops at the first row at or past the init
        time instead of reading the remaining pages.  ``drained`` is True
        unless the walk stopped at ``max_records``.
        """
        cursor, seen = _cursor_state(state)
        cursor_dt = _parse_iso(cursor) if cursor else None
        init_dt = _parse_iso(self._init_ts)
        rows: list[dict] = []
        drained = True
        pacer = self._pacer(label)
        for raw in paginate_get(self._session, url, params, label, pacer=pacer):
            row = transform(raw)
            stamp = _row_stamp(row, cursor_field, label)
            if stamp >= init_dt:
                break
            if cursor_dt is not None and stamp < cursor_dt:
                continue
            if stamp == cursor_dt and row["id"] in seen:
                continue
            if rows and stamp < _parse_iso(rows[-1][cursor_field]):
                raise RuntimeError(f"Klaviyo returned {label} out of {cursor_field} order")
            rows.append(row)
            if len(rows) >= max_records:
                drained = False
                break
        _LOG.info(
            "Read %d %s rows after cursor %s (init time %s)",
            len(rows),
            label,
            cursor,
            self._init_ts,
        )
        return rows, _next_cursor_state(rows, cursor_field, state), drained

    def _cursor_filter(self, table_name: str, lower: str | None) -> list[str]:
        """Server-side filter parts: a superset of the rows still needed.

        ``greater-than``-only tables get a bound one second below
        ``lower`` (whole-second precision); the rest ``greater-or-equal``.
        """
        if not lower:
            return []
        field = CURSOR_FIELD[table_name]
        bound_dt = _parse_iso(lower).replace(microsecond=0)
        if table_name in GREATER_THAN_ONLY_TABLES:
            return [f"greater-than({field},{_format_iso(bound_dt - _ONE_SECOND)})"]
        return [f"greater-or-equal({field},{_format_iso(bound_dt)})"]

    def _max_records(self, table_options: dict[str, str]) -> int:
        return parse_int_option(
            table_options, "max_records_per_batch", DEFAULT_MAX_RECORDS_PER_BATCH
        )

    # ================================================================== #
    # Generic CDC reader (profiles, lists, flows, segments, templates)
    # ================================================================== #

    def _read_incremental(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Single-driver incremental read for the single-cursor tables.

        After a read that reached the init time (``drained``), the next
        instance re-reads ``lookback_seconds`` before the cursor, so a row
        stamped before that read but visible only after it is still read;
        re-read rows merge on ``id``.  A drained offset is returned
        unchanged on the instance that wrote it (``until`` is its init
        time), so a read converges without repeating rows.  A capped
        backfill (not drained) has no lookback.
        """
        lookback = _parse_lookback(table_options, LATE_UPDATE_DEFAULT_LOOKBACK_SECONDS)
        if lookback > CURSOR_WALK_MAX_LOOKBACK_SECONDS:
            raise ValueError(
                f"Table option 'lookback_seconds' ({lookback}) must be at most "
                f"{CURSOR_WALK_MAX_LOOKBACK_SECONDS} seconds (7 days) for {table_name}"
            )
        until = start_offset.get("until")
        if start_offset.get("drained") and until and _parse_iso(until) >= _parse_iso(self._init_ts):
            return iter([]), start_offset
        state = _lookback_state(start_offset, lookback)
        cursor, _ = _cursor_state(state)
        params = self._initial_params(table_name, table_options)
        params["sort"] = CURSOR_FIELD[table_name]
        filters = self._cursor_filter(table_name, cursor)
        if filters:
            params["filter"] = ",".join(filters)
        rows, end_offset, drained = self._walk_cursor(
            url=f"{BASE_URL}/{table_name}/",
            params=params,
            label=table_name,
            cursor_field=CURSOR_FIELD[table_name],
            state=state,
            max_records=self._max_records(table_options),
            transform=lambda raw: _json_encode_columns(
                flatten_record(raw), VARIANT_COLUMNS.get(table_name, ())
            ),
        )
        saved = {k: v for k, v in start_offset.items() if k in ("cursor", "seen_ids")}
        if not rows:
            # Nothing new: keep the saved position, never the lookback start.
            end_offset = saved
        elif drained:
            # A re-read that reached the init time never ends behind the
            # saved cursor.  A capped one may: the next batch walks on
            # from there (no lookback) and passes it again.
            end_offset = _not_behind(end_offset, saved)
        if drained and end_offset:
            # ``until`` is this instance's init time.  A replay of this
            # batch on a new instance (after a restart) re-reads the
            # lookback and so cannot land exactly on this offset; the
            # framework then logs a replay warning
            # (``lakeflow_datasource.py``).  That is expected: the repeated
            # rows merge on ``id``.
            end_offset = {**end_offset, "drained": True, "until": self._init_ts}
        return iter(rows), end_offset

    # ================================================================== #
    # Events
    # ================================================================== #

    @staticmethod
    def _event_row(raw: dict) -> dict:
        flat = {
            **flatten_record(raw),
            "profile_id": relationship_id(raw, "profile"),
            "metric_id": relationship_id(raw, "metric"),
        }
        return _json_encode_columns(flat, ("event_properties",))

    def _events_lookback(self, table_options: dict[str, str]) -> int:
        return _parse_lookback(table_options, EVENTS_DEFAULT_LOOKBACK_SECONDS)

    def _validate_events_options(self, table_options: dict[str, str]) -> None:
        """Parse every events option up front, so a bad value fails on any read.

        A lookback of 500 windows or more could not fit in one microbatch
        (the read would never move forward), so it is rejected.
        """
        lookback = self._events_lookback(table_options)
        window = self._events_window_seconds(table_options)
        self._max_records(table_options)
        self._events_start_timestamp(table_options)
        if lookback >= window * EVENTS_MAX_WINDOWS_PER_BATCH:
            raise ValueError(
                f"Table option 'lookback_seconds' ({lookback}) must be less than "
                f"{EVENTS_MAX_WINDOWS_PER_BATCH} windows of 'window_seconds' ({window})"
            )

    @staticmethod
    def _events_start_timestamp(table_options: dict[str, str]) -> str | None:
        """``start_timestamp`` as whole-second RFC 3339, or None; a bad value raises."""
        raw = (table_options.get("start_timestamp") or "").strip()
        if not raw:
            return None
        parsed = _try_parse_iso(raw)
        if parsed is None:
            raise ValueError(f"Table option 'start_timestamp' is not an ISO 8601 time: {raw!r}")
        return _format_iso(parsed)

    def _events_window_seconds(self, table_options: dict[str, str]) -> int:
        return parse_int_option(table_options, "window_seconds", EVENTS_DEFAULT_WINDOW_SECONDS)

    def _events_first_start(self, table_options: dict[str, str]) -> str | None:
        """Where a first events read starts: ``start_timestamp`` or the oldest event."""
        return self._events_start_timestamp(table_options) or self._oldest_event_datetime()

    def _oldest_event_datetime(self) -> str | None:
        """One request for the account's oldest event (cached per instance)."""
        if not hasattr(self, "_oldest_event"):
            params = {"sort": "datetime", "page[size]": "1"}
            first = next(
                iter(paginate_get(self._session, f"{BASE_URL}/events/", params, "events")), None
            )
            raw = flatten_record(first).get("datetime") if first else None
            parsed = _try_parse_iso(raw)
            # Whole-second ``Z`` form, like every other window boundary; the
            # floor only moves the start earlier, and rows before the real
            # start are still skipped by the window check.
            self._oldest_event = _format_iso(parsed) if parsed else None
        return self._oldest_event

    def _events_read_start(
        self, table_options: dict[str, str], start_offset: dict | None
    ) -> str | None:
        """Start of the events range to read after ``start_offset``.

        The offset cursor, moved back by ``lookback_seconds`` when the
        previous read reached the init time (CDC merge on ``id``); with no
        offset, ``start_timestamp`` or the oldest event.
        """
        cursor = (start_offset or {}).get("cursor")
        if not cursor:
            return self._events_first_start(table_options)
        # Never re-read before the start the user set.
        return _lookback_start(
            cursor,
            bool((start_offset or {}).get("drained")),
            self._events_lookback(table_options),
            floor=self._events_start_timestamp(table_options),
        )

    def _events_end_offset(self, table_options: dict[str, str], start_offset: dict | None) -> dict:
        """End offset of the next events batch, shared by both read paths.

        The init time, or the end of ``EVENTS_MAX_WINDOWS_PER_BATCH``
        windows counted from the read start (after the lookback), so a
        long backfill spans batches and no batch exceeds 500 windows.
        ``drained`` marks an offset at the init time.  An offset already
        there is returned unchanged, so ``Trigger.AvailableNow`` ends.
        """
        self._validate_events_options(table_options)
        cursor = (start_offset or {}).get("cursor")
        if cursor and _parse_iso(cursor) >= _parse_iso(self._init_ts):
            return {"cursor": cursor, "drained": True}
        start = self._events_read_start(table_options, start_offset)
        if start is None:
            # No events and no start_timestamp: plan nothing, as
            # ``_read_events`` does, so the next run looks for the oldest
            # event again instead of committing the init time.
            return dict(start_offset or {})
        end = self._init_ts
        window = self._events_window_seconds(table_options)
        # The lookback is shorter than 500 windows (validated), so this
        # limit is always past the cursor: every batch moves on.
        limit = _add_seconds(start, window * EVENTS_MAX_WINDOWS_PER_BATCH)
        if _parse_iso(limit) < _parse_iso(end):
            end = limit
        return {"cursor": end, "drained": end == self._init_ts}

    def _events_windows(self, table_options: dict[str, str], start: str, end: str) -> list[dict]:
        """Split ``[start, end)`` into ``window_seconds`` windows."""
        return _time_windows(start, end, self._events_window_seconds(table_options))

    def _read_events(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Single-driver events read: the streaming windows, read in order.

        Uses the same offset and windows as the partitioned path.  Stops
        after the window that reaches ``max_records_per_batch`` (rows
        re-read by the lookback count too, so a batch stays bounded) and
        returns that window's end as the offset.
        """
        end_offset = self._events_end_offset(table_options, start_offset)
        start = self._events_read_start(table_options, start_offset)
        if end_offset == start_offset or start is None:
            return iter([]), start_offset
        if not start_offset:
            # A first read (the batch fallback when get_partitions raised):
            # the whole history follows through the offsets, so fail now on
            # the same window count get_partitions rejects.
            self._check_batch_window_count(table_options, start, self._init_ts)
        rows, stopped_at = _read_windows_until_limit(
            self._events_windows(table_options, start, end_offset["cursor"]),
            lambda window: self._read_events_partition(window, table_options),
            self._max_records(table_options),
        )
        if stopped_at is not None:
            return iter(rows), {"cursor": stopped_at, "drained": False}
        return iter(rows), end_offset

    def _events_partitions(
        self, table_options: dict[str, str], start_offset: dict | None, end_offset: dict | None
    ) -> list[dict]:
        """Windows for one events microbatch (or a whole batch read).

        Streaming: the same windows ``read_table`` would read for
        ``start_offset``, up to ``end_offset``.  Batch (no offsets): the
        whole history up to the init time.
        """
        self._validate_events_options(table_options)
        if start_offset is not None and end_offset is not None and start_offset == end_offset:
            return []
        start = self._events_read_start(table_options, start_offset)
        if start is None:
            return []
        end = (end_offset or {}).get("cursor") or self._init_ts
        if start_offset is None and end_offset is None:
            self._check_batch_window_count(table_options, start, end)
        return self._events_windows(table_options, start, end)

    def _check_batch_window_count(
        self, table_options: dict[str, str], start: str, end: str
    ) -> None:
        """Raise before planning more than ``EVENTS_MAX_BATCH_WINDOWS`` windows.

        Counted arithmetically, so a tiny ``window_seconds`` over a long
        history fails at once instead of building millions of partitions.
        """
        window = self._events_window_seconds(table_options)
        span = (_parse_iso(end) - _parse_iso(start)).total_seconds()
        count = -(-int(span) // window) if span > 0 else 0
        if count > EVENTS_MAX_BATCH_WINDOWS:
            raise ValueError(
                f"A batch read of events from {start} to {end} would plan {count} windows "
                f"of window_seconds={window}, more than {EVENTS_MAX_BATCH_WINDOWS}. Raise "
                f"'window_seconds' or set a later 'start_timestamp'."
            )

    def _read_events_partition(
        self, partition: dict, table_options: dict[str, str]
    ) -> Iterator[dict]:
        """Stream one events time window (``[start, end)``), page by page.

        The server filter already bounds the window; rows are checked on
        the client too (oldest first: skip before ``start``, stop at
        ``end``), as the other readers do, so the window holds even if the
        filter is not applied.
        """
        params = self._initial_params("events", table_options)
        params["sort"] = CURSOR_FIELD["events"]
        params["filter"] = (
            f"greater-or-equal(datetime,{partition['start']}),"
            f"less-than(datetime,{partition['end']})"
        )
        start_dt, end_dt = _parse_iso(partition["start"]), _parse_iso(partition["end"])
        emitted = 0
        for raw in paginate_get(self._session, f"{BASE_URL}/events/", params, "events"):
            row = self._event_row(raw)
            stamp = _row_stamp(row, "datetime", "events")
            if stamp < start_dt:
                continue
            if stamp >= end_dt:
                break
            emitted += 1
            yield row
        _LOG.info(
            "Read %d events rows in [%s, %s)", emitted, partition["start"], partition["end"]
        )

    # ================================================================== #
    # Campaigns — time windows x channels
    # ================================================================== #

    def _campaign_params(
        self, table_options: dict[str, str], channel: str, since: str | None, until: str
    ) -> dict:
        params = self._initial_params("campaigns", table_options)
        params["sort"] = CURSOR_FIELD["campaigns"]
        filters = [f"equals(messages.channel,'{channel}')"]
        filters += self._cursor_filter("campaigns", since)
        filters.append(f"less-than(updated_at,{until})")
        params["filter"] = ",".join(filters)
        return params

    def _oldest_campaign_updated_at(self) -> str | None:
        """The oldest ``updated_at`` across channels (one request each, cached)."""
        if not hasattr(self, "_oldest_campaign"):
            stamps = []
            for channel in self._campaign_channels:
                params = self._campaign_params({}, channel, None, self._init_ts)
                pages = paginate_get(self._session, f"{BASE_URL}/campaigns/", params, "campaigns")
                first = next(iter(pages), None)
                stamp = flatten_record(first).get("updated_at") if first else None
                if _try_parse_iso(stamp) is not None:
                    stamps.append(stamp)
            # Whole-second ``Z`` form, like every other window boundary
            # (rounded down, so the oldest campaign is still in the window).
            self._oldest_campaign = (
                _format_iso(min(_parse_iso(s) for s in stamps)) if stamps else None
            )
        return self._oldest_campaign

    def _require_channel_campaigns(self) -> None:
        """Raise for a revision whose campaigns have no channel filter.

        From ``OMNICHANNEL_CAMPAIGNS_REVISION`` campaigns are omnichannel
        and the ``messages.channel`` filter this reader needs is gone.
        Checked only on the campaigns paths, so the other tables still
        work on a newer revision.
        """
        if self._api_revision[:10] >= OMNICHANNEL_CAMPAIGNS_REVISION:
            raise ValueError(
                f"Klaviyo api_revision {self._api_revision!r} is not supported for "
                f"campaigns: from {OMNICHANNEL_CAMPAIGNS_REVISION} campaigns are "
                f"omnichannel and have no messages.channel filter, which the campaigns "
                f"reader needs. Use {DEFAULT_API_REVISION} or an earlier revision for "
                f"campaigns; the other tables work on this revision."
            )

    @staticmethod
    def _campaigns_lookback(table_options: dict[str, str]) -> int:
        return _parse_lookback(table_options, LATE_UPDATE_DEFAULT_LOOKBACK_SECONDS)

    def _campaigns_read_start(
        self, table_options: dict[str, str], start_offset: dict | None
    ) -> str | None:
        """Start of the campaigns range to read after ``start_offset``.

        The saved ``cursor``, moved back by ``lookback_seconds`` when the
        previous read reached the init time (CDC merge on ``id``); with no
        offset, the oldest campaign.
        """
        cursor = (start_offset or {}).get("cursor")
        if not cursor:
            return self._oldest_campaign_updated_at()
        return _lookback_start(
            cursor,
            bool((start_offset or {}).get("drained")),
            self._campaigns_lookback(table_options),
        )

    def _campaigns_end_offset(
        self, table_options: dict[str, str], start_offset: dict | None
    ) -> dict:
        """End offset of the next campaigns batch, shared by both read paths.

        The init time, or the end of ``CAMPAIGNS_MAX_WINDOWS_PER_BATCH``
        windows after the read start, so a long history spans batches.
        ``drained`` marks an offset at the init time.  An offset already
        there is returned unchanged, so ``Trigger.AvailableNow`` ends.
        """
        lookback = self._campaigns_lookback(table_options)
        if lookback >= CAMPAIGNS_WINDOW_SECONDS:
            raise ValueError(
                f"Table option 'lookback_seconds' ({lookback}) must be less than one "
                f"campaigns window ({CAMPAIGNS_WINDOW_SECONDS} seconds)"
            )
        cursor = (start_offset or {}).get("cursor")
        if cursor and _parse_iso(cursor) >= _parse_iso(self._init_ts):
            return {"cursor": cursor, "drained": True}
        start = self._campaigns_read_start(table_options, start_offset)
        if start is None:
            return {"cursor": self._init_ts, "drained": True}
        limit = _add_seconds(start, CAMPAIGNS_WINDOW_SECONDS * CAMPAIGNS_MAX_WINDOWS_PER_BATCH)
        end = min(limit, self._init_ts, key=_parse_iso)
        return {"cursor": end, "drained": end == self._init_ts}

    def _campaigns_partitions(
        self, table_options: dict[str, str], start_offset: dict | None, end_offset: dict | None
    ) -> list[dict]:
        """One partition per window and channel, ordered by window.

        Streaming: ``[start cursor, end cursor)``.  Batch (no offsets):
        the whole history up to the init time.
        """
        if start_offset is not None and end_offset is not None and start_offset == end_offset:
            return []
        start = self._campaigns_read_start(table_options or {}, start_offset)
        if start is None:
            return []
        end = (end_offset or {}).get("cursor") or self._init_ts
        return [
            part
            for window in _time_windows(start, end, CAMPAIGNS_WINDOW_SECONDS)
            for part in _campaign_window_parts(window, self._campaign_channels)
        ]

    def _read_campaigns(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Single-driver campaigns read: the streaming partitions, in order.

        Same offset and partitions as the partitioned path.  Stops after
        the window (every channel) that reaches ``max_records_per_batch``
        and returns that window's end as the offset.  A campaign belongs
        to exactly one channel.
        """
        end_offset = self._campaigns_end_offset(table_options, start_offset)
        if end_offset == start_offset:
            return iter([]), start_offset
        start = self._campaigns_read_start(table_options, start_offset)
        if start is None:
            return iter([]), end_offset

        def read_window(window: dict) -> Iterator[dict]:
            for part in _campaign_window_parts(window, self._campaign_channels):
                yield from self._read_campaigns_partition(part, table_options)

        rows, stopped_at = _read_windows_until_limit(
            _time_windows(start, end_offset["cursor"], CAMPAIGNS_WINDOW_SECONDS),
            read_window,
            self._max_records(table_options),
        )
        if stopped_at is not None:
            return iter(rows), {"cursor": stopped_at, "drained": False}
        return iter(rows), end_offset

    def _read_campaigns_partition(
        self, partition: dict, table_options: dict[str, str]
    ) -> Iterator[dict]:
        """Stream one channel's campaigns with ``updated_at`` in ``[since, until)``."""
        channel = partition["channel"]
        since = partition["since"]
        until = partition["until"]
        since_dt, until_dt = _parse_iso(since), _parse_iso(until)
        params = self._campaign_params(table_options, channel, since, until)
        emitted = 0
        for raw in paginate_get(self._session, f"{BASE_URL}/campaigns/", params, "campaigns"):
            row = {**flatten_record(raw), "channel": channel}
            stamp = _row_stamp(row, "updated_at", "campaigns")
            if stamp >= until_dt:
                # Oldest first: every later row is past the window too.
                break
            if stamp < since_dt:
                continue
            emitted += 1
            yield row
        _LOG.info("Read %d %s campaigns rows in [%s, %s)", emitted, channel, since, until)

    # ================================================================== #
    # Helpers
    # ================================================================== #

    def _pacer(self, label: str):
        """The table's pacer (built once per connector instance), or None."""
        if label not in self._pacers:
            self._pacers[label] = make_pacer(label)
        return self._pacers[label]

    def _initial_params(self, table_name: str, table_options: dict[str, str]) -> dict[str, str]:
        """Return ``page[size]`` (clamped to the endpoint max) when supported.

        ``metrics`` and ``campaigns`` rejected ``page[size]`` with HTTP 400
        on revision 2024-10-15 (``MAX_PAGE_SIZE`` 0), so it is omitted and
        the server default applies; ``page[cursor]`` still paginates.
        """
        max_size = MAX_PAGE_SIZE.get(table_name, 100)
        if max_size <= 0:
            if table_options.get("page_size") not in (None, ""):
                parse_int_option(table_options, "page_size", 1)
                _LOG.warning(
                    "page_size has no effect on %s: Klaviyo rejects page[size] there, "
                    "so the server default page size applies",
                    table_name,
                )
            return {}
        requested = parse_int_option(table_options, "page_size", max_size)
        if requested > max_size:
            _LOG.warning(
                "page_size=%d is more than the %s maximum of %d; using %d",
                requested,
                table_name,
                max_size,
                max_size,
            )
            requested = max_size
        return {"page[size]": str(requested)}
