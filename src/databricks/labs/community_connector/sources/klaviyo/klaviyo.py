"""Klaviyo Lakeflow connector.

Implements ``LakeflowConnect`` against the Klaviyo JSON:API for eight
tables: profiles, events, lists, campaigns, metrics, flows, segments,
templates.  See ``klaviyo_api_doc.md`` for endpoint details.

Incremental reads go oldest first from the stored cursor up to the
init-time cap.  The offset holds the cursor timestamp plus the ``id``s
already emitted at exactly that timestamp, so a batch can stop anywhere
(``max_records_per_batch``, default 10,000) without losing or repeating
rows that share a timestamp.  Timestamps are compared as datetimes.

``events`` is CDC: after a read reaches the cap, the next re-reads
``lookback_seconds`` (default 3600) before the cursor to catch events
recorded late with a back-dated ``datetime``; re-read rows merge on
``id``.  ``events`` (time windows, at most 500 per microbatch) and
``campaigns`` (one partition per channel) use
``SupportsPartitionedStream``; other tables use ``read_table``.

Records ``{type, id, attributes, relationships}`` are flattened to
``{id, type, ...attributes}`` so primary keys are flat columns.
"""

import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterator

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import (
    LakeflowConnect,
    SupportsPartitionedStream,
)
from databricks.labs.community_connector.sources.klaviyo.klaviyo_schemas import (
    CAMPAIGN_CHANNELS,
    CURSOR_FIELD,
    DEFAULT_MAX_RECORDS_PER_BATCH,
    EVENTS_DEFAULT_LOOKBACK_SECONDS,
    EVENTS_DEFAULT_WINDOW_SECONDS,
    EVENTS_MAX_WINDOWS_PER_BATCH,
    GREATER_THAN_ONLY_TABLES,
    MAX_PAGE_SIZE,
    SORT_FIELD,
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
DEFAULT_API_REVISION = "2024-10-15"
_ONE_SECOND = timedelta(seconds=1)


def _now_iso() -> str:
    """Return the current UTC time as an RFC 3339 string."""
    return _format_iso(datetime.now(timezone.utc))


def _parse_iso(value: str) -> datetime:
    """Parse RFC 3339 (``Z`` / ``+hh:mm``, fractional seconds) to aware UTC."""
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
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


def _cursor_state(state: dict | None) -> tuple[str | None, frozenset[str], bool]:
    """Unpack ``(cursor, seen_ids, drained)`` from a cursor offset."""
    state = state or {}
    return state.get("cursor"), frozenset(state.get("seen_ids") or []), bool(state.get("drained"))


def _next_cursor_state(
    new_rows: list[dict], cursor_field: str, state: dict | None, drained: bool
) -> dict:
    """Offset after emitting ``new_rows`` (ascending) on top of ``state``."""
    cursor, seen, _ = _cursor_state(state)
    if new_rows:
        last = new_rows[-1][cursor_field]
        last_dt = _parse_iso(last)
        at_last = {r["id"] for r in new_rows if _parse_iso(r[cursor_field]) == last_dt}
        if cursor is not None and _parse_iso(cursor) == last_dt:
            at_last |= seen
        cursor, seen = last, frozenset(at_last)
    out: dict[str, Any] = {"drained": drained}
    if cursor is not None:
        out["cursor"] = cursor
        out["seen_ids"] = sorted(seen)
    return out


class KlaviyoLakeflowConnect(LakeflowConnect, SupportsPartitionedStream):
    """LakeflowConnect implementation for Klaviyo.

    Connection options:
        api_key       (required, secret) — Klaviyo private API key
                      (prefix ``pk_``).
        api_revision  (optional, default ``2024-10-15``) — API revision
                      sent as the ``revision`` header.

    Per-table options (read from ``table_options`` per call):
        max_records_per_batch — single-driver batch cap (default 10,000);
                                partitioned events use window_seconds.
        page_size             — page size (clamped to the endpoint max).
        lookback_seconds      — events late-arrival re-read window
                                (default 3600; 0 turns it off).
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

        self._session = requests.Session()
        self._session.headers.update(
            {
                "Authorization": f"Klaviyo-API-Key {self._api_key}",
                "revision": self._api_revision,
                "Accept": "application/json",
            }
        )

        # Admission-control cap.  CDC and append tables cap their
        # returned cursor at this value so ``Trigger.AvailableNow``
        # converges even on a busy account: once the stream drains to
        # ``_init_ts`` the next ``latest_offset`` / ``read_table`` call
        # returns a stable (no-progress) offset.  A subsequent trigger
        # creates a fresh connector instance with a newer ``_init_ts``
        # and picks up the gap.
        self._init_ts = _now_iso()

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
            return self._read_campaigns(start_offset, table_options)
        if table_name == "events":
            return self._read_events_single(start_offset, table_options)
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
        * ``campaigns`` — the required ``messages.channel`` filter on
          revision 2024-10-15 only accepts ``email`` and ``sms`` (see
          ``CAMPAIGN_CHANNELS`` for the live-verified set), so this is
          a two-way partition; each executor handles one channel's
          cursor-paginated walk.

        Every other table falls back to the single-driver
        ``read_table`` path: their per-second budgets are too low to
        benefit from parallelism (lists/segments cap at 10/page;
        metrics is a snapshot lookup), or they have strict rate limits
        (flows: 3/s).
        """
        return table_name in {"events", "campaigns"}

    def latest_offset(
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None = None,
    ) -> dict:
        """End offset for the next microbatch.

        ``campaigns``: the init cap.  ``events``: the cap, or the end of
        ``EVENTS_MAX_WINDOWS_PER_BATCH`` windows after the start if that
        comes first, so a long backfill spans microbatches instead of
        stopping early.  ``drained`` marks an offset at the cap.
        """
        if table_name == "campaigns":
            return {"cap": self._init_ts}
        options = table_options or {}
        start = self._events_start(options, start_offset)
        end = self._init_ts
        if start is not None:
            limit = _add_seconds(
                start, self._events_window_seconds(options) * EVENTS_MAX_WINDOWS_PER_BATCH
            )
            if _parse_iso(limit) < _parse_iso(end):
                end = limit
        return {"cursor": end, "drained": end == self._init_ts}

    def get_partitions(  # type: ignore[override]
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None = None,
        end_offset: dict | None = None,
    ) -> list[dict]:
        """Split a streaming offset range into per-executor partitions.

        * ``events`` — split the ``(start_cursor, end_cursor]`` time
          range into fixed-size windows; each window is one partition
          and ``read_partition`` queries it via
          ``greater-or-equal``/``less-than`` filters.
        * ``campaigns`` — emit one partition per channel value.  Each
          partition carries its per-channel start cursor.

        For all other tables, partitioned streaming is opted out via
        ``is_partitioned``; this method should not be called, but if
        the framework does invoke it we raise so the bug surfaces.
        """
        if table_name not in {"events", "campaigns"}:
            raise NotImplementedError(f"Table '{table_name}' does not support partitioned reads")

        table_options = table_options or {}

        if table_name == "campaigns":
            return self._campaigns_partitions(start_offset, end_offset)

        # events — time-window split.
        return self._events_partitions(table_options, start_offset, end_offset)

    def read_partition(  # type: ignore[override]
        self,
        table_name: str,
        partition: dict,
        table_options: dict[str, str],
    ) -> Iterator[dict]:
        """Stream one partition's records page by page (runs on an executor)."""
        if table_name not in {"events", "campaigns"}:
            raise NotImplementedError(f"Table '{table_name}' does not support partitioned reads")

        table_options = table_options or {}

        if table_name == "events":
            return self._read_events_partition(partition, table_options)
        # campaigns
        return self._read_campaigns_partition(partition, table_options)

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
        lookback_seconds: int = 0,
    ) -> tuple[list[dict], dict]:
        """Walk pages oldest first; return ``(rows, next_state)``.

        Emits rows after the stored cursor (plus rows at the cursor
        timestamp whose ``id`` was not yet emitted) and before the init
        cap, stopping after ``max_records`` new rows.  When the previous
        read had drained to the cap and ``lookback_seconds`` is set,
        rows in the lookback window before the cursor are re-emitted
        too (merged on ``id``; they don't count toward the cap).
        """
        cursor, seen, was_drained = _cursor_state(state)
        cursor_dt = _parse_iso(cursor) if cursor else None
        lookback_dt = (
            cursor_dt - timedelta(seconds=lookback_seconds)
            if cursor_dt is not None and was_drained and lookback_seconds > 0
            else None
        )
        init_dt = _parse_iso(self._init_ts)
        rows: list[dict] = []
        new_rows: list[dict] = []
        pacer = make_pacer(label)
        for raw in paginate_get(self._session, url, params, label, pacer=pacer):
            row = transform(raw)
            stamp = _try_parse_iso(row.get(cursor_field))
            if stamp is None or row.get("id") is None:
                _LOG.warning(
                    "Skipping %s record without %s/id: %s", label, cursor_field, row.get("id")
                )
                continue
            if stamp >= init_dt:
                continue
            if cursor_dt is not None and stamp < cursor_dt:
                if lookback_dt is not None and stamp >= lookback_dt:
                    rows.append(row)
                continue
            if stamp == cursor_dt and row["id"] in seen:
                continue
            if new_rows and stamp < _parse_iso(new_rows[-1][cursor_field]):
                raise RuntimeError(f"Klaviyo returned {label} out of {cursor_field} order")
            rows.append(row)
            new_rows.append(row)
            if len(new_rows) >= max_records:
                return rows, _next_cursor_state(new_rows, cursor_field, state, drained=False)
        return rows, _next_cursor_state(new_rows, cursor_field, state, drained=True)

    def _cursor_filter(self, table_name: str, cursor: str | None, lower: str | None) -> list[str]:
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
        del cursor
        return [f"greater-or-equal({field},{_format_iso(bound_dt)})"]

    def _max_records(self, table_options: dict[str, str]) -> int:
        return parse_int_option(
            table_options, "max_records_per_batch", DEFAULT_MAX_RECORDS_PER_BATCH
        )

    def _finish(self, rows: list[dict], start_offset: dict, end_offset: dict):
        if not rows and end_offset == start_offset:
            return iter([]), start_offset
        return iter(rows), end_offset

    # ================================================================== #
    # Generic CDC reader (profiles, lists, flows, segments, templates)
    # ================================================================== #

    def _read_incremental(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Single-driver incremental read for the single-cursor tables."""
        cursor, _, _ = _cursor_state(start_offset)
        params = self._initial_params(table_name, table_options)
        params["sort"] = SORT_FIELD[table_name]
        filters = self._cursor_filter(table_name, cursor, cursor)
        if filters:
            params["filter"] = ",".join(filters)
        rows, end_offset = self._walk_cursor(
            url=f"{BASE_URL}/{table_name}/",
            params=params,
            label=table_name,
            cursor_field=CURSOR_FIELD[table_name],
            state=start_offset,
            max_records=self._max_records(table_options),
            transform=flatten_record,
        )
        return self._finish(rows, start_offset, end_offset)

    # ================================================================== #
    # Events
    # ================================================================== #

    @staticmethod
    def _event_row(raw: dict) -> dict:
        flat = flatten_record(raw)
        flat["profile_id"] = relationship_id(raw, "profile")
        flat["metric_id"] = relationship_id(raw, "metric")
        props = flat.get("event_properties")
        if props is not None and not isinstance(props, str):
            flat["event_properties"] = json.dumps(props)
        return flat

    def _events_lookback(self, table_options: dict[str, str]) -> int:
        return parse_int_option(
            table_options, "lookback_seconds", EVENTS_DEFAULT_LOOKBACK_SECONDS, allow_zero=True
        )

    def _events_window_seconds(self, table_options: dict[str, str]) -> int:
        return parse_int_option(table_options, "window_seconds", EVENTS_DEFAULT_WINDOW_SECONDS)

    def _events_start(self, table_options: dict[str, str], start_offset: dict | None) -> str | None:
        """Where an events read starts: offset cursor, ``start_timestamp``, or oldest event."""
        cursor = (start_offset or {}).get("cursor")
        if cursor:
            return cursor
        return table_options.get("start_timestamp") or self._oldest_event_datetime()

    def _oldest_event_datetime(self) -> str | None:
        """One request for the account's oldest event (cached per instance)."""
        if not hasattr(self, "_oldest_event"):
            params = {"sort": "datetime", "page[size]": "1"}
            first = next(
                iter(paginate_get(self._session, f"{BASE_URL}/events/", params, "events")), None
            )
            self._oldest_event = flatten_record(first).get("datetime") if first else None
        return self._oldest_event

    def _read_events_single(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Single-driver events read (used when partitioning is off)."""
        cursor, _, drained = _cursor_state(start_offset)
        lookback = self._events_lookback(table_options)
        lower = cursor or table_options.get("start_timestamp")
        if cursor and drained and lookback:
            lower = _subtract_seconds(cursor, lookback)
        params = self._initial_params("events", table_options)
        params["sort"] = SORT_FIELD["events"]
        filters = self._cursor_filter("events", cursor, lower)
        filters.append(f"less-than(datetime,{self._init_ts})")
        params["filter"] = ",".join(filters)
        rows, end_offset = self._walk_cursor(
            url=f"{BASE_URL}/events/",
            params=params,
            label="events",
            cursor_field="datetime",
            state=start_offset if cursor else {"cursor": None},
            max_records=self._max_records(table_options),
            transform=self._event_row,
            lookback_seconds=lookback,
        )
        if not cursor and table_options.get("start_timestamp"):
            rows = [
                r
                for r in rows
                if _parse_iso(r["datetime"]) >= _parse_iso(table_options["start_timestamp"])
            ]
        return self._finish(rows, start_offset, end_offset)

    def _events_partitions(
        self, table_options: dict[str, str], start_offset: dict | None, end_offset: dict | None
    ) -> list[dict]:
        """Split the events range into ``window_seconds`` windows.

        Streaming: ``[start, end_offset)``, widened back by the lookback
        when the previous microbatch reached the cap (CDC merge).  Batch
        (no offsets): the whole history up to the cap.
        """
        start = self._events_start(table_options, start_offset)
        if start is None:
            return []
        end = (end_offset or {}).get("cursor") or self._init_ts
        if start_offset is not None and end_offset is not None and start_offset == end_offset:
            return []
        if (start_offset or {}).get("drained"):
            start = _subtract_seconds(start, self._events_lookback(table_options))
        window = self._events_window_seconds(table_options)
        partitions: list[dict] = []
        cur = start
        while _parse_iso(cur) < _parse_iso(end):
            nxt = _add_seconds(cur, window)
            nxt = nxt if _parse_iso(nxt) < _parse_iso(end) else end
            partitions.append({"start": cur, "end": nxt})
            cur = nxt
        return partitions

    def _read_events_partition(
        self, partition: dict, table_options: dict[str, str]
    ) -> Iterator[dict]:
        """Stream one events time window (``[start, end)``), page by page."""
        params = self._initial_params("events", table_options)
        params["sort"] = SORT_FIELD["events"]
        params["filter"] = (
            f"greater-or-equal(datetime,{partition['start']}),less-than(datetime,{partition['end']})"
        )
        for raw in paginate_get(self._session, f"{BASE_URL}/events/", params, "events"):
            yield self._event_row(raw)

    # ================================================================== #
    # Campaigns — channel fan-out
    # ================================================================== #

    def _campaign_params(
        self, table_options: dict[str, str], channel: str, lower: str | None
    ) -> dict:
        params = self._initial_params("campaigns", table_options)
        params["sort"] = SORT_FIELD["campaigns"]
        filters = [f"equals(messages.channel,'{channel}')"]
        filters += self._cursor_filter("campaigns", lower, lower)
        filters.append(f"less-than(updated_at,{self._init_ts})")
        params["filter"] = ",".join(filters)
        return params

    def _read_campaigns(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Single-driver campaigns read: one cursor walk per channel.

        Offset: ``{"channels": {channel: cursor_state}}``.  The cap is
        shared across channels; a channel left unread this batch keeps
        its state.  A campaign belongs to exactly one channel.
        """
        remaining = self._max_records(table_options)
        channels = dict((start_offset or {}).get("channels") or {})
        rows: list[dict] = []
        for channel in CAMPAIGN_CHANNELS:
            if remaining <= 0:
                break
            state = channels.get(channel)
            cursor, _, _ = _cursor_state(state)
            channel_rows, channels[channel] = self._walk_cursor(
                url=f"{BASE_URL}/campaigns/",
                params=self._campaign_params(table_options, channel, cursor),
                label="campaigns",
                cursor_field="updated_at",
                state=state,
                max_records=remaining,
                transform=lambda raw, ch=channel: {**flatten_record(raw), "channel": ch},
            )
            rows.extend(channel_rows)
            remaining -= len(channel_rows)
        return self._finish(rows, start_offset, {"channels": channels})

    def _campaigns_partitions(
        self, start_offset: dict | None, end_offset: dict | None
    ) -> list[dict]:
        """One partition per channel, reading ``[previous cap, cap)``."""
        if start_offset is not None and end_offset is not None and start_offset == end_offset:
            return []
        since = (start_offset or {}).get("cap") or ""
        return [{"channel": channel, "since": since} for channel in CAMPAIGN_CHANNELS]

    def _read_campaigns_partition(
        self, partition: dict, table_options: dict[str, str]
    ) -> Iterator[dict]:
        """Stream one channel's campaigns updated since the previous cap."""
        channel = partition["channel"]
        since = partition.get("since") or None
        since_dt = _parse_iso(since) if since else None
        init_dt = _parse_iso(self._init_ts)
        params = self._campaign_params(table_options, channel, since)
        for raw in paginate_get(self._session, f"{BASE_URL}/campaigns/", params, "campaigns"):
            row = {**flatten_record(raw), "channel": channel}
            stamp = _try_parse_iso(row.get("updated_at"))
            if stamp is None or stamp >= init_dt or (since_dt is not None and stamp < since_dt):
                continue
            yield row

    # ================================================================== #
    # Helpers
    # ================================================================== #

    def _initial_params(self, table_name: str, table_options: dict[str, str]) -> dict[str, str]:
        """Return ``page[size]`` (clamped to the endpoint max) when supported.

        ``metrics`` and ``campaigns`` reject ``page[size]`` with HTTP 400
        on revision 2024-10-15 (``MAX_PAGE_SIZE`` 0), so it is omitted and
        the server default applies; ``page[cursor]`` still paginates.
        """
        max_size = MAX_PAGE_SIZE.get(table_name, 100)
        if max_size <= 0:
            return {}
        requested = parse_int_option(table_options, "page_size", max_size)
        return {"page[size]": str(max(1, min(requested, max_size)))}
