"""Freshdesk connector (REST API v2, read-only)."""

import logging
import random
import time
from datetime import datetime, timedelta, timezone
from typing import Iterator, Optional

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.freshdesk.freshdesk_schemas import (
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

logger = logging.getLogger(__name__)

PER_PAGE = 100
# Freshdesk refuses ticket listing beyond the 300th page of one query.
MAX_TICKET_PAGES = 300
REQUEST_TIMEOUT = 30
MAX_RETRIES = 5
INITIAL_BACKOFF = 1.0
RETRIABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
ERROR_BODY_LIMIT = 300
DEFAULT_MAX_RECORDS_PER_BATCH = 1000
DEFAULT_START_LOOKBACK_DAYS = 3650
DEFAULT_RATINGS_LOOKBACK_DAYS = 14
TICKET_INCLUDE = "description,requester,stats"


class FreshdeskAPIError(RuntimeError):
    """A non-retriable (or retry-exhausted) Freshdesk HTTP failure."""

    def __init__(self, message: str, status_code: int) -> None:
        super().__init__(message)
        self.status_code = status_code


def _parse_ts(value: str) -> datetime:
    """Parse an ISO-8601 timestamp (``Z`` or numeric offset) into aware UTC."""
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _format_ts(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _record_cursor(record: dict) -> datetime:
    return _parse_ts(record["updated_at"])


def _positive_int_option(table_options: dict[str, str], name: str, default: int) -> int:
    raw = table_options.get(name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError as e:
        raise ValueError(f"Table option '{name}' must be an integer, got {raw!r}") from e
    if value <= 0:
        raise ValueError(f"Table option '{name}' must be positive, got {value}")
    return value


def _cut_at_cursor_change(records: list[dict], floor: datetime) -> Optional[list[dict]]:
    """Drop the trailing run of records sharing the last (max) cursor value.

    Records must be sorted ascending by cursor. Returns the retained prefix,
    or ``None`` when no cut would advance the cursor beyond ``floor`` (every
    retained record would sit at or below the starting cursor).
    """
    last = _record_cursor(records[-1])
    end = len(records)
    while end > 0 and _record_cursor(records[end - 1]) == last:
        end -= 1
    if end == 0 or _record_cursor(records[end - 1]) <= floor:
        return None
    return records[:end]


def _drop_stale(
    records: list[dict], since: datetime, field: str, table: str
) -> list[dict]:
    """Drop rows older than ``since`` in ``field``.

    Guards against a server that ignores the date filter: such rows would be
    re-read on every run, so they are removed and the problem is logged.
    """
    kept = [
        r for r in records
        if r.get(field) is None or _parse_ts(r[field]) >= since
    ]
    if len(kept) < len(records):
        logger.warning(
            "Table '%s': dropped %d rows older than the requested start; "
            "the server did not apply its date filter",
            table, len(records) - len(kept),
        )
    return kept


def _unseen(records: list[dict], cursor: datetime, seen_ids: frozenset) -> list[dict]:
    """Drop rows already delivered: those at the stored cursor whose id was recorded."""
    return [r for r in records if not (_record_cursor(r) == cursor and r["id"] in seen_ids)]


def _next_offset(
    window: list[dict], start_cursor: datetime, start_offset: dict, seen_ids: frozenset
) -> dict:
    """Build the end offset from every row of the window (delivered or not).

    The offset holds the max cursor plus the ids sitting exactly at it, so rows
    committed later with the same ``updated_at`` are still delivered next call.
    """
    if not window:
        return start_offset or {}
    top = max(_record_cursor(r) for r in window)
    if top < start_cursor:
        return start_offset or {}
    at_top = {r["id"] for r in window if _record_cursor(r) == top}
    if top == start_cursor:
        at_top |= seen_ids
        text = start_offset.get("cursor") or next(
            r["updated_at"] for r in window if _record_cursor(r) == top
        )
    else:
        text = next(r["updated_at"] for r in window if _record_cursor(r) == top)
    return {"cursor": text, "ids": sorted(at_top)}


class FreshdeskLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for Freshdesk."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        domain = (options.get("domain") or "").strip()
        for prefix in ("https://", "http://"):
            if domain.startswith(prefix):
                domain = domain[len(prefix):]
        domain = domain.rstrip("/")
        if not domain or "/" in domain:
            raise ValueError(
                "Connection option 'domain' must be a Freshdesk host such as 'acme.freshdesk.com'"
            )
        api_key = options.get("api_key")
        if not api_key:
            raise ValueError("Connection option 'api_key' is required")
        self._base_url = f"https://{domain}/api/v2"
        self._api_key = api_key

        # Cap cursors at init time so a trigger never chases new data.
        self._init_ts = datetime.now(timezone.utc)
        self._ratings_lookback_applied = False

    # ------------------------------------------------------------------
    # HTTP
    # ------------------------------------------------------------------

    def _get(self, path: str, params: dict, table: str) -> requests.Response:
        """GET with bounded retries on transient failures only."""
        url = f"{self._base_url}{path}"
        backoff = INITIAL_BACKOFF
        attempt = 0
        while True:
            attempt += 1
            last_attempt = attempt >= MAX_RETRIES
            try:
                resp = requests.get(
                    url,
                    params=params,
                    auth=(self._api_key, "X"),
                    headers={"Content-Type": "application/json"},
                    timeout=REQUEST_TIMEOUT,
                )
            except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
                if last_attempt:
                    raise RuntimeError(
                        f"Freshdesk request for table '{table}' failed after "
                        f"{MAX_RETRIES} attempts: {type(e).__name__}"
                    ) from e
                time.sleep(backoff + random.uniform(0, backoff / 2))
                backoff *= 2
                continue

            if resp.status_code == 200:
                return resp
            if resp.status_code not in RETRIABLE_STATUS_CODES or last_attempt:
                raise FreshdeskAPIError(
                    f"Freshdesk request for table '{table}' failed: "
                    f"HTTP {resp.status_code}: {resp.text[:ERROR_BODY_LIMIT]}",
                    resp.status_code,
                )
            retry_after = resp.headers.get("Retry-After", "")
            if retry_after.strip().isdigit():
                delay = float(retry_after)
            else:
                delay = backoff + random.uniform(0, backoff / 2)
            time.sleep(delay)
            backoff *= 2

    def _pages(self, path: str, params: dict, table: str) -> Iterator[list[dict]]:
        """Yield each page of a list endpoint, following the ``link`` header signal."""
        page = 1
        while True:
            resp = self._get(path, {**params, "per_page": PER_PAGE, "page": page}, table)
            body = resp.json()
            if not isinstance(body, list):
                raise RuntimeError(
                    f"Unexpected response for table '{table}': expected a JSON array"
                )
            yield body
            if "next" not in resp.links:
                return
            page += 1

    # ------------------------------------------------------------------
    # LakeflowConnect interface
    # ------------------------------------------------------------------

    def list_tables(self) -> list[str]:
        return list(TABLE_SCHEMAS)

    def _validate_table(self, table_name: str) -> None:
        if table_name not in TABLE_SCHEMAS:
            raise ValueError(
                f"Table '{table_name}' is not supported. Supported tables: {self.list_tables()}"
            )

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        self._validate_table(table_name)
        return TABLE_SCHEMAS[table_name]

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        self._validate_table(table_name)
        return dict(TABLE_METADATA[table_name])

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        self._validate_table(table_name)
        if TABLE_METADATA[table_name]["ingestion_type"] == "snapshot":
            return self._read_snapshot(table_name)

        start_cursor = self._start_cursor(start_offset, table_options)
        if start_offset and start_offset.get("cursor") and start_cursor >= self._init_ts:
            return iter([]), start_offset
        seen_ids = frozenset((start_offset or {}).get("ids", []))

        if table_name in ("tickets", "conversations"):
            rows, window = self._read_tickets(table_name, start_cursor, seen_ids, table_options)
        elif table_name == "satisfaction_ratings":
            rows, window = self._read_ratings(start_offset, start_cursor, seen_ids, table_options)
        else:
            rows, window = self._read_drained(
                table_name,
                "_updated_since",
                "updated_at",
                start_cursor,
                start_cursor,
                seen_ids,
                table_options,
            )

        end_offset = _next_offset(window, start_cursor, start_offset, seen_ids)
        if end_offset == (start_offset or {}):
            return iter([]), start_offset or {}
        return iter(rows), end_offset

    # ------------------------------------------------------------------
    # Cursor helpers
    # ------------------------------------------------------------------

    def _start_cursor(self, start_offset: dict, table_options: dict[str, str]) -> datetime:
        """Resolve the read start: prior offset, then ``start_date``, then a default."""
        if start_offset and start_offset.get("cursor"):
            return _parse_ts(start_offset["cursor"])
        start_date = table_options.get("start_date")
        if start_date:
            try:
                return _parse_ts(start_date)
            except ValueError as e:
                raise ValueError(
                    f"Table option 'start_date' must be an ISO-8601 timestamp, got {start_date!r}"
                ) from e
        return self._init_ts - timedelta(days=DEFAULT_START_LOOKBACK_DAYS)

    # ------------------------------------------------------------------
    # Snapshot tables
    # ------------------------------------------------------------------

    def _read_snapshot(self, table_name: str) -> tuple[Iterator[dict], dict]:
        """Drain every page; ignores the incoming offset and returns ``{}``."""
        path = {
            "time_entries": "/time_entries",
            "companies": "/companies",
            "agents": "/agents",
            "groups": "/groups",
        }[table_name]
        records = [r for page in self._pages(path, {}, table_name) for r in page]
        return iter(records), {}

    # ------------------------------------------------------------------
    # Incremental tables
    # ------------------------------------------------------------------

    def _read_drained(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self,
        table_name: str,
        since_param: str,
        filter_field: str,
        since: datetime,
        cursor: datetime,
        seen_ids: frozenset,
        table_options: dict[str, str],
        path: Optional[str] = None,
    ) -> tuple[list[dict], list[dict]]:
        """Drain the whole window for endpoints without a documented sort order.

        ``max_records_per_batch`` is best effort here: rows are not cut, because
        a partial read of an unsorted endpoint could skip rows below the max
        cursor. A window larger than the option is logged and returned in full.
        Returns the undelivered rows and the whole window (for the offset).
        """
        max_records = _positive_int_option(
            table_options, "max_records_per_batch", DEFAULT_MAX_RECORDS_PER_BATCH
        )
        params = {since_param: _format_ts(since)}
        pages = self._pages(path or f"/{table_name}", params, table_name)
        records = [r for page in pages for r in page]
        if len(records) > max_records:
            logger.info(
                "%s window holds %d rows, above max_records_per_batch=%d; "
                "returning it in full because the endpoint is unsorted",
                table_name, len(records), max_records,
            )
        window = _drop_stale(records, _parse_ts(_format_ts(since)), filter_field, table_name)
        return _unseen(window, cursor, seen_ids), window

    def _read_ratings(
        self,
        start_offset: dict,
        since: datetime,
        seen_ids: frozenset,
        table_options: dict[str, str],
    ) -> tuple[list[dict], list[dict]]:
        """Only ``created_since`` exists, so look back once per trigger to catch updates."""
        cursor = since
        if start_offset and start_offset.get("cursor") and not self._ratings_lookback_applied:
            days = _positive_int_option(
                table_options, "lookback_days", DEFAULT_RATINGS_LOOKBACK_DAYS
            )
            since = since - timedelta(days=days)
        self._ratings_lookback_applied = True
        return self._read_drained(
            "satisfaction_ratings",
            "created_since",
            "created_at",
            since,
            cursor,
            seen_ids,
            table_options,
            "/surveys/satisfaction_ratings",
        )

    def _read_ticket_window(
        self, since: datetime, max_records: int, include: Optional[str]
    ) -> list[dict]:
        """Read tickets ascending by ``updated_at`` from ``since``.

        Once ``max_records`` is reached, the read stops where the cursor value
        changes; rows sharing the last value are deferred to the next call.
        """
        params = {
            "updated_since": _format_ts(since),
            "order_by": "updated_at",
            "order_type": "asc",
        }
        if include:
            params["include"] = include
        records: list[dict] = []
        for page_no, page in enumerate(self._pages("/tickets", params, "tickets"), start=1):
            records.extend(page)
            if len(records) < max_records and page_no < MAX_TICKET_PAGES:
                continue
            retained = _cut_at_cursor_change(records, since)
            if retained is not None:
                return retained
            if page_no >= MAX_TICKET_PAGES:
                raise RuntimeError(
                    "Freshdesk returned 300 pages of tickets without a cursor change; "
                    "cannot advance the cursor"
                )
        return records

    def _read_tickets(
        self,
        table_name: str,
        since: datetime,
        seen_ids: frozenset,
        table_options: dict[str, str],
    ) -> tuple[list[dict], list[dict]]:
        max_records = _positive_int_option(
            table_options, "max_records_per_batch", DEFAULT_MAX_RECORDS_PER_BATCH
        )
        include = TICKET_INCLUDE if table_name == "tickets" else None
        floor = _parse_ts(_format_ts(since))
        window = _drop_stale(
            self._read_ticket_window(since, max_records, include), floor, "updated_at", "tickets"
        )
        tickets = _unseen(window, floor, seen_ids)
        if table_name == "tickets":
            return tickets, window

        # Conversations follow their parent tickets; the offset is the ticket cursor.
        conversations: list[dict] = []
        for ticket in tickets:
            conversations.extend(self._read_ticket_conversations(ticket["id"]))
        return conversations, window

    def _read_ticket_conversations(self, ticket_id: int) -> list[dict]:
        path = f"/tickets/{ticket_id}/conversations"
        try:
            return [r for page in self._pages(path, {}, "conversations") for r in page]
        except FreshdeskAPIError as e:
            if e.status_code != 404:
                raise
            logger.warning("Skipping conversations of ticket %s: not found (404)", ticket_id)
            return []
