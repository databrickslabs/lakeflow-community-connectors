"""Calendly connector (API v2, read-only).

Calendly offers no server-side ``updated_at`` filter and no sort by ``updated_at``,
so each run scans the endpoint to the end once and filters on ``updated_at`` client-side.
Transient failures (connection errors, timeouts, 429, 5xx) are retried up to
``MAX_ATTEMPTS`` attempts per request; other 4xx fail at once. Tokens are never refreshed.
"""

import json
import logging
import random
import time
from datetime import datetime, timezone
from typing import Callable, Iterator, Optional

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.calendly.calendly_schemas import (
    BACKOFF_BASE_SECONDS,
    BACKOFF_MAX_SECONDS,
    BASE_URL,
    MAX_ATTEMPTS,
    PAGE_SIZE,
    REQUEST_TIMEOUT,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

LOGGER = logging.getLogger(__name__)

_MAX_ERROR_BODY_CHARS = 300


def _parse_ts(value: str) -> datetime:
    """Parse an ISO-8601 timestamp (``Z`` or numeric offset) into an aware datetime."""
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _format_ts(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _uuid_from_uri(uri: str) -> str:
    return uri.rstrip("/").rsplit("/", 1)[-1]


def _cap_option(table_options: dict) -> Optional[int]:
    """The optional ``max_records_per_batch`` as a positive integer, or None."""
    value = table_options.get("max_records_per_batch")
    if value is None:
        return None
    try:
        cap = int(value)
    except (TypeError, ValueError) as e:
        raise ValueError(
            f"Table option 'max_records_per_batch' must be an integer, got {value!r}"
        ) from e
    if cap < 1:
        raise ValueError(f"Table option 'max_records_per_batch' must be >= 1, got {cap}")
    return cap


def _sleep_seconds(resp: Optional[requests.Response], attempt: int) -> float:
    """Numeric Retry-After when present, else exponential backoff with jitter."""
    retry_after = resp.headers.get("Retry-After") if resp is not None else None
    if retry_after is not None:
        try:
            return max(0.0, float(retry_after))
        except ValueError:
            pass
    delay = min(BACKOFF_MAX_SECONDS, BACKOFF_BASE_SECONDS * (2**attempt))
    return delay * random.uniform(0.5, 1.0)


class CalendlyLakeflowConnect(LakeflowConnect):  # pylint: disable=abstract-method
    """LakeflowConnect implementation for Calendly."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        api_key = options.get("api_key")
        if not api_key:
            raise ValueError("Calendly connector requires 'api_key' (Personal Access Token)")
        self._headers = {"Authorization": f"Bearer {api_key}", "Accept": "application/json"}
        self._organization = options.get("organization") or None
        # Records updated after the connector was created are left for the next trigger,
        # so a trigger never chases data that is still being written.
        self._init_ts = datetime.now(timezone.utc)
        # End offset of each table's last full drain by this instance (one scan per run).
        self._drained: dict[str, dict] = {}
        # Rows deferred by max_records_per_batch: table -> (offset they resume from, rows).
        self._pending: dict[str, tuple] = {}

    # ------------------------------------------------------------------ HTTP

    def _get(
        self, path: str, params: Optional[dict] = None, allow_not_found: bool = False
    ) -> Optional[dict]:
        """GET ``path`` and return the parsed JSON, retrying only transient failures.

        Returns ``None`` for a 404 when ``allow_not_found`` is set.
        """
        url = f"{BASE_URL}{path}"
        for attempt in range(MAX_ATTEMPTS):
            last_attempt = attempt == MAX_ATTEMPTS - 1
            try:
                resp = requests.get(
                    url, headers=self._headers, params=params, timeout=REQUEST_TIMEOUT
                )
            except (requests.ConnectionError, requests.Timeout) as e:
                if last_attempt:
                    raise RuntimeError(f"Calendly request to {path} failed: {e}") from e
                time.sleep(_sleep_seconds(None, attempt))
                continue

            if resp.status_code == 429 or resp.status_code >= 500:
                if last_attempt:
                    raise RuntimeError(
                        f"Calendly API error {resp.status_code} for {path} after "
                        f"{MAX_ATTEMPTS} attempts: {resp.text[:_MAX_ERROR_BODY_CHARS]}"
                    )
                time.sleep(_sleep_seconds(resp, attempt))
                continue
            if resp.status_code == 404 and allow_not_found:
                return None
            if resp.status_code != 200:
                raise RuntimeError(
                    f"Calendly API error {resp.status_code} for {path}: "
                    f"{resp.text[:_MAX_ERROR_BODY_CHARS]}"
                )
            return resp.json()
        raise RuntimeError(f"Calendly request to {path} exhausted retries")  # pragma: no cover

    def _paginate(
        self, path: str, params: dict, allow_not_found: bool = False
    ) -> Iterator[dict]:
        """Yield every record of a collection, following ``next_page_token``."""
        query = {**params, "count": PAGE_SIZE}
        while True:
            body = self._get(path, query, allow_not_found=allow_not_found)
            if body is None:
                LOGGER.warning("Skipping %s: not found (404)", path)
                return
            yield from body.get("collection") or []
            token = (body.get("pagination") or {}).get("next_page_token")
            if not token:
                return
            query = {**params, "count": PAGE_SIZE, "page_token": token}

    def _organization_uri(self) -> str:
        if self._organization is None:
            body = self._get("/users/me")
            self._organization = body["resource"]["current_organization"]
        return self._organization

    # ------------------------------------------------------------- interface

    def list_tables(self) -> list[str]:
        return list(TABLE_SCHEMAS)

    def _validate_table(self, table_name: str) -> None:
        if table_name not in TABLE_SCHEMAS:
            raise ValueError(
                f"Unsupported table '{table_name}'. Supported tables: {list(TABLE_SCHEMAS)}"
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
        if table_name == "organization_memberships":
            return self._read_memberships()
        if table_name == "event_types":
            return self._read_event_types(start_offset, table_options)
        if table_name == "scheduled_events":
            return self._read_scheduled_events(start_offset, table_options)
        return self._read_event_invitees(start_offset, table_options)

    # ------------------------------------------------------- incremental core

    def _nothing_new(self, table_name: str, start_offset: Optional[dict]) -> bool:
        """True when this read cannot return anything the previous read did not.

        Either the cursor already reached the connector's start time, or this instance
        already drained the endpoint and ended at ``start_offset``. Rows deferred by
        ``max_records_per_batch`` always count as new.
        """
        if table_name in self._pending:
            return False
        if start_offset and _parse_ts(start_offset["cursor"]) >= self._init_ts:
            return True
        return table_name in self._drained and (start_offset or {}) == self._drained[table_name]

    def _select_changed(
        self,
        table_name: str,
        scan: Callable[[], Iterator[dict]],
        start_offset: Optional[dict],
        table_options: dict,
    ) -> tuple[Iterator[dict], dict]:
        """Drain the endpoint once, keep rows changed since the cursor, apply the optional cap.

        The endpoints cannot be sorted by ``updated_at``, so the whole endpoint is drained
        and sorted here before any cap is applied. ``max_records_per_batch`` cuts only where
        ``updated_at`` changes, so a batch can exceed it when rows share a value; the rest
        is kept in memory for the next call of this run, without another scan. Only changed
        rows are held. Rows are compared by parsed ``updated_at``; rows equal to the cursor
        are read again (upserts make that safe). Rows updated after the connector started
        are left for the next run.
        """
        cap = _cap_option(table_options)
        cursor = _parse_ts(start_offset["cursor"]) if start_offset else None
        pending = self._pending.pop(table_name, None)
        if pending is not None and pending[0] == (start_offset or {}):
            changed = pending[1]
        else:
            changed = []
            for record in scan():
                updated = _parse_ts(record["updated_at"])
                if updated > self._init_ts or (cursor is not None and updated < cursor):
                    continue
                changed.append((updated, record))
            changed.sort(key=lambda pair: pair[0])

        deferred = []
        if cap and len(changed) > cap:
            cutoff = changed[cap - 1][0]
            deferred = [pair for pair in changed if pair[0] > cutoff]
            changed = [pair for pair in changed if pair[0] <= cutoff]
        end_cursor = max(([cursor] if cursor else []) + [pair[0] for pair in changed], default=None)
        end_offset = {"cursor": _format_ts(end_cursor)} if end_cursor else {}
        if deferred:
            self._pending[table_name] = (end_offset, deferred)
        else:
            self._drained[table_name] = end_offset
        return iter([record for _, record in changed]), end_offset

    def _scan_scheduled_events(self, table_options: dict) -> Iterator[dict]:
        params = {"organization": self._organization_uri(), "sort": "start_time:asc"}
        start_date = table_options.get("start_date")
        if start_date:
            params["min_start_time"] = _format_ts(_parse_ts(start_date))
        return self._paginate("/scheduled_events", params)

    # ----------------------------------------------------------------- tables

    def _read_scheduled_events(self, start_offset, table_options):
        if self._nothing_new("scheduled_events", start_offset):
            return iter([]), start_offset or {}

        def with_derived_fields(records: Iterator[dict]) -> Iterator[dict]:
            for row in records:
                row = {**row, "id": _uuid_from_uri(row["uri"])}
                location = row.get("location")
                if location and location.get("data") is not None:
                    row["location"] = {**location, "data": json.dumps(location["data"])}
                yield row

        rows, end_offset = self._select_changed(
            "scheduled_events",
            lambda: self._scan_scheduled_events(table_options),
            start_offset,
            table_options,
        )
        return with_derived_fields(rows), end_offset or (start_offset or {})

    def _read_event_invitees(self, start_offset, table_options):
        """Read the invitees of every scheduled event and keep those changed since the cursor.

        Invitee changes (cancel, reschedule, no-show) are not documented to bump the parent
        event's ``updated_at``, so every event's invitees are requested on each run (one
        request series per event) and the invitee's own ``updated_at`` decides.
        """
        if self._nothing_new("event_invitees", start_offset):
            return iter([]), start_offset or {}

        def all_invitees() -> Iterator[dict]:
            seen_events = set()
            for parent in self._scan_scheduled_events(table_options):
                event_id = _uuid_from_uri(parent["uri"])
                if event_id in seen_events:  # paging can repeat an event while data changes
                    continue
                seen_events.add(event_id)
                for invitee in self._paginate(
                    f"/scheduled_events/{event_id}/invitees", {}, allow_not_found=True
                ):
                    yield {
                        **invitee,
                        "id": _uuid_from_uri(invitee["uri"]),
                        "scheduled_event_id": event_id,
                    }

        rows, end_offset = self._select_changed(
            "event_invitees", all_invitees, start_offset, table_options
        )
        return rows, end_offset or (start_offset or {})

    def _read_event_types(self, start_offset, table_options):
        if self._nothing_new("event_types", start_offset):
            return iter([]), start_offset or {}
        rows, end_offset = self._select_changed(
            "event_types",
            lambda: self._paginate("/event_types", {"organization": self._organization_uri()}),
            start_offset,
            table_options,
        )
        return rows, end_offset or (start_offset or {})

    def _read_memberships(self):
        params = {"organization": self._organization_uri()}
        rows = list(self._paginate("/organization_memberships", params))
        return iter(rows), {}
