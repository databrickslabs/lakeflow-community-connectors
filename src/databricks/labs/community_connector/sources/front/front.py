"""Front connector (Core API, read-only)."""

import hashlib
import json
import random
import time
from datetime import datetime, timezone
from typing import Iterator
from urllib.parse import urlparse

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.front.front_schemas import (
    ALL_CONVERSATION_STATUSES,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

BASE_URL = "https://api2.frontapp.com"
REQUEST_TIMEOUT = 30
MAX_RETRIES = 5
INITIAL_BACKOFF = 1.0
MAX_BACKOFF = 60.0
MAX_ERROR_BODY = 300
DEFAULT_PAGE_LIMIT = 100
# Conversations can be re-ordered by the company's "bump" settings, so the
# newest-first scan only stops after a full page older than cursor - lookback.
LOOKBACK_SECONDS = 3600

# Tables listed newest first by ``updated_at`` with no server-side time filter.
_NEWEST_FIRST_PARAMS = {
    "conversations": {"q[statuses][]": ALL_CONVERSATION_STATUSES},
    "accounts": {"sort_by": "updated_at", "sort_order": "desc"},
}
# Snapshot tables: extra static params. teammates/inboxes are unpaginated.
_SNAPSHOT_PARAMS = {
    "contacts": {},
    "tags": {"sort_by": "id"},
    "teammates": {},
    "inboxes": {},
}
_UNPAGINATED = {"teammates", "inboxes"}


def _parse_timestamp(value) -> float:
    """Parse epoch seconds, epoch milliseconds or ISO 8601 (Z or offset) into epoch seconds."""
    if isinstance(value, (int, float)):
        number = float(value)
    else:
        text = str(value).strip()
        try:
            number = float(text)
        except ValueError:
            try:
                parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
            except ValueError as e:
                raise ValueError(f"Invalid timestamp: {value!r}") from e
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.timestamp()
    # Values above 1e11 seconds (year 5138) are milliseconds.
    return number / 1000.0 if number > 1e11 else number


def _stringify_custom_fields(obj):
    """Serialize every ``custom_fields`` object to a JSON string (values are heterogeneous)."""
    if isinstance(obj, list):
        return [_stringify_custom_fields(item) for item in obj]
    if isinstance(obj, dict):
        out = {}
        for key, value in obj.items():
            if key == "custom_fields" and value is not None:
                out[key] = json.dumps(value, sort_keys=True)
            else:
                out[key] = _stringify_custom_fields(value)
        return out
    return obj


class FrontLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for Front."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        token = options.get("api_token")
        if not token:
            raise ValueError("Front connector requires 'api_token' in options")
        self._headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        # A trigger never chases data written after the connector started.
        self._init_ts = datetime.now(timezone.utc).timestamp()

    # ------------------------------------------------------------------ interface

    def list_tables(self) -> list[str]:
        return list(TABLE_SCHEMAS)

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
        limit = self._page_limit(table_options)
        if table_name in _NEWEST_FIRST_PARAMS:
            cap = self._max_records(table_options)
            return self._read_newest_first(table_name, start_offset, table_options, limit, cap)
        return self._read_snapshot(table_name, limit)

    # ------------------------------------------------------------------ reads

    def _read_snapshot(self, table_name: str, limit: int) -> tuple[Iterator[dict], dict]:
        """Stream every page lazily within this one call; the empty offset ends the run."""
        params = dict(_SNAPSHOT_PARAMS[table_name])
        if table_name not in _UNPAGINATED:
            params["limit"] = limit
        records = (
            _stringify_custom_fields(record)
            for page in self._pages(f"/{table_name}", params)
            for record in page
        )
        return records, {}

    def _read_newest_first(
        self,
        table_name: str,
        start_offset: dict,
        table_options: dict[str, str],
        limit: int,
        cap: int | None,
    ) -> tuple[Iterator[dict], dict]:
        """Incremental read of an API that lists newest ``updated_at`` first with no filter.

        The listing is not sorted ascending by cursor, so the whole window is always
        scanned and the cursor is the max ``updated_at`` emitted. The scan stops after
        a full page whose records are all older than ``cursor - lookback``.

        Rows at or below the cursor (late commits, same-second ties) are re-read through
        the lookback. The offset also carries ``sig``, a hash of the rows in the lookback
        window, so such rows are emitted once when the window changes and the read ends
        (same offset) once it is stable.

        ``max_records_per_batch`` is an opt-in cap on the rows newer than the cursor. They
        are cut only where ``updated_at`` changes, and rows past the cut are deferred to
        the next call, never dropped. Memory then holds about the cap plus the lookback
        rows; without the cap the whole window is held in memory.
        """
        cursor = start_offset.get("cursor") if start_offset else None
        if cursor is not None:
            cursor = float(cursor)
            if cursor >= self._init_ts:
                return iter([]), start_offset
            threshold = cursor - LOOKBACK_SECONDS
        elif table_options.get("start_date"):
            threshold = _parse_timestamp(table_options["start_date"])
        else:
            threshold = None

        params = dict(_NEWEST_FIRST_PARAMS[table_name])
        params["limit"] = limit
        old, new = [], []
        for page in self._pages(f"/{table_name}", params):
            fresh = [
                r
                for r in page
                if threshold is None
                or r.get("updated_at") is None
                or _parse_timestamp(r["updated_at"]) >= threshold
            ]
            if page and not fresh:
                break
            for record in fresh:
                stamp = record.get("updated_at")
                is_old = stamp is None or (cursor is not None and _parse_timestamp(stamp) <= cursor)
                (old if is_old else new).append(record)
            if cap is not None and len(new) > 2 * cap:
                new = self._cut_at_cursor_boundary(new, cap)
        if cap is not None:
            new = self._cut_at_cursor_boundary(new, cap)

        kept = old + new
        newest = max(
            (_parse_timestamp(r["updated_at"]) for r in kept if r.get("updated_at") is not None),
            default=None,
        )
        if newest is None:
            return iter([]), start_offset or {}
        end_cursor = newest if cursor is None else max(cursor, newest)
        end_offset = {"cursor": end_cursor, "sig": self._window_signature(kept, end_cursor)}
        if end_offset == start_offset:
            return iter([]), start_offset
        return iter(_stringify_custom_fields(kept)), end_offset

    # ------------------------------------------------------------------ HTTP

    def _pages(self, path: str, params: dict) -> Iterator[list[dict]]:
        """Yield the ``_results`` of each page, following ``_pagination.next``."""
        url, query = BASE_URL + path, params
        while url:
            body = self._get(url, query)
            yield body.get("_results") or []
            url = (body.get("_pagination") or {}).get("next")
            query = None  # the next URL already carries every parameter

    def _get(self, url: str, params: dict | None) -> dict:
        """GET with bounded retries on transient failures only."""
        parsed = urlparse(url)
        if parsed.scheme != "https" or not (parsed.hostname or "").endswith("frontapp.com"):
            raise ValueError(f"Refusing to send the Front token to unexpected URL: {url[:100]}")
        backoff = INITIAL_BACKOFF
        for attempt in range(MAX_RETRIES):
            last = attempt == MAX_RETRIES - 1
            try:
                resp = requests.get(
                    url, headers=self._headers, params=params, timeout=REQUEST_TIMEOUT
                )
            except (requests.ConnectionError, requests.Timeout) as e:
                if last:
                    raise RuntimeError(f"Front request to {parsed.path} failed: {e}") from e
                time.sleep(backoff + random.uniform(0, 0.5))
                backoff *= 2
                continue
            if resp.status_code == 200:
                return resp.json()
            if resp.status_code != 429 and resp.status_code < 500:
                raise RuntimeError(
                    f"Front API error {resp.status_code} for {parsed.path}: "
                    f"{resp.text[:MAX_ERROR_BODY]}"
                )
            if last:
                raise RuntimeError(
                    f"Front API error {resp.status_code} for {parsed.path} after "
                    f"{MAX_RETRIES} attempts: {resp.text[:MAX_ERROR_BODY]}"
                )
            retry_after = resp.headers.get("Retry-After", "")
            try:
                delay = min(float(retry_after), MAX_BACKOFF)
            except ValueError:
                delay = backoff + random.uniform(0, 0.5)
                backoff *= 2
            time.sleep(delay)
        raise RuntimeError("unreachable")  # pragma: no cover

    # ------------------------------------------------------------------ helpers

    def _validate_table(self, table_name: str) -> None:
        if table_name not in TABLE_SCHEMAS:
            raise ValueError(
                f"Table '{table_name}' is not supported. Supported tables: {self.list_tables()}"
            )

    @staticmethod
    def _cut_at_cursor_boundary(records: list[dict], cap: int) -> list[dict]:
        """Keep the oldest ``cap`` records plus any sharing the last kept ``updated_at``."""
        if len(records) <= cap:
            return records
        ordered = sorted(records, key=lambda r: _parse_timestamp(r["updated_at"]))
        boundary = _parse_timestamp(ordered[cap - 1]["updated_at"])
        return [r for r in ordered if _parse_timestamp(r["updated_at"]) <= boundary]

    @staticmethod
    def _window_signature(records: list[dict], end_cursor: float) -> str:
        """Hash of the ``id:updated_at`` of the records inside the lookback window."""
        floor = end_cursor - LOOKBACK_SECONDS
        items = sorted(
            f"{r.get('id')}:{r.get('updated_at')}"
            for r in records
            if r.get("updated_at") is not None and _parse_timestamp(r["updated_at"]) >= floor
        )
        return hashlib.sha1("\n".join(items).encode()).hexdigest()

    @staticmethod
    def _max_records(table_options: dict[str, str]) -> int | None:
        raw = table_options.get("max_records_per_batch")
        if raw is None:
            return None
        try:
            cap = int(raw)
        except (TypeError, ValueError) as e:
            raise ValueError(f"max_records_per_batch must be an integer, got {raw!r}") from e
        if cap < 1:
            raise ValueError(f"max_records_per_batch must be at least 1, got {cap}")
        return cap

    @staticmethod
    def _page_limit(table_options: dict[str, str]) -> int:
        raw = table_options.get("page_limit", DEFAULT_PAGE_LIMIT)
        try:
            limit = int(raw)
        except (TypeError, ValueError) as e:
            raise ValueError(f"page_limit must be an integer, got {raw!r}") from e
        if not 1 <= limit <= 100:
            raise ValueError(f"page_limit must be between 1 and 100, got {limit}")
        return limit
