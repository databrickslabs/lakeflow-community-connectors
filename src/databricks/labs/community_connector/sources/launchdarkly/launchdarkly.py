"""LaunchDarkly connector (REST API v2)."""

import json
import logging
import random
import time
from datetime import datetime, timezone
from typing import Iterator
from urllib.parse import urljoin

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.launchdarkly.launchdarkly_schemas import (
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

logger = logging.getLogger(__name__)

DEFAULT_BASE_URL = "https://app.launchdarkly.com"
API_VERSION = "20240415"
REQUEST_TIMEOUT = 30
PAGE_SIZE = 20
AUDIT_PAGE_SIZE = 20
DEFAULT_WINDOW_SECONDS = 86400
# Each audit-log read re-queries this far behind the cursor to catch entries that
# were committed late; entries already emitted there are skipped by ``_id``.
AUDIT_LOOKBACK_MS = 60_000
MIN_ADAPTIVE_WINDOW_MS = 1000
MAX_RETRIES = 5
INITIAL_BACKOFF = 1.0
MAX_BACKOFF = 60.0
MAX_ERROR_BODY_CHARS = 300
SKIPPABLE_PROJECT_STATUSES = (403, 404)

# Per-table ``sort`` so offset pages are stable.
LIST_SORT = {
    "projects": "name",
    "environments": "name",
    "flags": "creationDate",
    "members": "displayName",
}


class LaunchDarklyAPIError(RuntimeError):
    """A non-retriable (or retry-exhausted) HTTP error from the LaunchDarkly API."""

    def __init__(self, message: str, status_code: int):
        super().__init__(message)
        self.status_code = status_code


def _parse_timestamp_ms(value: str, option: str) -> int:
    """Parse epoch milliseconds or an ISO 8601 timestamp (``Z``/offset) to epoch ms."""
    text = str(value).strip()
    try:
        return int(text)
    except ValueError:
        pass
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as e:
        raise ValueError(
            f"Table option '{option}' must be epoch milliseconds or an ISO 8601 "
            f"timestamp, got {value!r}"
        ) from e
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000)


def _json_or_none(value):
    return None if value is None else json.dumps(value)


class LaunchdarklyLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for LaunchDarkly."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        token = options.get("access_token")
        if not token:
            raise ValueError("LaunchDarkly connector requires the 'access_token' option")
        self._base_url = options.get("base_url", DEFAULT_BASE_URL).rstrip("/")
        self._session = requests.Session()
        # The token is sent raw, without a ``Bearer`` prefix.
        self._session.headers.update(
            {"Authorization": token, "LD-API-Version": API_VERSION}
        )
        # Audit-log reads never chase data newer than this instant, so a trigger
        # terminates; the next trigger builds a new instance with a later cap.
        self._init_ts = int(datetime.now(timezone.utc).timestamp() * 1000)
        # Adaptive audit-log window (ms) used with ``max_records_per_batch``.
        self._adaptive_window_ms = None

    # ------------------------------------------------------------------ HTTP

    def _get(self, url: str, params: dict | None = None) -> dict:
        """GET ``url`` retrying only transient failures (connection errors,
        timeouts, 429 and 5xx) with bounded backoff."""
        backoff = INITIAL_BACKOFF
        for attempt in range(MAX_RETRIES + 1):
            try:
                resp = self._session.get(url, params=params, timeout=REQUEST_TIMEOUT)
            except (requests.ConnectionError, requests.Timeout) as e:
                if attempt == MAX_RETRIES:
                    raise RuntimeError(
                        f"LaunchDarkly request failed after {MAX_RETRIES} retries: {e}"
                    ) from e
                time.sleep(self._jittered(backoff))
                backoff = min(backoff * 2, MAX_BACKOFF)
                continue

            if resp.status_code == 200:
                return resp.json()

            body = resp.text[:MAX_ERROR_BODY_CHARS]
            transient = resp.status_code == 429 or resp.status_code >= 500
            if not transient or attempt == MAX_RETRIES:
                raise LaunchDarklyAPIError(
                    f"LaunchDarkly API error {resp.status_code} for {url}: {body}",
                    resp.status_code,
                )
            retry_after = resp.headers.get("Retry-After", "")
            try:
                delay = float(retry_after)
            except ValueError:
                delay = self._jittered(backoff)
            time.sleep(delay)
            backoff = min(backoff * 2, MAX_BACKOFF)
        raise AssertionError("unreachable")  # pragma: no cover

    @staticmethod
    def _jittered(backoff: float) -> float:
        return backoff * (0.5 + random.random() / 2)

    def _list_items(self, path: str, extra_params: dict | None = None) -> Iterator[dict]:
        """Yield every item of an offset/limit paginated list endpoint."""
        offset = 0
        while True:
            params = {"limit": PAGE_SIZE, "offset": offset}
            params.update(extra_params or {})
            items = self._get(f"{self._base_url}/api/v2{path}", params).get("items") or []
            if not items:
                return
            yield from items
            offset += len(items)

    def _project_keys(self) -> list[str]:
        return [
            p["key"]
            for p in self._list_items("/projects", {"sort": LIST_SORT["projects"]})
        ]

    # ------------------------------------------------------------- interface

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
        if table_name == "audit_log":
            return self._read_audit_log(start_offset, table_options)
        # Snapshot tables drain everything in one call, ignore ``start_offset``
        # and return an empty end offset so the next call is not repeated.
        readers = {
            "projects": self._read_projects,
            "environments": self._read_environments,
            "flags": self._read_flags,
            "members": self._read_members,
        }
        return readers[table_name](), {}

    def _validate_table(self, table_name: str) -> None:
        if table_name not in TABLE_SCHEMAS:
            raise ValueError(f"Unsupported table: {table_name!r}")

    # ------------------------------------------------------------- snapshots

    def _read_projects(self) -> Iterator[dict]:
        yield from self._list_items("/projects", {"sort": LIST_SORT["projects"]})

    def _read_members(self) -> Iterator[dict]:
        yield from self._list_items("/members", {"sort": LIST_SORT["members"]})

    def _read_environments(self) -> Iterator[dict]:
        for project_key in self._project_keys():
            try:
                for env in self._list_items(
                    f"/projects/{project_key}/environments",
                    {"sort": LIST_SORT["environments"]},
                ):
                    yield self._shape_environment(project_key, env)
            except LaunchDarklyAPIError as e:
                if e.status_code not in SKIPPABLE_PROJECT_STATUSES:
                    raise
                logger.warning(
                    "Skipping environments of project %s: HTTP %s", project_key, e.status_code
                )

    def _read_flags(self) -> Iterator[dict]:
        for project_key in self._project_keys():
            seen: set[str] = set()
            # The default pass excludes archived flags; a second pass fetches them.
            for state_filter in (None, "state:archived"):
                params = {"sort": LIST_SORT["flags"]}
                if state_filter:
                    params["filter"] = state_filter
                try:
                    for flag in self._list_items(f"/flags/{project_key}", params):
                        if flag["key"] in seen:
                            continue
                        seen.add(flag["key"])
                        yield self._shape_flag(project_key, flag)
                except LaunchDarklyAPIError as e:
                    if e.status_code not in SKIPPABLE_PROJECT_STATUSES:
                        raise
                    logger.warning(
                        "Skipping flags of project %s: HTTP %s", project_key, e.status_code
                    )
                    break

    @staticmethod
    def _shape_environment(project_key: str, env: dict) -> dict:
        record = {k: v for k, v in env.items() if k not in ("apiKey", "mobileKey")}
        record["project_key"] = project_key
        record["approvalSettings"] = _json_or_none(env.get("approvalSettings"))
        record["resourceApprovalSettings"] = _json_or_none(env.get("resourceApprovalSettings"))
        return record

    @staticmethod
    def _shape_flag(project_key: str, flag: dict) -> dict:
        # Drop per-environment config, which is only present when ``env`` is requested.
        dropped = ("environments", "experiments", "stale")
        record = {k: v for k, v in flag.items() if k not in dropped}
        record["project_key"] = project_key
        record["customProperties"] = _json_or_none(flag.get("customProperties"))
        if flag.get("variations") is not None:
            record["variations"] = [
                {**v, "value": _json_or_none(v.get("value"))} for v in flag["variations"]
            ]
        return record

    # ------------------------------------------------------------- audit log

    def _read_audit_log(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read one time window of the audit log.

        The endpoint returns newest first, so each call streams a whole
        ``(cursor, window_end]`` window and advances the cursor to its end.
        ``window_seconds`` sets the window size. The optional
        ``max_records_per_batch`` is best-effort: a window is never cut (that
        would drop rows), but when a window returns more rows than the cap the
        next windows of this connector instance are halved (down to one
        second), and they grow back when batches come in under half the cap.

        Each call re-queries ``AUDIT_LOOKBACK_MS`` behind the cursor to catch
        late-committed entries; the offset carries the ``_id`` values seen in
        that overlap (``tail_ids``) so they are not emitted twice. Entries
        committed more than the lookback late are missed. Without a cursor and
        ``start_timestamp`` the first call reads all retained history up to the
        init-time cap.
        """
        window_ms = int(table_options.get("window_seconds", DEFAULT_WINDOW_SECONDS)) * 1000
        if window_ms <= 0:
            raise ValueError("Table option 'window_seconds' must be a positive integer")
        max_records = None
        if table_options.get("max_records_per_batch"):
            max_records = int(table_options["max_records_per_batch"])
            if max_records <= 0:
                raise ValueError("Table option 'max_records_per_batch' must be a positive integer")

        cursor, lower, tail_ids = None, None, set()
        if start_offset and start_offset.get("cursor") is not None:
            cursor = int(start_offset["cursor"])
            lower = cursor - AUDIT_LOOKBACK_MS
            tail_ids = set(start_offset.get("tail_ids") or [])
        elif table_options.get("start_timestamp"):
            # ``start_timestamp`` is inclusive; the window below is exclusive of its start.
            cursor = _parse_timestamp_ms(table_options["start_timestamp"], "start_timestamp") - 1
            lower = cursor

        if cursor is not None and cursor >= self._init_ts:
            return iter([]), start_offset

        if self._adaptive_window_ms is not None:
            window_ms = min(window_ms, self._adaptive_window_ms)
        window_end = self._init_ts if cursor is None else min(cursor + window_ms, self._init_ts)

        # Only the small lookback span before ``window_end`` is materialised (for the
        # offset); the window itself is streamed page by page.
        tail_lower = window_end - AUDIT_LOOKBACK_MS
        new_tail = [r["_id"] for r in self._audit_window(tail_lower, window_end)]
        # ``dedupe`` skips entries already emitted in the lookback overlap; ``cap`` is
        # (window_ms, max_records) when the window should adapt to the batch cap.
        dedupe = (cursor, tail_ids)
        cap = (window_ms, max_records) if max_records is not None and cursor is not None else None
        rows = self._stream_audit_rows(lower, window_end, dedupe, cap)
        return rows, {"cursor": window_end, "tail_ids": new_tail}

    def _stream_audit_rows(self, lower, window_end, dedupe, cap) -> Iterator[dict]:
        cursor, tail_ids = dedupe
        emitted = 0
        for row in self._audit_window(lower, window_end):
            if cursor is not None and int(row["date"]) <= cursor and row["_id"] in tail_ids:
                continue
            emitted += 1
            yield row
        # Runs once the batch has been consumed, before the next read_table call.
        if cap is not None:
            window_ms, max_records = cap
            if emitted > max_records:
                self._adaptive_window_ms = max(MIN_ADAPTIVE_WINDOW_MS, window_ms // 2)
            elif emitted * 2 <= max_records:
                self._adaptive_window_ms = window_ms * 2

    def _audit_window(self, lower: int | None, window_end: int) -> Iterator[dict]:
        """Yield entries with ``lower < date <= window_end``."""
        # ``before`` is bumped by 1 and the exact bounds are re-applied below, so
        # the result does not depend on whether the API treats them as inclusive.
        params = {"limit": AUDIT_PAGE_SIZE, "before": window_end + 1}
        if lower is not None:
            params["after"] = lower
        url = f"{self._base_url}/api/v2/auditlog"
        while url:
            page = self._get(url, params)
            items = page.get("items") or []
            for item in items:
                date = int(item["date"])
                if (lower is None or date > lower) and date <= window_end:
                    yield item
            next_href = ((page.get("_links") or {}).get("next") or {}).get("href")
            if not items or not next_href:
                return
            url, params = urljoin(self._base_url + "/", next_href), None
