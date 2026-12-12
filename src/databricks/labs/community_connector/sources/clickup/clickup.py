"""ClickUp connector (API v2, read only)."""

import json
import logging
import random
import time
from datetime import datetime, timezone
from typing import Iterator

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.clickup.clickup_schemas import (
    API_BASE,
    INITIAL_BACKOFF,
    MAX_BACKOFF,
    MAX_ERROR_BODY,
    MAX_RETRIES,
    REQUEST_TIMEOUT,
    TABLE_METADATA,
    TABLE_SCHEMAS,
    TABLES,
    TASKS_PAGE_SIZE,
)

logger = logging.getLogger(__name__)

_MS_PER_SECOND = 1000
_ASSIGNEE_BATCH = 50
_DEFAULT_TASK_LOOKBACK_SECONDS = 300
_DEFAULT_TIME_ENTRY_LOOKBACK_SECONDS = 7 * 86400
_DEFAULT_TIME_ENTRY_WINDOW_SECONDS = 30 * 86400
_DEFAULT_TIME_ENTRY_START_SECONDS = 30 * 86400


def _now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * _MS_PER_SECOND)


def _parse_timestamp_ms(value: str, option: str) -> int:
    """Parse epoch milliseconds or an ISO 8601 timestamp (Z or numeric offset) to epoch ms."""
    text = str(value).strip()
    if text.lstrip("-").isdigit():
        return int(text)
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as e:
        raise ValueError(
            f"Option '{option}' must be epoch milliseconds or an ISO 8601 timestamp, got {value!r}"
        ) from e
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * _MS_PER_SECOND)


def _int_option(table_options: dict[str, str], key: str, default: int) -> int:
    raw = table_options.get(key)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError as e:
        raise ValueError(f"Option '{key}' must be an integer, got {raw!r}") from e
    if value < 0:
        raise ValueError(f"Option '{key}' must not be negative, got {raw!r}")
    return value


def _bool_option(table_options: dict[str, str], key: str) -> bool:
    raw = str(table_options.get(key, "false")).strip().lower()
    if raw not in ("true", "false"):
        raise ValueError(f"Option '{key}' must be 'true' or 'false', got {raw!r}")
    return raw == "true"


def _none_if_empty(value):
    """Spark cannot hold an empty struct; replace empty dicts by None, recursively."""
    if isinstance(value, dict):
        if not value:
            return None
        return {k: _none_if_empty(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_none_if_empty(v) for v in value]
    return value


def _as_json_string(value):
    if value is None or isinstance(value, str):
        return value
    return json.dumps(value)


def _max_records_option(table_options: dict[str, str]) -> int | None:
    """Opt-in ``max_records_per_batch``: None when unset, otherwise a positive integer."""
    if "max_records_per_batch" not in table_options:
        return None
    value = _int_option(table_options, "max_records_per_batch", 0)
    if value <= 0:
        raise ValueError("Option 'max_records_per_batch' must be greater than zero")
    return value


def _cap_records(records: list[dict], key, first_new: int, max_records: int | None):
    """Sort ascending by ``key`` and keep at most ``max_records`` records with key >= ``first_new``.

    Records below ``first_new`` are lookback re-reads and are always kept. The cut only falls
    where the key value changes, so records sharing a value are never split. Returns the kept
    records and the key of the first deferred record (None when nothing was deferred).
    """
    ordered = sorted(records, key=key)
    old = [r for r in ordered if key(r) < first_new]
    new = [r for r in ordered if key(r) >= first_new]
    if max_records is None or len(new) <= max_records:
        return old + new, None
    cut = max_records
    while cut < len(new) and key(new[cut]) == key(new[cut - 1]):
        cut += 1
    if cut >= len(new):
        return old + new, None
    return old + new[:cut], key(new[cut])


def _dedupe(records: list[dict], cursor_field: str | None = None) -> list[dict]:
    """Keep one record per id (first seen; highest cursor when a cursor field is given)."""
    by_id: dict[str, dict] = {}
    for rec in records:
        key = rec["id"]
        current = by_id.get(key)
        if current is None or (
            cursor_field and int(rec[cursor_field]) > int(current[cursor_field])
        ):
            by_id[key] = rec
    return list(by_id.values())


class ClickupApiError(RuntimeError):
    """A non-retryable (or retry-exhausted) ClickUp API response."""

    def __init__(self, status_code: int, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code


class ClickupLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for ClickUp."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        token = options.get("api_token")
        if not token:
            raise ValueError("Connection option 'api_token' is required")
        self._token = token
        # Cursors never chase data newer than this; the next trigger picks it up.
        self._init_ts = _now_ms()
        # Teams whose member filter was refused (token is not an Owner/Admin).
        self._no_member_access: set[str] = set()

    # ------------------------------------------------------------------ HTTP

    def _get(self, path: str, params: dict | None = None) -> dict:
        """GET with bounded retries on connection errors, timeouts, 429 and 5xx."""
        url = f"{API_BASE}{path}"
        for attempt in range(MAX_RETRIES):
            last_attempt = attempt == MAX_RETRIES - 1
            try:
                resp = requests.get(
                    url,
                    headers={"Authorization": self._token},
                    params=params,
                    timeout=REQUEST_TIMEOUT,
                )
            except (requests.ConnectionError, requests.Timeout) as e:
                if last_attempt:
                    raise RuntimeError(
                        f"ClickUp request to {path} failed after {MAX_RETRIES} attempts: {e}"
                    ) from e
                time.sleep(self._backoff(attempt, None))
                continue

            if resp.status_code == 200:
                return resp.json()
            transient = resp.status_code == 429 or resp.status_code >= 500
            if transient and not last_attempt:
                time.sleep(self._backoff(attempt, resp.headers.get("Retry-After")))
                continue
            raise ClickupApiError(
                resp.status_code,
                f"ClickUp API error {resp.status_code} for {path}: {resp.text[:MAX_ERROR_BODY]}",
            )
        raise RuntimeError(f"ClickUp request to {path} exhausted retries")  # pragma: no cover

    @staticmethod
    def _backoff(attempt: int, retry_after: str | None) -> float:
        if retry_after is not None:
            try:
                return max(0.0, float(retry_after))
            except ValueError:
                pass
        return min(MAX_BACKOFF, INITIAL_BACKOFF * 2**attempt) + random.uniform(0, 1)

    # ------------------------------------------------------------ interface

    def list_tables(self) -> list[str]:
        return list(TABLES)

    def _validate_table(self, table_name: str) -> None:
        if table_name not in TABLES:
            raise ValueError(f"Table '{table_name}' is not supported. Supported tables: {TABLES}")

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
        if table_name == "tasks":
            return self._read_tasks(start_offset, table_options)
        if table_name == "time_entries":
            return self._read_time_entries(start_offset, table_options)
        # Snapshot tables drain every page and ignore the incoming offset.
        include_archived = _bool_option(table_options, "include_archived")
        readers = {
            "teams": self._teams,
            "spaces": lambda: self._spaces(include_archived),
            "folders": lambda: self._folders(include_archived),
            "lists": lambda: self._lists(include_archived),
        }
        return iter(_dedupe(readers[table_name]())), {}

    # ------------------------------------------------------------ hierarchy

    def _teams(self) -> list[dict]:
        return self._get("/team").get("teams") or []

    @staticmethod
    def _archived_values(include_archived: bool) -> list[str]:
        return ["false", "true"] if include_archived else ["false"]

    def _spaces(self, include_archived: bool) -> list[dict]:
        out = []
        for team in self._teams():
            for archived in self._archived_values(include_archived):
                body = self._get(f"/team/{team['id']}/space", {"archived": archived})
                for space in body.get("spaces") or []:
                    space["team_id"] = team["id"]
                    space["features"] = _as_json_string(space.get("features"))
                    out.append(_none_if_empty(space))
        return out

    def _space_ids(self, include_archived: bool) -> list[str]:
        return [s["id"] for s in _dedupe(self._spaces(include_archived))]

    def _folders(self, include_archived: bool) -> list[dict]:
        out = []
        for space_id in self._space_ids(include_archived):
            for archived in self._archived_values(include_archived):
                body = self._get(f"/space/{space_id}/folder", {"archived": archived})
                for folder in body.get("folders") or []:
                    folder["space_id"] = space_id
                    folder.pop("lists", None)
                    out.append(_none_if_empty(folder))
        return out

    def _lists(self, include_archived: bool) -> list[dict]:
        out = []
        for space_id in self._space_ids(include_archived):
            for archived in self._archived_values(include_archived):
                params = {"archived": archived}
                body = self._get(f"/space/{space_id}/list", params)
                for lst in body.get("lists") or []:
                    lst["space_id"] = space_id
                    lst["folder_id"] = None
                    out.append(_none_if_empty(lst))
                folders = self._get(f"/space/{space_id}/folder", params).get("folders") or []
                for folder in folders:
                    body = self._get(f"/folder/{folder['id']}/list", params)
                    for lst in body.get("lists") or []:
                        lst["space_id"] = space_id
                        lst["folder_id"] = folder["id"]
                        out.append(_none_if_empty(lst))
        return out

    # ---------------------------------------------------------------- incremental

    def _query_start(
        self, start_offset: dict, table_options: dict[str, str], default_lookback: int
    ) -> int | None:
        """Lower bound for the next incremental query.

        The lookback is applied once per trigger: the saved offset records the connector
        instance (``run``) that wrote it, and only a different instance re-reads the lookback
        window. Later batches of the same trigger resume exactly at the cursor.
        """
        if not start_offset or "cursor" not in start_offset:
            if "start_timestamp" in table_options:
                return _parse_timestamp_ms(table_options["start_timestamp"], "start_timestamp")
            return None
        cursor = int(start_offset["cursor"])
        if start_offset.get("run") == self._init_ts:
            return cursor
        lookback_ms = _int_option(table_options, "lookback_seconds", default_lookback)
        return max(0, cursor - lookback_ms * _MS_PER_SECOND)

    @staticmethod
    def _saved_cursor(start_offset: dict) -> int | None:
        if start_offset and "cursor" in start_offset:
            return int(start_offset["cursor"])
        return None

    # ---------------------------------------------------------------- tasks

    def _read_tasks(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        cursor = self._saved_cursor(start_offset)
        if cursor is not None and cursor >= self._init_ts:
            return iter([]), start_offset

        updated_gt = self._query_start(start_offset, table_options, _DEFAULT_TASK_LOOKBACK_SECONDS)
        max_records = _max_records_option(table_options)
        first_new = 0 if cursor is None else cursor + 1
        records = []
        for lst in _dedupe(self._lists(_bool_option(table_options, "include_archived"))):
            # Archived tasks are always read so that archiving a task updates its row.
            for archived in ("false", "true"):
                records.extend(
                    self._list_tasks(lst["id"], updated_gt, archived, max_records, first_new)
                )
        records = _dedupe(records, "date_updated")
        if not records:
            return iter([]), start_offset or {}

        records, _ = _cap_records(
            records, lambda r: int(r["date_updated"]), first_new, max_records
        )
        end_cursor = max(int(r["date_updated"]) for r in records)
        if cursor is not None:
            end_cursor = max(end_cursor, cursor)
        end_offset = {"cursor": end_cursor, "run": self._init_ts}
        return iter(self._shape_tasks(records)), end_offset

    def _list_tasks(
        self,
        list_id: str,
        updated_gt: int | None,
        archived: str,
        max_records: int | None,
        first_new: int,
    ) -> list[dict]:
        """All tasks of one list, or (with a cap) just enough of its oldest-updated prefix.

        With ``max_records`` the list is requested in ascending ``date_updated`` order and paging
        stops once ``max_records`` new tasks are held and the next value differs. If the API
        returns a page that is not ascending, the list is drained instead.
        """
        params = {"include_closed": "true", "subtasks": "true", "archived": archived}
        if max_records is not None:
            params.update({"order_by": "updated", "reverse": "false"})
        if updated_gt is not None:
            params["date_updated_gt"] = str(updated_gt)
        tasks: list[dict] = []
        ascending = True
        page = 0
        while True:
            params["page"] = str(page)
            body = self._get(f"/list/{list_id}/task", params)
            batch = body.get("tasks") or []
            values = [int(t["date_updated"]) for t in tasks + batch]
            ascending = ascending and values == sorted(values)
            tasks.extend(batch)
            if body.get("last_page") or len(batch) < TASKS_PAGE_SIZE:
                return tasks
            if max_records is not None and ascending:
                new_values = [v for v in values if v >= first_new]
                if len(new_values) >= max_records and new_values[-1] > new_values[max_records - 1]:
                    return tasks
            page += 1

    @staticmethod
    def _shape_tasks(records: list[dict]) -> list[dict]:
        for task in records:
            for field in task.get("custom_fields") or []:
                field["type_config"] = _as_json_string(field.get("type_config"))
                field["value"] = _as_json_string(field.get("value"))
        return [_none_if_empty(t) for t in records]

    # ---------------------------------------------------------- time entries

    def _read_time_entries(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        cursor = self._saved_cursor(start_offset)
        if cursor is not None and cursor >= self._init_ts:
            return iter([]), start_offset

        window_ms = (
            _int_option(table_options, "window_seconds", _DEFAULT_TIME_ENTRY_WINDOW_SECONDS)
            * _MS_PER_SECOND
        )
        if window_ms <= 0:
            raise ValueError("Option 'window_seconds' must be greater than zero")
        query_start = self._query_start(
            start_offset, table_options, _DEFAULT_TIME_ENTRY_LOOKBACK_SECONDS
        )
        if query_start is None:
            query_start = self._init_ts - _DEFAULT_TIME_ENTRY_START_SECONDS * _MS_PER_SECOND
        since = query_start if cursor is None else cursor
        window_end = min(since + window_ms, self._init_ts)
        if window_end <= since:
            return iter([]), start_offset or {}

        records = []
        for team in self._teams():
            records.extend(self._team_time_entries(team, query_start, window_end))
        records, deferred_start = _cap_records(
            _dedupe(records),
            lambda r: int(r["start"]),
            since,
            _max_records_option(table_options),
        )
        # A capped batch ends where the first deferred entry starts; the next call resumes there.
        cursor_end = window_end if deferred_start is None else deferred_start
        end_offset = {"cursor": cursor_end, "run": self._init_ts}
        return iter(self._shape_time_entries(records)), end_offset

    def _team_time_entries(self, team: dict, query_start: int, window_end: int) -> list[dict]:
        path = f"/team/{team['id']}/time_entries"
        base = {"start_date": str(query_start), "end_date": str(window_end)}
        records = []
        member_ids = [str(m["user"]["id"]) for m in team.get("members") or []]
        if member_ids and team["id"] not in self._no_member_access:
            try:
                for i in range(0, len(member_ids), _ASSIGNEE_BATCH):
                    batch = ",".join(member_ids[i : i + _ASSIGNEE_BATCH])
                    records.extend(self._get(path, {**base, "assignee": batch}).get("data") or [])
            except ClickupApiError as e:
                if e.status_code not in (401, 403):
                    raise
                logger.warning(
                    "ClickUp refused the member filter for team %s (HTTP %s); "
                    "reading only the token owner's time entries for it",
                    team["id"],
                    e.status_code,
                )
                self._no_member_access.add(team["id"])
        # Without ``assignee`` the API returns the token owner's own entries, which are
        # always readable (listing other users needs an Owner or Admin token).
        records.extend(self._get(path, base).get("data") or [])
        return records

    @staticmethod
    def _shape_time_entries(records: list[dict]) -> list[dict]:
        for entry in records:
            if not isinstance(entry.get("task"), dict):
                entry["task"] = None
        return [_none_if_empty(r) for r in records]
