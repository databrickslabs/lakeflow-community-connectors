"""Sentry connector: projects, teams, issues, releases and organization members."""

import random
import time
import re
from datetime import datetime, timedelta, timezone
from typing import Iterator, Optional

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.sentry.sentry_schemas import (
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

_TIMEOUT = 30
_MAX_RETRIES = 5
_INITIAL_BACKOFF = 1.0
_MAX_BACKOFF = 60.0
_ERROR_BODY_LIMIT = 300
_PAGE_SIZE = 100
_LOOKBACK = timedelta(seconds=60)
_DEFAULT_WINDOW_SECONDS = 86400
_HOSTNAME = re.compile(r"^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?(:\d{1,5})?$")

# Endpoints for the org-level snapshot tables and their fixed query params.
_SNAPSHOT_REQUESTS = {
    "projects": ("projects", {"per_page": _PAGE_SIZE}),
    "teams": ("teams", {"per_page": _PAGE_SIZE, "detailed": "0"}),
    # The members endpoint documents no page-size parameter.
    "organization_members": ("members", {}),
}


def _parse_ts(value: str) -> datetime:
    """Parse an ISO-8601 timestamp (``Z`` or numeric offset) into an aware datetime."""
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _format_ts(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class SentryLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for the Sentry Web API."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        token = options.get("auth_token")
        organization = options.get("organization")
        if not token:
            raise ValueError("Sentry connector requires 'auth_token'")
        if not organization:
            raise ValueError("Sentry connector requires 'organization'")
        hostname = options.get("hostname") or "sentry.io"
        if not _HOSTNAME.match(hostname):
            raise ValueError(
                f"Invalid 'hostname' {hostname!r}: give a bare host such as 'de.sentry.io'"
            )
        self._organization = organization
        self._base_url = f"https://{hostname}/api/0"
        self._headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        self._projects = [p.strip() for p in options.get("projects", "").split(",") if p.strip()]
        # Reads never chase data newer than the connector's creation time.
        self._init_ts = datetime.now(timezone.utc)
        self._lookback_done: set[str] = set()

    # ------------------------------------------------------------------
    # LakeflowConnect interface
    # ------------------------------------------------------------------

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
        if table_name == "issues":
            return self._read_issues(start_offset, table_options)
        if table_name == "releases":
            return self._read_releases(start_offset, table_options)
        return self._read_snapshot(table_name)

    # ------------------------------------------------------------------
    # Table readers
    # ------------------------------------------------------------------

    def _read_snapshot(self, table_name: str) -> tuple[Iterator[dict], dict]:
        """Drain every page; the empty end offset makes the next call a no-op."""
        suffix, params = _SNAPSHOT_REQUESTS[table_name]
        url = f"{self._base_url}/organizations/{self._organization}/{suffix}/"
        return iter(list(self._paginate(url, dict(params)))), {}

    def _read_issues(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read issues whose ``lastSeen`` is after the cursor, project by project."""
        return self._read_incremental("issues", "lastSeen", start_offset, table_options)

    def _read_releases(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read releases created after the cursor."""
        return self._read_incremental("releases", "dateCreated", start_offset, table_options)

    def _read_incremental(
        self, table: str, cursor_field: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Shared incremental read for ``issues`` and ``releases``.

        Sentry returns both newest-first, so a window is always drained fully before the
        cursor moves. Without ``max_records_per_batch`` the window is everything after the
        cursor. With it, the read is bounded to ``window_seconds`` at a time (empty windows
        are skipped inside the call) so each call does bounded API work.

        For ``issues`` the first read after the connector is created starts
        ``_LOOKBACK`` before the cursor to catch late-indexed rows; the overlap rows are
        re-emitted and upserted by ``id``. Later reads in the same run use the cursor
        exactly, so a run always terminates.
        """
        cursor = self._start_cursor(start_offset, table_options)
        if cursor is not None and cursor >= self._init_ts:
            return iter([]), start_offset

        cap = self._max_records(table_options)
        window = None
        if cap is not None and cursor is not None:
            window = timedelta(seconds=self._window_seconds(table_options))

        lower = cursor
        lookback = (
            table == "issues" and cursor is not None and table not in self._lookback_done
        )
        if lookback:
            lower = cursor - _LOOKBACK
        self._lookback_done.add(table)

        skipped = False
        while True:
            upper = lower + window if window is not None else None
            if upper is not None and upper >= self._init_ts:
                upper = None
            records = self._fetch(table, lower, upper)
            if cursor is not None and table == "releases":
                # The start filter may be inclusive; drop rows already ingested.
                records = [r for r in records if _parse_ts(r[cursor_field]) > cursor]
            if records or upper is None:
                break
            lower = cursor = upper
            skipped = True
            lookback = False

        if not records and skipped:
            return iter([]), {"cursor": _format_ts(lower)}
        return self._finish_incremental(
            records, cursor_field, start_offset, table_options, lookback
        )

    def _fetch(self, table: str, lower: Optional[datetime], upper: Optional[datetime]) -> list:
        if table == "issues":
            query = f"lastSeen:>{_format_ts(lower)}" if lower is not None else ""
            if upper is not None:
                query += f" lastSeen:<={_format_ts(upper)}"
            params = {"query": query, "sort": "date", "limit": _PAGE_SIZE, "collapse": "stats"}
            records = []
            for slug in self._project_slugs():
                url = f"{self._base_url}/projects/{self._organization}/{slug}/issues/"
                records.extend(self._paginate(url, dict(params)))
            return records

        params = {"per_page": _PAGE_SIZE, "sort": "date"}
        if self._projects:
            params["project"] = self._release_project_ids()
        if lower is not None:
            # Sentry requires start and end together.
            params["start"] = _format_ts(lower)
            params["end"] = _format_ts(upper or self._init_ts)
        url = f"{self._base_url}/organizations/{self._organization}/releases/"
        return list(self._paginate(url, params))

    def _release_project_ids(self) -> list[str]:
        """The releases ``project`` filter takes project ids; resolve configured slugs."""
        if all(p.isdigit() for p in self._projects):
            return list(self._projects)
        ids = {
            p["slug"]: str(p["id"])
            for p in self._paginate(
                f"{self._base_url}/organizations/{self._organization}/projects/",
                {"per_page": _PAGE_SIZE},
            )
        }
        unknown = [p for p in self._projects if not p.isdigit() and p not in ids]
        if unknown:
            raise ValueError(f"Unknown project slug(s) in 'projects': {unknown}")
        return [p if p.isdigit() else ids[p] for p in self._projects]

    @staticmethod
    def _window_seconds(table_options: dict[str, str]) -> int:
        raw = table_options.get("window_seconds", _DEFAULT_WINDOW_SECONDS)
        try:
            seconds = int(raw)
        except ValueError as e:
            raise ValueError(f"window_seconds must be an integer, got {raw!r}") from e
        if seconds < 1:
            raise ValueError("window_seconds must be at least 1")
        return seconds

    @staticmethod
    def _finish_incremental(
        records: list[dict],
        cursor_field: str,
        start_offset: dict,
        table_options: dict[str, str],
        lookback: bool,
    ) -> tuple[Iterator[dict], dict]:
        """Return the batch and its end offset.

        Sentry returns newest-first, so the whole window is already drained. With the
        opt-in ``max_records_per_batch`` the rows are sorted ascending by parsed cursor
        and cut only where the cursor value changes; the deferred rows are read by the
        next call, which resumes after the last returned cursor.

        A lookback read can return only already-ingested cursor values, which would leave
        the cursor unchanged, and the framework discards a batch whose offset did not
        change. So a lookback batch also bumps ``seq`` in the offset; the following
        strict read returns nothing and keeps that offset, which ends the run.
        """
        if not records:
            return iter([]), start_offset
        cap = SentryLakeflowConnect._max_records(table_options)
        records = sorted(records, key=lambda r: _parse_ts(r[cursor_field]))
        if cap is not None and len(records) > cap:
            last = _parse_ts(records[cap - 1][cursor_field])
            stop = cap
            while stop < len(records) and _parse_ts(records[stop][cursor_field]) == last:
                stop += 1
            records = records[:stop]
        end = {"cursor": records[-1][cursor_field]}
        if lookback:
            end["seq"] = int((start_offset or {}).get("seq", 0)) + 1
        return iter(records), end

    @staticmethod
    def _max_records(table_options: dict[str, str]) -> Optional[int]:
        raw = table_options.get("max_records_per_batch")
        if raw is None:
            return None
        try:
            cap = int(raw)
        except ValueError as e:
            raise ValueError(f"max_records_per_batch must be an integer, got {raw!r}") from e
        if cap < 1:
            raise ValueError("max_records_per_batch must be at least 1")
        return cap

    @staticmethod
    def _start_cursor(start_offset: dict, table_options: dict[str, str]) -> Optional[datetime]:
        """Resolve the starting cursor: prior offset, then ``start_timestamp``, else None."""
        raw = (start_offset or {}).get("cursor") or table_options.get("start_timestamp")
        if not raw:
            return None
        try:
            return _parse_ts(raw)
        except ValueError as e:
            raise ValueError(f"Invalid timestamp {raw!r}; expected ISO-8601") from e

    def _project_slugs(self) -> list[str]:
        if self._projects:
            return self._projects
        url = f"{self._base_url}/organizations/{self._organization}/projects/"
        return [p["slug"] for p in self._paginate(url, {"per_page": _PAGE_SIZE})]

    # ------------------------------------------------------------------
    # HTTP
    # ------------------------------------------------------------------

    def _paginate(self, url: str, params: dict) -> Iterator[dict]:
        """Yield records, following the ``Link: rel="next"`` cursor until results=false."""
        while True:
            resp = self._get(url, params)
            yield from resp.json()
            nxt = resp.links.get("next")
            if not nxt or nxt.get("results") != "true" or not nxt.get("cursor"):
                return
            params["cursor"] = nxt["cursor"]

    def _get(self, url: str, params: dict) -> requests.Response:
        """GET with bounded retries on transient failures only."""
        backoff = _INITIAL_BACKOFF
        attempt = 0
        while True:
            retry_after = None
            try:
                resp = requests.get(url, headers=self._headers, params=params, timeout=_TIMEOUT)
            except (requests.ConnectionError, requests.Timeout) as e:
                if attempt == _MAX_RETRIES:
                    raise RuntimeError(f"Sentry request to {url} failed: {e}") from e
            else:
                if resp.status_code == 200:
                    return resp
                if resp.status_code != 429 and resp.status_code < 500:
                    raise RuntimeError(
                        f"Sentry API error {resp.status_code} for {url}: "
                        f"{resp.text[:_ERROR_BODY_LIMIT]}"
                    )
                if attempt == _MAX_RETRIES:
                    raise RuntimeError(
                        f"Sentry API error {resp.status_code} for {url} after retries: "
                        f"{resp.text[:_ERROR_BODY_LIMIT]}"
                    )
                header = resp.headers.get("Retry-After", "")
                retry_after = float(header) if header.isdigit() else None
            if retry_after is not None:
                delay = min(retry_after, _MAX_BACKOFF)
            else:
                delay = backoff + random.uniform(0, backoff / 2)
                backoff = min(backoff * 2, _MAX_BACKOFF)
            time.sleep(delay)
            attempt += 1

    @staticmethod
    def _validate_table(table_name: str) -> None:
        if table_name not in TABLE_SCHEMAS:
            raise ValueError(f"Unsupported table: {table_name!r}")
