"""Netlify connector: accounts, sites, deploys, forms and submissions."""

import logging
import random
import re
import time
from datetime import datetime, timezone
from typing import Iterator

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.netlify.netlify_schemas import (
    SHAPERS,
    SUPPORTED_TABLES,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

logger = logging.getLogger(__name__)

BASE_URL = "https://api.netlify.com/api/v1"
PER_PAGE = 100
REQUEST_TIMEOUT = 30
MAX_RETRIES = 5
INITIAL_BACKOFF = 1.0
MAX_BACKOFF = 60.0
MAX_ERROR_BODY_CHARS = 300

_TRANSIENT_STATUS = {429, 500, 502, 503, 504}
_FRACTION_RE = re.compile(r"\.(\d+)")

# Child tables fan out over every site.
_CHILD_PATHS = {
    "deploys": "/sites/{site_id}/deploys",
    "forms": "/sites/{site_id}/forms",
    "submissions": "/sites/{site_id}/submissions",
}
# Endpoints that accept page/per_page (forms and accounts do not).
_PAGED_TABLES = {"sites", "deploys", "submissions"}


def parse_timestamp(value: str) -> datetime:
    """Parse an ISO-8601 timestamp (``Z`` or numeric offset) into an aware datetime."""
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    # Python < 3.11 only accepts 3 or 6 fractional digits.
    text = _FRACTION_RE.sub(lambda m: "." + m.group(1)[:6].ljust(6, "0"), text, count=1)
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


class NetlifyLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for the Netlify REST API."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        token = options.get("api_token")
        if not token:
            raise ValueError("Netlify connector requires the 'api_token' option")
        self._token = token
        # A trigger must not chase data written after it started.
        self._init_ts = datetime.now(timezone.utc)
        self._listings: dict = {}

    # ------------------------------------------------------------------
    # LakeflowConnect interface
    # ------------------------------------------------------------------

    def list_tables(self) -> list[str]:
        return list(SUPPORTED_TABLES)

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        self._validate_table(table_name)
        return TABLE_SCHEMAS[table_name]

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        self._validate_table(table_name)
        return dict(TABLE_METADATA[table_name])

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read a table.

        Netlify offers no server-side change filter and no documented sort order,
        so the whole listing is drained once per connector instance (one trigger)
        and held in memory, sorted ascending by parsed cursor. Later calls in the
        same trigger, including every batch of a capped read, are served from that
        listing without new requests. Data written after the listing was drained is
        picked up by the next trigger.

        The optional ``max_records_per_batch`` option caps a batch. It limits the
        rows handed to Spark per batch, not memory or API requests. The cut is made
        only where the cursor value changes, so later rows are deferred, never dropped.

        The offset is ``{"cursor": <raw cursor>, "seen_ids": [<ids at that cursor>]}``.
        Rows are taken when their cursor is newer than the offset, or equal to it and
        not yet seen, so rows that share the stored cursor value and appear later
        are neither dropped nor repeated.
        """
        self._validate_table(table_name)
        metadata = TABLE_METADATA[table_name]

        if metadata["ingestion_type"] == "snapshot":
            # Snapshot reads ignore start_offset and end with an empty offset.
            return iter([SHAPERS[table_name](r) for r in self._read_all(table_name)]), {}

        cap = self._max_records(table_options)
        since_raw = start_offset.get("cursor") if start_offset else None
        since = parse_timestamp(since_raw) if since_raw else None
        if since is not None and since >= self._init_ts:
            return iter([]), start_offset
        seen = set(start_offset.get("seen_ids", [])) if since_raw else set()

        dated, undated = self._listing(table_name, metadata["cursor_field"])
        pending = [
            e for e in dated
            if since is None or e[0] > since or (e[0] == since and e[2] not in seen)
        ]
        first_read = since is None
        if not pending and not (first_read and undated):
            return iter([]), start_offset or {}

        rows = list(undated) if first_read else []
        if not pending:
            # Rows exist but none carry a cursor; nothing to checkpoint.
            return iter(rows), start_offset or {}

        batch = self._cut_batch(pending, cap)
        rows += [e[3] for e in batch]
        return iter(rows), self._next_offset(batch, since, seen)

    @staticmethod
    def _next_offset(batch: list, since: datetime | None, seen: set) -> dict:
        """Checkpoint the last cursor plus the ids of every row sharing it."""
        last_ts, last_raw = batch[-1][0], batch[-1][1]
        ids = {e[2] for e in batch if e[0] == last_ts}
        if since is not None and last_ts == since:
            ids |= seen
        return {"cursor": last_raw, "seen_ids": sorted(ids)}

    def _listing(self, table_name: str, cursor_field: str):
        """Drain a table once per instance; return (dated sorted by cursor, undated)."""
        if table_name not in self._listings:
            shape = SHAPERS[table_name]
            dated = []
            undated = []
            for record in self._read_all(table_name):
                raw = record.get(cursor_field)
                if raw is None:
                    # Without a cursor the row cannot be ordered; emitted on the first read only.
                    undated.append(shape(record))
                else:
                    dated.append((parse_timestamp(raw), raw, record.get("id"), shape(record)))
            dated.sort(key=lambda entry: entry[0])
            self._listings[table_name] = (dated, undated)
        return self._listings[table_name]

    @staticmethod
    def _cut_batch(pending: list, cap: int | None) -> list:
        """Cut sorted rows only where the cursor value changes."""
        end = len(pending)
        if cap is not None and cap < end:
            end = cap
            while end < len(pending) and pending[end][0] == pending[end - 1][0]:
                end += 1
        return pending[:end]

    @staticmethod
    def _max_records(table_options: dict[str, str]) -> int | None:
        value = table_options.get("max_records_per_batch")
        if value is None:
            return None
        try:
            cap = int(value)
        except ValueError as e:
            raise ValueError(f"max_records_per_batch must be an integer, got {value!r}") from e
        if cap <= 0:
            raise ValueError(f"max_records_per_batch must be positive, got {cap}")
        return cap

    # ------------------------------------------------------------------
    # Reading helpers
    # ------------------------------------------------------------------

    def _validate_table(self, table_name: str) -> None:
        if table_name not in SUPPORTED_TABLES:
            raise ValueError(
                f"Table '{table_name}' is not supported. Supported tables: {SUPPORTED_TABLES}"
            )

    def _read_all(self, table_name: str) -> Iterator[dict]:
        """Yield every record of a table, fanning out over sites for child tables."""
        if table_name == "accounts":
            yield from self._paginate("/accounts", paged=False)
        elif table_name == "sites":
            yield from self._paginate("/sites", paged=True)
        else:
            paged = table_name in _PAGED_TABLES
            for site in self._paginate("/sites", paged=True):
                site_id = site["id"]
                path = _CHILD_PATHS[table_name].format(site_id=site_id)
                try:
                    for record in self._paginate(path, paged=paged):
                        record.setdefault("site_id", site_id)
                        yield record
                except FileNotFoundError:
                    logger.warning(
                        "Site %s not found while reading %s; skipped", site_id, table_name
                    )

    def _paginate(self, path: str, paged: bool) -> Iterator[dict]:
        """Yield records across pages; follows ``Link rel=next`` when present."""
        url = BASE_URL + path
        params = {"page": 1, "per_page": PER_PAGE} if paged else None
        page = 1
        while url:
            response = self._get(url, params)
            items = response.json()
            if not isinstance(items, list):
                raise RuntimeError(f"Unexpected response from {path}: expected a JSON array")
            yield from items
            next_link = response.links.get("next", {}).get("url")
            if next_link:
                url, params = next_link, None
            elif paged and len(items) >= PER_PAGE:
                page += 1
                url, params = BASE_URL + path, {"page": page, "per_page": PER_PAGE}
            else:
                url = None

    # ------------------------------------------------------------------
    # HTTP
    # ------------------------------------------------------------------

    def _get(self, url: str, params: dict | None) -> requests.Response:
        """GET with bounded retries on transient failures only."""
        headers = {"Authorization": f"Bearer {self._token}", "Accept": "application/json"}
        backoff = INITIAL_BACKOFF
        for attempt in range(MAX_RETRIES):
            last = attempt == MAX_RETRIES - 1
            try:
                response = requests.get(
                    url, params=params, headers=headers, timeout=REQUEST_TIMEOUT
                )
            except (requests.ConnectionError, requests.Timeout) as e:
                # requests.SSLError is a ConnectionError subclass.
                if last:
                    raise RuntimeError(
                        f"Netlify request failed after {MAX_RETRIES} attempts: {e}"
                    ) from e
                self._sleep(backoff)
                backoff = min(backoff * 2, MAX_BACKOFF)
                continue

            status = response.status_code
            if status == 200:
                return response
            if status in _TRANSIENT_STATUS:
                if last:
                    raise RuntimeError(
                        f"Netlify API still failing after {MAX_RETRIES} attempts: "
                        f"HTTP {status} {self._body(response)}"
                    )
                retry_after = self._retry_after(response)
                if retry_after is not None:
                    time.sleep(retry_after)
                else:
                    self._sleep(backoff)
                    backoff = min(backoff * 2, MAX_BACKOFF)
                continue
            if status == 404:
                raise FileNotFoundError(url)
            if status == 401:
                raise RuntimeError("Netlify rejected the api_token (HTTP 401)")
            raise RuntimeError(f"Netlify API error: HTTP {status} {self._body(response)}")
        raise RuntimeError("unreachable")  # pragma: no cover

    @staticmethod
    def _retry_after(response: requests.Response) -> float | None:
        value = response.headers.get("Retry-After")
        if value is None:
            return None
        try:
            return min(max(float(value), 0.0), MAX_BACKOFF)
        except ValueError:
            return None

    @staticmethod
    def _body(response: requests.Response) -> str:
        return response.text[:MAX_ERROR_BODY_CHARS]

    @staticmethod
    def _sleep(backoff: float) -> None:
        """Exponential backoff with jitter."""
        time.sleep(backoff * (0.5 + random.random() / 2))
