"""Cloudflare connector: accounts, zones, dns_records and audit_logs."""

import json
import random
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator, Optional

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.cloudflare.cloudflare_schemas import (
    JSON_STRING_FIELDS,
    SUPPORTED_TABLES,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

DEFAULT_BASE_URL = "https://api.cloudflare.com/client/v4"
REQUEST_TIMEOUT_SECONDS = 30
MAX_ATTEMPTS = 5
INITIAL_BACKOFF_SECONDS = 1.0
MAX_BACKOFF_SECONDS = 60.0
MAX_ERROR_BODY_CHARS = 300

ACCOUNTS_PER_PAGE = 50
ZONES_PER_PAGE = 50
DNS_RECORDS_PER_PAGE = 100
AUDIT_LOGS_PER_PAGE = 1000

DEFAULT_WINDOW_SECONDS = 86400
# Upper bound on windows read by one read_table call; remaining windows are
# deferred to the next call (the offset only advances over drained windows).
MAX_WINDOWS_PER_BATCH = 32
# ``since`` and ``before`` are exclusive; each window is widened by this
# amount on the ``since`` side and trimmed client-side so no boundary row is lost.
SINCE_MARGIN = timedelta(seconds=1)


def _parse_ts(value: str) -> datetime:
    """Parse an RFC3339 / ISO 8601 timestamp (``Z`` or numeric offset) to an aware UTC datetime."""
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    # Python 3.10 only accepts 3 or 6 fractional digits; normalise to 6.
    text = re.sub(r"\.(\d+)", lambda m: "." + m.group(1)[:6].ljust(6, "0"), text, count=1)
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as e:
        raise ValueError(f"Invalid timestamp: {value!r}") from e
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _format_ts(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _int_option(
    options: dict[str, str], name: str, default: Optional[int], minimum: int
) -> Optional[int]:
    """Read an integer table option that must be >= ``minimum``."""
    raw = options.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    message = f"Table option '{name}' must be an integer >= {minimum}, got {raw!r}"
    try:
        value = int(raw)
    except (TypeError, ValueError) as e:
        raise ValueError(message) from e
    if value < minimum:
        raise ValueError(message)
    return value


class CloudflareLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for the Cloudflare REST API (v4)."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        token = options.get("api_token")
        if not token:
            raise ValueError("Cloudflare connector requires 'api_token' in options")
        self.base_url = options.get("base_url", DEFAULT_BASE_URL).rstrip("/")
        # Reads never chase data newer than this, so a trigger always terminates.
        self._init_ts = datetime.now(timezone.utc)

        self._session = requests.Session()
        self._session.headers.update(
            {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        )

    # ------------------------------------------------------------------
    # LakeflowConnect interface
    # ------------------------------------------------------------------

    def list_tables(self) -> list[str]:
        return SUPPORTED_TABLES.copy()

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        self._validate_table(table_name)
        return TABLE_SCHEMAS[table_name]

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        self._validate_table(table_name)
        return TABLE_METADATA[table_name]

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> (Iterator[dict], dict):
        """Read a table.

        Snapshot tables (``accounts``, ``zones``, ``dns_records``) are drained in
        one call, ignore ``start_offset`` and return an empty offset.

        ``audit_logs`` is append-only and read in time windows of
        ``window_seconds`` (default 86400) starting from the offset cursor, else
        the ``start_date`` table option, else the oldest event. Each window is
        drained completely. A call reads at most ``MAX_WINDOWS_PER_BATCH``
        windows; when ``max_records_per_batch`` is set it also stops once at
        least that many rows were collected (best effort: a batch ends on a
        window boundary, never mid-window). ``lookback_seconds`` (default 0)
        re-reads that much time before the stored cursor at the start of each
        call to catch late-committed events; re-read events are appended again.
        """
        self._validate_table(table_name)
        if table_name == "accounts":
            return self._read_accounts(), {}
        if table_name == "zones":
            return self._read_zones(), {}
        if table_name == "dns_records":
            return self._read_dns_records(), {}
        return self._read_audit_logs(start_offset, table_options)

    # ------------------------------------------------------------------
    # Snapshot tables
    # ------------------------------------------------------------------

    def _read_accounts(self) -> Iterator[dict]:
        for record in self._paginate("/accounts", {}, ACCOUNTS_PER_PAGE):
            yield self._normalize("accounts", record)

    def _read_zones(self) -> Iterator[dict]:
        for record in self._list_zones():
            yield self._normalize("zones", record)

    def _read_dns_records(self) -> Iterator[dict]:
        for zone in self._list_zones():
            params = {"order": "created_on", "direction": "asc"}
            for record in self._paginate(
                f"/zones/{zone['id']}/dns_records", params, DNS_RECORDS_PER_PAGE
            ):
                record["zone_id"] = zone["id"]
                record["zone_name"] = zone.get("name")
                yield self._normalize("dns_records", record)

    def _list_zones(self) -> Iterator[dict]:
        return self._paginate("/zones", {}, ZONES_PER_PAGE)

    # ------------------------------------------------------------------
    # audit_logs (append, sliding time window)
    # ------------------------------------------------------------------

    def _read_audit_logs(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> (Iterator[dict], dict):
        window = timedelta(
            seconds=_int_option(table_options, "window_seconds", DEFAULT_WINDOW_SECONDS, 1)
        )
        max_records = _int_option(table_options, "max_records_per_batch", None, 1)
        lookback = timedelta(seconds=_int_option(table_options, "lookback_seconds", 0, 0))

        cursor = self._audit_start_cursor(start_offset, table_options)
        if cursor is None or cursor >= self._init_ts:
            return iter([]), start_offset

        account_ids = [a["id"] for a in self._paginate("/accounts", {}, ACCOUNTS_PER_PAGE)]
        records: list[dict] = []
        read_from = cursor - lookback
        windows_read = 0
        while cursor < self._init_ts and windows_read < MAX_WINDOWS_PER_BATCH:
            window_end = min(cursor + window, self._init_ts)
            for account_id in account_ids:
                records.extend(self._fetch_audit_window(account_id, read_from, window_end))
            cursor = read_from = window_end
            windows_read += 1
            if max_records is not None and len(records) >= max_records:
                break
        return iter(records), {"cursor": _format_ts(cursor)}

    def _audit_start_cursor(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> Optional[datetime]:
        if start_offset and start_offset.get("cursor"):
            return _parse_ts(start_offset["cursor"])
        start_date = table_options.get("start_date")
        if start_date:
            try:
                return _parse_ts(start_date)
            except ValueError as e:
                raise ValueError(f"Table option 'start_date' is invalid: {e}") from e
        # Auto-discover: the oldest event across all accounts.
        oldest: Optional[datetime] = None
        for account in self._paginate("/accounts", {}, ACCOUNTS_PER_PAGE):
            body = self._get(
                f"/accounts/{account['id']}/audit_logs",
                {"page": 1, "per_page": 1, "direction": "asc"},
            )
            for record in body.get("result") or []:
                when = _parse_ts(record["when"])
                if oldest is None or when < oldest:
                    oldest = when
        return oldest

    def _fetch_audit_window(
        self, account_id: str, start: datetime, end: datetime
    ) -> list[dict]:
        """Return events with ``start <= when < end`` for one account."""
        params = {
            "since": _format_ts(start - SINCE_MARGIN),
            "before": _format_ts(end),
            "direction": "asc",
        }
        rows = []
        for record in self._paginate(
            f"/accounts/{account_id}/audit_logs", params, AUDIT_LOGS_PER_PAGE
        ):
            when = _parse_ts(record["when"])
            if when < start or when >= end:
                continue
            record["account_id"] = account_id
            rows.append(self._normalize("audit_logs", record))
        return rows

    # ------------------------------------------------------------------
    # HTTP helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _validate_table(table_name: str) -> None:
        if table_name not in TABLE_SCHEMAS:
            raise ValueError(f"Unsupported table: {table_name!r}")

    @staticmethod
    def _normalize(table_name: str, record: dict) -> dict:
        for name in JSON_STRING_FIELDS[table_name]:
            value = record.get(name)
            if value is not None and not isinstance(value, str):
                record[name] = json.dumps(value, sort_keys=True)
        for field in TABLE_SCHEMAS[table_name].fields:
            record.setdefault(field.name, None)
        return record

    def _paginate(self, path: str, params: dict, per_page: int) -> Iterator[dict]:
        """Yield every record of a page-numbered list endpoint until an empty page."""
        page = 1
        while True:
            body = self._get(path, {**params, "page": page, "per_page": per_page})
            result = body.get("result") or []
            if not result:
                return
            yield from result
            total_pages = (body.get("result_info") or {}).get("total_pages")
            if total_pages is not None and page >= total_pages:
                return
            page += 1

    def _get(self, path: str, params: dict) -> dict[str, Any]:
        """GET with bounded retries on transient failures (network errors, 429, 5xx)."""
        url = f"{self.base_url}{path}"
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                resp = self._session.get(url, params=params, timeout=REQUEST_TIMEOUT_SECONDS)
            except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
                if attempt == MAX_ATTEMPTS:
                    raise RuntimeError(
                        f"Cloudflare request to {path} failed after {MAX_ATTEMPTS} attempts: {e}"
                    ) from e
                time.sleep(self._backoff(attempt, None))
                continue

            if resp.status_code == 429 or resp.status_code >= 500:
                if attempt == MAX_ATTEMPTS:
                    raise RuntimeError(
                        f"Cloudflare API {path} returned {resp.status_code} after "
                        f"{MAX_ATTEMPTS} attempts: {resp.text[:MAX_ERROR_BODY_CHARS]}"
                    )
                time.sleep(self._backoff(attempt, resp.headers.get("Retry-After")))
                continue

            if resp.status_code != 200:
                raise RuntimeError(
                    f"Cloudflare API {path} returned {resp.status_code}: "
                    f"{resp.text[:MAX_ERROR_BODY_CHARS]}"
                )
            try:
                body = resp.json()
            except ValueError as e:
                raise RuntimeError(
                    f"Cloudflare API {path} returned invalid JSON: "
                    f"{resp.text[:MAX_ERROR_BODY_CHARS]}"
                ) from e
            if body.get("success") is False:
                raise RuntimeError(
                    f"Cloudflare API {path} reported failure: "
                    f"{json.dumps(body.get('errors'))[:MAX_ERROR_BODY_CHARS]}"
                )
            return body
        raise AssertionError("unreachable")  # pragma: no cover

    @staticmethod
    def _backoff(attempt: int, retry_after: Optional[str]) -> float:
        """Seconds to sleep: a numeric Retry-After, else exponential backoff with jitter."""
        if retry_after is not None:
            try:
                return max(0.0, float(retry_after))
            except ValueError:
                pass
        delay = min(INITIAL_BACKOFF_SECONDS * 2 ** (attempt - 1), MAX_BACKOFF_SECONDS)
        return delay * (0.5 + random.random() / 2)
