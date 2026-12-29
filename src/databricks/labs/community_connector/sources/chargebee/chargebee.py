"""Chargebee connector (Billing REST API v2, read-only)."""

import json
import logging
import random
import re
import time
from datetime import datetime, timezone
from typing import Iterator, Optional

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.chargebee.chargebee_schemas import (
    JSON_FIELDS,
    TABLES,
)

logger = logging.getLogger(__name__)

PAGE_LIMIT = 100
REQUEST_TIMEOUT = 60
MAX_RETRIES = 5
INITIAL_BACKOFF = 1.0
MAX_BACKOFF = 60.0
BODY_SNIPPET_CHARS = 300
DEFAULT_WINDOW_SECONDS = 86400
DEFAULT_LOOKBACK_SECONDS = 5
DEFAULT_MAX_RECORDS_PER_BATCH = 10000
_SITE_PATTERN = re.compile(r"[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?")
INCOMPATIBLE_CATALOG_CODE = "configuration_incompatible"


class ChargebeeAPIError(RuntimeError):
    """Non-retryable Chargebee API failure."""

    def __init__(self, message: str, api_error_code: Optional[str]):
        super().__init__(message)
        self.api_error_code = api_error_code


def _parse_start_date(value: str) -> int:
    """Parse an ISO-8601 timestamp (``Z`` or numeric offset) into epoch seconds."""
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError as e:
        raise ValueError(f"Invalid start_date '{value}': expected ISO-8601 timestamp") from e
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp())


def _int_option(table_options: dict, name: str, default: int, minimum: int) -> int:
    raw = table_options.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        value = int(raw)
    except ValueError as e:
        raise ValueError(f"Table option '{name}' must be an integer, got '{raw}'") from e
    if value < minimum:
        raise ValueError(f"Table option '{name}' must be at least {minimum}, got {value}")
    return value


class ChargebeeLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for the Chargebee Billing API.

    Incremental tables are read in bounded ``updated_at[after]`` /
    ``updated_at[before]`` windows. Each window is drained completely
    (credit_notes cannot be sorted by ``updated_at``), and the offset
    advances to the window end. ``max_records_per_batch`` only
    stops the connector from starting further windows once reached, so no rows
    are dropped or truncated.
    """

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        site = options.get("site")
        api_key = options.get("site_api_key")
        if not site or not api_key:
            raise ValueError("Chargebee connector requires 'site' and 'site_api_key'")
        if not _SITE_PATTERN.fullmatch(site):
            raise ValueError(
                "Chargebee 'site' must be only the site sub-domain (letters, digits, hyphens), "
                "for example 'acme' for acme.chargebee.com"
            )
        self._base_url = f"https://{site}.chargebee.com/api/v2"
        self._api_key = api_key
        start_date = options.get("start_date")
        self._start_epoch = _parse_start_date(start_date) if start_date else None
        # Cap reads at init time so a trigger never chases newly written data.
        self._init_ts = int(time.time())
        # (table, deleted) pairs whose first read already applied the lookback.
        self._lookback_applied: set[tuple[str, bool]] = set()

    # ------------------------------------------------------------------ metadata

    def list_tables(self) -> list[str]:
        return list(TABLES)

    def _config(self, table_name: str) -> dict:
        if table_name not in TABLES:
            raise ValueError(f"Unsupported table '{table_name}'. Supported: {list(TABLES)}")
        return TABLES[table_name]

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        return self._config(table_name)["schema"]

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        cfg = self._config(table_name)
        return {
            "primary_keys": ["id"],
            "cursor_field": "updated_at",
            "ingestion_type": "cdc_with_deletes" if cfg["supports_deleted"] else "cdc",
        }

    # --------------------------------------------------------------------- reads

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        self._config(table_name)
        return self._read_windows(table_name, start_offset, table_options, deleted=False)

    def read_table_deletes(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        if not self._config(table_name)["supports_deleted"]:
            raise ValueError(f"Table '{table_name}' does not support deleted records")
        return self._read_windows(table_name, start_offset, table_options, deleted=True)

    def _read_windows(
        self, table_name: str, start_offset: dict, table_options: dict, deleted: bool
    ) -> tuple[Iterator[dict], dict]:
        window = _int_option(table_options, "window_seconds", DEFAULT_WINDOW_SECONDS, 1)
        max_records = _int_option(
            table_options, "max_records_per_batch", DEFAULT_MAX_RECORDS_PER_BATCH, 1
        )
        lookback = _int_option(table_options, "lookback_seconds", DEFAULT_LOOKBACK_SECONDS, 0)

        cursor = int(start_offset["cursor"]) if start_offset and "cursor" in start_offset else None
        if cursor is None:
            cursor = self._initial_cursor(table_name)
            if cursor is None:
                # Empty table: nothing to read, next trigger starts after init time.
                return iter([]), {"cursor": self._init_ts}
        if cursor >= self._init_ts:
            return iter([]), start_offset or {"cursor": cursor}

        key = (table_name, deleted)
        since = cursor
        if key not in self._lookback_applied:
            self._lookback_applied.add(key)
            since = cursor - lookback

        records: list[dict] = []
        while True:
            until = min(cursor + window, self._init_ts)
            records.extend(self._fetch_window(table_name, since, until, deleted))
            cursor = until
            since = cursor
            if cursor >= self._init_ts or len(records) >= max_records:
                break
        return iter(records), {"cursor": cursor}

    def _initial_cursor(self, table_name: str) -> Optional[int]:
        """First lower bound: ``start_date`` if given, else the oldest record."""
        if self._start_epoch is not None:
            return self._start_epoch
        cfg = self._config(table_name)
        params = [("limit", 1), ("sort_by[asc]", cfg["sort_field"])]
        if cfg["supports_deleted"]:
            params.append(("include_deleted", "true"))
        page = self._list_page(table_name, params)
        rows = page.get("list") or []
        if not rows:
            return None
        record = rows[0][cfg["envelope"]]
        stamps = [record[f] for f in ("updated_at", "date") if record.get(f) is not None]
        return int(min(stamps)) if stamps else 0

    def _fetch_window(self, table_name: str, since: int, until: int, deleted: bool) -> list[dict]:
        cfg = self._config(table_name)
        base = [
            ("limit", PAGE_LIMIT),
            ("sort_by[asc]", cfg["sort_field"]),
            # ``after``/``before`` are exclusive, so widen by one second to cover
            # the inclusive window [since, until].
            ("updated_at[after]", since - 1),
            ("updated_at[before]", until + 1),
        ]
        if cfg["supports_deleted"]:
            base.append(("include_deleted", "true" if deleted else "false"))
        out: list[dict] = []
        offset = None
        while True:
            params = list(base)
            if offset:
                params.append(("offset", offset))
            page = self._list_page(table_name, params)
            for row in page.get("list") or []:
                record = row[cfg["envelope"]]
                if deleted and record.get("deleted") is not True:
                    continue
                out.append(self._normalize(record))
            offset = page.get("next_offset")
            if not offset:
                return out

    @staticmethod
    def _normalize(record: dict) -> dict:
        for name in JSON_FIELDS:
            if record.get(name) is not None:
                record[name] = json.dumps(record[name])
        return record

    # ---------------------------------------------------------------------- HTTP

    def _list_page(self, table_name: str, params: list) -> dict:
        resource = self._config(table_name)["resource"]
        try:
            return self._get(f"{self._base_url}/{resource}", params)
        except ChargebeeAPIError as e:
            if table_name == "item_prices" and e.api_error_code == INCOMPATIBLE_CATALOG_CODE:
                logger.warning(
                    "Skipping item_prices: site is on Product Catalog 1.0 (%s)", e.api_error_code
                )
                return {"list": []}
            raise

    def _get(self, url: str, params: list) -> dict:
        for attempt in range(MAX_RETRIES + 1):
            try:
                resp = requests.get(
                    url, params=params, auth=(self._api_key, ""), timeout=REQUEST_TIMEOUT
                )
            except (requests.ConnectionError, requests.Timeout) as e:
                if attempt == MAX_RETRIES:
                    raise RuntimeError(f"Chargebee request to {url} failed: {e}") from e
                self._sleep(attempt, None)
                continue

            if resp.status_code == 200:
                return resp.json()
            snippet = resp.text[:BODY_SNIPPET_CHARS]
            if resp.status_code == 429 or resp.status_code >= 500:
                if attempt == MAX_RETRIES:
                    raise RuntimeError(
                        f"Chargebee API {resp.status_code} after {MAX_RETRIES} retries: {snippet}"
                    )
                self._sleep(attempt, resp.headers.get("Retry-After"))
                continue
            raise ChargebeeAPIError(
                f"Chargebee API error {resp.status_code}: {snippet}",
                self._api_error_code(resp),
            )
        raise RuntimeError("unreachable")  # pragma: no cover

    @staticmethod
    def _api_error_code(resp: requests.Response) -> Optional[str]:
        try:
            body = resp.json()
        except ValueError:
            return None
        return body.get("api_error_code") if isinstance(body, dict) else None

    @staticmethod
    def _sleep(attempt: int, retry_after: Optional[str]) -> None:
        delay = None
        if retry_after is not None:
            try:
                delay = float(retry_after)
            except ValueError:
                delay = None
        if delay is None:
            delay = min(MAX_BACKOFF, INITIAL_BACKOFF * 2**attempt) * random.uniform(0.5, 1.0)
        time.sleep(max(delay, 0.0))
