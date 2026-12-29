"""Recurly connector: incremental (``cdc``) reads of six site-wide list endpoints."""

import json
import random
import re
import time
from datetime import datetime, timezone
from typing import Iterator

import requests
from pyspark.sql.types import ArrayType, StringType, StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.recurly.recurly_schemas import (
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

BASE_URLS = {"us": "https://v3.recurly.com", "eu": "https://v3.eu.recurly.com"}
ACCEPT_HEADER = "application/vnd.recurly.v2021-02-25"
PAGE_SIZE = 200
MAX_ATTEMPTS = 5
MAX_RETRY_DELAY = 120.0
ERROR_BODY_LIMIT = 300
REQUEST_TIMEOUT = (10, 60)

_FRACTION = re.compile(r"\.(\d+)(?=[+-]|$)")


class RecurlyLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for Recurly (REST API v3, ``v2021-02-25``)."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        api_key = options.get("api_key")
        if not api_key:
            raise ValueError("Recurly connection option 'api_key' is required")
        region = options.get("region", "us").strip().lower() or "us"
        if region not in BASE_URLS:
            raise ValueError(
                f"Unsupported Recurly region '{region}'; use one of {sorted(BASE_URLS)}"
            )
        self._base_url = BASE_URLS[region]
        self._auth = (api_key, "")
        # Cap reads at init time so a trigger never chases newly arriving data.
        self._init_ts = datetime.now(timezone.utc).replace(microsecond=0)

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
        max_records = _parse_max_records(table_options)

        offset_cursor = (start_offset or {}).get("cursor")
        offset_dt = _parse_timestamp(offset_cursor) if offset_cursor else None
        if offset_dt is not None and offset_dt >= self._init_ts:
            return iter([]), start_offset

        begin_dt = offset_dt
        if begin_dt is None and table_options.get("start_date"):
            begin_dt = _parse_timestamp(table_options["start_date"])

        params = {
            "limit": str(PAGE_SIZE),
            "sort": "updated_at",
            "order": "asc",
            "end_time": _format_time(self._init_ts),
        }
        if begin_dt is not None:
            params["begin_time"] = _format_time(begin_dt)

        if max_records:
            return self._read_capped(table_name, params, offset_dt, start_offset, max_records)
        return self._read_window(table_name, params, offset_dt, start_offset)

    def _read_capped(
        self,
        table_name: str,
        params: dict,
        offset_dt: datetime | None,
        start_offset: dict,
        max_records: int,
    ) -> tuple[Iterator[dict], dict]:
        """Buffer at most ``max_records`` new rows, extended to the end of the last cursor value."""
        kept: list[dict] = []
        counted = 0
        last_dt = None
        last_raw = None
        for record, record_dt in self._window_rows(table_name, params, self._init_ts):
            # Rows share a cursor value only if they are all kept or all deferred.
            if counted >= max_records and record_dt != last_dt:
                break
            kept.append(record)
            # Re-read boundary rows (at or before the saved cursor) do not count toward the
            # cap, so every batch makes progress even when the cap is smaller than their number.
            if offset_dt is None or record_dt > offset_dt:
                counted += 1
            last_dt, last_raw = record_dt, record["updated_at"]

        # With an inclusive begin_time the boundary rows come back again; nothing newer
        # means this trigger has caught up.
        if not kept or (offset_dt is not None and last_dt <= offset_dt):
            return iter([]), start_offset or {}
        schema = TABLE_SCHEMAS[table_name]
        return (_normalize(record, schema) for record in kept), {"cursor": last_raw}

    def _read_window(
        self, table_name: str, params: dict, offset_dt: datetime | None, start_offset: dict
    ) -> tuple[Iterator[dict], dict]:
        """Stream the whole window page by page; one ``limit=1`` desc probe fixes the end offset."""
        probe = self._get(
            f"{self._base_url}/{table_name}", {**params, "limit": "1", "order": "desc"}
        ).get("data")
        if not isinstance(probe, list):
            raise RuntimeError(f"Recurly {table_name} response is missing a 'data' list")
        if not probe:
            return iter([]), start_offset or {}
        end_raw = probe[0]["updated_at"]
        end_dt = _parse_timestamp(end_raw)
        if end_dt > self._init_ts:
            end_dt, end_raw = self._init_ts, _format_time(self._init_ts)
        if offset_dt is not None and end_dt <= offset_dt:
            return iter([]), start_offset
        schema = TABLE_SCHEMAS[table_name]
        rows = (
            _normalize(record, schema)
            for record, _ in self._window_rows(table_name, params, end_dt)
        )
        return rows, {"cursor": end_raw}

    def _window_rows(
        self, table_name: str, params: dict, end_dt: datetime
    ) -> Iterator[tuple[dict, datetime]]:
        """Yield rows with their parsed cursor, guarding the server-side window and ordering.

        Rows after ``end_dt`` are left for the next trigger; rows out of ascending order would
        make resuming from the max cursor unsafe, so they fail the read.
        """
        previous = None
        for record in self._iter_records(table_name, params):
            record_dt = _parse_timestamp(record.get("updated_at"))
            if record_dt > end_dt:
                return
            if previous is not None and record_dt < previous:
                raise RuntimeError(f"Recurly {table_name} returned rows out of updated_at order")
            previous = record_dt
            yield record, record_dt

    def _validate_table(self, table_name: str) -> None:
        if table_name not in TABLE_SCHEMAS:
            raise ValueError(
                f"Table '{table_name}' is not supported. Supported tables: {list(TABLE_SCHEMAS)}"
            )

    def _iter_records(self, table_name: str, params: dict) -> Iterator[dict]:
        """Follow the server-provided ``next`` link until ``has_more`` is false."""
        url = f"{self._base_url}/{table_name}"
        while True:
            body = self._get(url, params)
            data = body.get("data")
            if not isinstance(data, list):
                raise RuntimeError(f"Recurly {table_name} response is missing a 'data' list")
            yield from data
            if not body.get("has_more"):
                return
            next_link = body.get("next")
            if not next_link:
                raise RuntimeError(f"Recurly {table_name} reported has_more without a 'next' link")
            url = next_link if next_link.startswith("http") else f"{self._base_url}{next_link}"
            if not url.startswith(self._base_url):
                raise RuntimeError(f"Recurly {table_name} returned a next link on another host")
            params = None

    def _get(self, url: str, params: dict | None) -> dict:
        headers = {"Accept": ACCEPT_HEADER, "Content-Type": "application/json"}
        attempt = 0
        while True:
            last_attempt = attempt == MAX_ATTEMPTS - 1
            try:
                response = requests.get(
                    url,
                    params=params,
                    headers=headers,
                    auth=self._auth,
                    timeout=REQUEST_TIMEOUT,
                    allow_redirects=False,
                )
            except (requests.ConnectionError, requests.Timeout) as e:
                if last_attempt:
                    raise RuntimeError("Recurly request failed after retries") from e
                time.sleep(_backoff(attempt))
                attempt += 1
                continue

            status = response.status_code
            if (status == 429 or status >= 500) and not last_attempt:
                time.sleep(_retry_delay(response.headers, attempt))
                attempt += 1
                continue
            if status != 200:
                raise RuntimeError(
                    f"Recurly GET {url.split('?')[0]} failed (HTTP {status}): "
                    f"{response.text[:ERROR_BODY_LIMIT]}"
                )
            try:
                body = response.json()
            except ValueError as e:
                raise RuntimeError("Recurly returned invalid JSON") from e
            if not isinstance(body, dict):
                raise RuntimeError("Recurly returned an unexpected response envelope")
            return body


def _parse_max_records(table_options: dict[str, str]) -> int | None:
    raw = table_options.get("max_records_per_batch")
    if raw in (None, ""):
        return None
    try:
        value = int(raw)
    except (TypeError, ValueError) as e:
        raise ValueError("'max_records_per_batch' must be a positive integer") from e
    if value <= 0:
        raise ValueError("'max_records_per_batch' must be a positive integer")
    return value


def _parse_timestamp(value) -> datetime:
    """Parse an ISO 8601 timestamp (``Z`` or numeric offset) into aware UTC; naive means UTC."""
    if not isinstance(value, str) or not value:
        raise ValueError(f"Recurly timestamp must be a non-empty string, got {value!r}")
    # Python 3.10's fromisoformat only accepts 3 or 6 fractional digits.
    normalized = _FRACTION.sub(
        lambda m: "." + m.group(1)[:6].ljust(6, "0"), value.replace("Z", "+00:00"), count=1
    )
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as e:
        raise ValueError(f"Invalid ISO 8601 timestamp: {value!r}") from e
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _format_time(value: datetime) -> str:
    """Format as UTC seconds; truncating the lower bound only re-reads rows (upsert-safe)."""
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _backoff(attempt: int) -> float:
    return min(MAX_RETRY_DELAY, 2**attempt + random.uniform(0, 1))


def _retry_delay(headers, attempt: int) -> float:
    """Sleep for a numeric Retry-After when present, else exponential backoff with jitter."""
    retry_after = headers.get("Retry-After")
    if retry_after is not None:
        try:
            return min(MAX_RETRY_DELAY, max(0.0, float(retry_after)))
        except ValueError:
            pass
    return _backoff(attempt)


def _normalize(value, data_type):
    """Serialize nested objects declared as StringType to JSON; leave other values as parsed."""
    if value is None:
        return None
    if isinstance(data_type, StructType) and isinstance(value, dict):
        return {f.name: _normalize(value.get(f.name), f.dataType) for f in data_type.fields}
    if isinstance(data_type, ArrayType) and isinstance(value, list):
        return [_normalize(item, data_type.elementType) for item in value]
    if isinstance(data_type, StringType) and isinstance(value, (dict, list)):
        return json.dumps(value)
    return value
