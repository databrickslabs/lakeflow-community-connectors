"""Brevo (formerly Sendinblue) API v3 connector.

Tables: ``contacts`` (cdc), ``email_campaigns`` (cdc), ``email_events``
(append), ``lists`` (snapshot) and ``senders`` (snapshot).

Design notes
------------
- **Auth**: ``api-key`` header. Only picklable strings live on the instance.
- **contacts / email_campaigns**: neither endpoint can sort by modification
  time (``sort`` orders by creation) and campaigns have no modified-since
  filter at all. Because a partial read could miss rows whose cursor is below
  the max seen, every call drains the whole result set (contacts use the
  server-side ``modifiedSince`` filter, campaigns are filtered client-side).
  The optional ``max_records_per_batch`` is applied after the drain: rows are
  sorted by parsed ``modifiedAt`` and cut only where it changes, so later rows
  are deferred to the next call (which re-reads from the offset), never
  dropped. The offset is the max ``modifiedAt`` emitted. Cursors are parsed to timezone
  aware datetimes before any comparison. Only rows strictly newer than the
  cursor are emitted, so a row committed late with ``modifiedAt`` at or below
  the cursor is not ingested until it is modified again (see the README).
- **email_events**: day-granular ``startDate``/``endDate`` windows of
  ``window_days`` (default 30, max 90); empty windows are skipped within a
  call. Only fully completed UTC days (before the day the connector was
  created) are read, so a day is never read twice and the append table gets no
  duplicates; today's events arrive on the next day's run. The offset is the
  last day read (``YYYY-MM-DD``). The optional ``max_records_per_batch`` stops
  paging once reached but only cuts at a day boundary (rows are sorted
  ascending by date), so the rest of a day is never dropped or split.
- **Termination**: ``_init_ts`` is captured in ``__init__``; a cursor at or
  past it short-circuits to an empty read, and an unchanged max cursor leaves
  the offset unchanged.
- **Rate limits**: the events endpoint allows 5 requests/minute. 429s honor
  ``Retry-After`` (or Brevo's ``x-sib-ratelimit-reset``) before backing off
  exponentially with jitter.
"""

import json
import random
import time
from datetime import date, datetime, timedelta, timezone
from typing import Iterator, Optional

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.brevo.brevo_schemas import (
    CAMPAIGNS_PAGE_LIMIT,
    CONTACTS_PAGE_LIMIT,
    DEFAULT_WINDOW_DAYS,
    ERROR_BODY_LIMIT,
    EVENTS_PAGE_LIMIT,
    INITIAL_BACKOFF,
    LISTS_PAGE_LIMIT,
    MAX_ATTEMPTS,
    MAX_SLEEP_SECONDS,
    MAX_WINDOW_DAYS,
    REQUEST_TIMEOUT_SECONDS,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

_BASE_URL = "https://api.brevo.com/v3"


def _parse_ts(value: str) -> datetime:
    """Parse an ISO 8601 timestamp (``Z`` or numeric offset) to an aware UTC datetime."""
    ts = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _int_option(
    table_options: dict, name: str, default: Optional[int], minimum: int, maximum=None
) -> Optional[int]:
    raw = table_options.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        value = int(raw)
    except ValueError as e:
        raise ValueError(f"Table option '{name}' must be an integer, got {raw!r}") from e
    if value < minimum or (maximum is not None and value > maximum):
        bound = f">= {minimum}" if maximum is None else f"between {minimum} and {maximum}"
        raise ValueError(f"Table option '{name}' must be {bound}, got {value}")
    return value


class BrevoLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for the Brevo API."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        api_key = options.get("api_key")
        if not api_key:
            raise ValueError("Brevo connector requires an 'api_key' option.")
        self._api_key = api_key
        self._start_date = options.get("start_date")
        self._init_ts = datetime.now(timezone.utc)

    # ---- HTTP -----------------------------------------------------------

    @staticmethod
    def _retry_delay(resp, attempt: int) -> float:
        for header in ("Retry-After", "x-sib-ratelimit-reset"):
            raw = resp.headers.get(header) if resp is not None else None
            if raw is not None:
                try:
                    return min(max(float(raw), 0.0), MAX_SLEEP_SECONDS)
                except ValueError:
                    pass
        backoff = INITIAL_BACKOFF * (2**attempt)
        return min(backoff + random.uniform(0, backoff / 2), MAX_SLEEP_SECONDS)

    def _get(self, path: str, params: Optional[dict] = None) -> dict:
        """GET ``path`` and return the JSON body, retrying only transient failures."""
        headers = {"api-key": self._api_key, "accept": "application/json"}
        last = MAX_ATTEMPTS - 1
        for attempt in range(MAX_ATTEMPTS):
            try:
                resp = requests.get(
                    f"{_BASE_URL}{path}",
                    params=params or {},
                    headers=headers,
                    timeout=REQUEST_TIMEOUT_SECONDS,
                )
            except (requests.ConnectionError, requests.Timeout) as e:
                if attempt == last:
                    raise RuntimeError(
                        f"Brevo GET {path} failed after {MAX_ATTEMPTS} attempts: "
                        f"{type(e).__name__}"
                    ) from e
                time.sleep(self._retry_delay(None, attempt))
                continue
            if resp.status_code == 200:
                return resp.json()
            transient = resp.status_code == 429 or resp.status_code >= 500
            if transient and attempt < last:
                time.sleep(self._retry_delay(resp, attempt))
                continue
            raise RuntimeError(
                f"Brevo GET {path} failed with HTTP {resp.status_code}: "
                f"{resp.text[:ERROR_BODY_LIMIT]}"
            )
        raise RuntimeError(f"Brevo GET {path} failed")  # pragma: no cover

    def _read_pages(self, path: str, records_key: str, limit: int, params: dict) -> list[dict]:
        """Drain an offset/limit endpoint until a short page is returned."""
        records: list[dict] = []
        offset = 0
        while True:
            body = self._get(path, {**params, "limit": limit, "offset": offset})
            page = body.get(records_key) or []
            records.extend(page)
            if len(page) < limit:
                return records
            offset += limit

    # ---- interface ------------------------------------------------------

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
        start_offset = start_offset or {}
        if table_name in ("contacts", "email_campaigns"):
            return self._read_modified(table_name, start_offset, table_options)
        if table_name == "email_events":
            return self._read_email_events(start_offset, table_options)
        return self._read_snapshot(table_name)

    # ---- snapshot tables --------------------------------------------------

    def _read_snapshot(self, table_name: str) -> tuple[Iterator[dict], dict]:
        """Drain the full table; the empty end offset makes the next call a no-op stop."""
        if table_name == "lists":
            records = self._read_pages("/contacts/lists", "lists", LISTS_PAGE_LIMIT, {})
        else:
            records = self._get("/senders").get("senders") or []
        return iter(records), {}

    # ---- contacts / email_campaigns --------------------------------------

    def _start_cursor(self, start_offset: dict) -> Optional[datetime]:
        cursor = start_offset.get("cursor") or self._start_date
        return _parse_ts(cursor) if cursor else None

    def _read_modified(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        start = self._start_cursor(start_offset)
        if start is not None and start >= self._init_ts:
            return iter([]), start_offset
        if table_name == "contacts":
            params = {"sort": "asc"}
            if start is not None:
                params["modifiedSince"] = start.strftime("%Y-%m-%dT%H:%M:%S.") + (
                    f"{start.microsecond // 1000:03d}Z"
                )
            records = self._read_pages("/contacts", "contacts", CONTACTS_PAGE_LIMIT, params)
            records = [self._normalize_contact(r) for r in records]
        else:
            params = {"sort": "asc"}
            if str(table_options.get("exclude_html_content", "")).lower() == "true":
                params["excludeHtmlContent"] = "true"
            records = self._read_pages(
                "/emailCampaigns", "campaigns", CAMPAIGNS_PAGE_LIMIT, params
            )

        # modifiedSince may be inclusive and campaigns are unfiltered server-side:
        # only rows strictly newer than the cursor are new.
        if start is not None:
            records = [
                r for r in records if r.get("modifiedAt") and _parse_ts(r["modifiedAt"]) > start
            ]

        max_records = _int_option(table_options, "max_records_per_batch", None, 1)
        if max_records is not None:
            records = self._cap_by_cursor(records, max_records)

        max_raw, max_ts = None, None
        for r in records:
            raw = r.get("modifiedAt")
            if not raw:
                continue
            ts = _parse_ts(raw)
            if max_ts is None or ts > max_ts:
                max_raw, max_ts = raw, ts
        if max_ts is None:
            return iter(records), start_offset
        return iter(records), {"cursor": max_raw}

    @staticmethod
    def _cap_by_cursor(records: list[dict], cap: int) -> list[dict]:
        """Keep at most ``cap`` rows in ``modifiedAt`` order, cutting only where it changes.

        Rows without ``modifiedAt`` (first read only) are always kept.
        """
        kept, dated = [], []
        for r in records:
            if r.get("modifiedAt"):
                dated.append((_parse_ts(r["modifiedAt"]), r))
            else:
                kept.append(r)
        dated.sort(key=lambda pair: pair[0])
        end = min(cap, len(dated))
        while 0 < end < len(dated) and dated[end][0] == dated[end - 1][0]:
            end += 1
        return kept + [r for _, r in dated[:end]]

    @staticmethod
    def _normalize_contact(record: dict) -> dict:
        """Stringify the dynamic-typed values that map onto string columns."""
        out = dict(record)
        attributes = out.get("attributes")
        if isinstance(attributes, dict):
            out["attributes"] = {
                k: v if isinstance(v, str) or v is None else json.dumps(v)
                for k, v in attributes.items()
            }
        groups = out.get("consentGroups")
        if isinstance(groups, list):
            out["consentGroups"] = [g if isinstance(g, str) else json.dumps(g) for g in groups]
        return out

    # ---- email_events -----------------------------------------------------

    def _read_event_window(
        self, params: dict, max_records: Optional[int]
    ) -> tuple[list[dict], Optional[date]]:
        """Page one events window; with a cap, cut only where the event day changes.

        Returns the events and, when the window was cut, the last fully read day.
        """
        events: list[dict] = []
        offset = 0
        while True:
            body = self._get(
                "/smtp/statistics/events",
                {**params, "limit": EVENTS_PAGE_LIMIT, "offset": offset},
            )
            page = body.get("events") or []
            events.extend(page)
            if len(page) < EVENTS_PAGE_LIMIT:
                return events, None
            offset += EVENTS_PAGE_LIMIT
            if max_records is not None and len(events) >= max_records:
                days = [_parse_ts(e["date"]).date() for e in events]
                if days[0] < days[-1]:
                    keep = [e for e, d in zip(events, days) if d < days[-1]]
                    return keep, days[-1] - timedelta(days=1)

    def _read_email_events(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        window_days = _int_option(
            table_options, "window_days", DEFAULT_WINDOW_DAYS, 1, MAX_WINDOW_DAYS
        )
        max_records = _int_option(table_options, "max_records_per_batch", None, 1)
        last_complete_day = self._init_ts.date() - timedelta(days=1)

        cursor = start_offset.get("cursor")
        if cursor:
            first_day = date.fromisoformat(cursor) + timedelta(days=1)
        elif self._start_date:
            first_day = _parse_ts(self._start_date).date()
        else:
            first_day = self._init_ts.date() - timedelta(days=DEFAULT_WINDOW_DAYS)

        # Skip empty windows within one call so a long quiet stretch does not
        # cost one micro-batch per window; stop at the first window with rows.
        scan_start = first_day
        while first_day <= last_complete_day:
            last_day = min(first_day + timedelta(days=window_days - 1), last_complete_day)
            params = {
                "startDate": first_day.isoformat(),
                "endDate": last_day.isoformat(),
                "sort": "asc",
            }
            events, cut_day = self._read_event_window(params, max_records)
            if cut_day is not None:
                last_day = cut_day
            if events:
                records = [{**e, "link": e.get("link") or ""} for e in events]
                return iter(records), {"cursor": last_day.isoformat()}
            first_day = last_day + timedelta(days=1)
        if first_day == scan_start:
            return iter([]), start_offset
        return iter([]), {"cursor": last_complete_day.isoformat()}
