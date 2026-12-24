"""Snapchat Ads (Snap Marketing API) connector."""

import json
import logging
import random
import time
from datetime import date, datetime, time as dt_time, timedelta, timezone
from typing import Iterator
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.snapchat_ads.snapchat_ads_schemas import (
    ENTITY_TABLES,
    JSON_STRING_FIELDS,
    SNAPSHOT_TABLES,
    STATS_METRICS,
    STATS_TABLES,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

LOGGER = logging.getLogger(__name__)

BASE_URL = "https://adsapi.snapchat.com/v1"
TOKEN_URL = "https://accounts.snapchat.com/login/oauth2/access_token"
REQUEST_TIMEOUT = 30
MAX_RETRIES = 5
INITIAL_BACKOFF = 1.0
MAX_BACKOFF = 60.0
ERROR_BODY_CHARS = 300
DEFAULT_PAGE_SIZE = 500
MAX_STATS_WINDOW_DAYS = 31
DEFAULT_LOOKBACK_DAYS = 28
DEFAULT_HISTORY_DAYS = 30
STATS_ATTRIBUTION_OPTIONS = (
    "swipe_up_attribution_window",
    "view_attribution_window",
    "action_report_time",
)


def _parse_ts(value: str) -> datetime:
    """Parse an ISO 8601 timestamp (``Z`` or numeric offset) into an aware datetime."""
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _positive_int(options: dict[str, str], name: str, default: int | None) -> int | None:
    raw = options.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError as e:
        raise ValueError(f"Table option '{name}' must be an integer, got {raw!r}") from e
    if value <= 0:
        raise ValueError(f"Table option '{name}' must be positive, got {value}")
    return value


class SnapchatAdsLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for the Snapchat Marketing API."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        for key in ("client_id", "client_secret", "refresh_token"):
            if not options.get(key):
                raise ValueError(f"Missing required connection option '{key}'")
        self._client_id = options["client_id"]
        self._client_secret = options["client_secret"]
        self._refresh_token = options["refresh_token"]
        self._access_token: str | None = None
        # Reads never chase data newer than the connector instance; the next
        # trigger creates a fresh instance and continues from there.
        self._init_ts = datetime.now(timezone.utc)

    # ------------------------------------------------------------------ HTTP

    def _refresh_access_token(self) -> None:
        resp = self._send("POST", TOKEN_URL, auth=False, data={
            "grant_type": "refresh_token",
            "refresh_token": self._refresh_token,
            "client_id": self._client_id,
            "client_secret": self._client_secret,
        })
        token = resp.json().get("access_token")
        if not token:
            raise RuntimeError("Token endpoint response did not contain an access_token")
        self._access_token = token

    def _send(self, method: str, url: str, auth: bool = True, **kwargs) -> requests.Response:
        """Send a request, retrying only transient failures with bounded backoff.

        A 401 triggers one token refresh that does not consume the retry budget.
        """
        refreshed = False
        attempt = 0
        while True:
            if auth and self._access_token is None:
                self._refresh_access_token()
            headers = {"Authorization": f"Bearer {self._access_token}"} if auth else {}
            retry_after = None
            try:
                resp = requests.request(
                    method, url, headers=headers, timeout=REQUEST_TIMEOUT, **kwargs
                )
            except (requests.ConnectionError, requests.Timeout) as e:
                if attempt >= MAX_RETRIES:
                    raise RuntimeError(
                        f"{method} {url} failed after {MAX_RETRIES} retries: {e}"
                    ) from e
                error = e
            else:
                if resp.status_code == 401 and auth and not refreshed:
                    refreshed = True
                    self._refresh_access_token()
                    continue
                if resp.ok:
                    return resp
                if resp.status_code != 429 and resp.status_code < 500:
                    raise RuntimeError(
                        f"{method} {url} failed with HTTP {resp.status_code}: "
                        f"{resp.text[:ERROR_BODY_CHARS]}"
                    )
                if attempt >= MAX_RETRIES:
                    raise RuntimeError(
                        f"{method} {url} failed with HTTP {resp.status_code} after "
                        f"{MAX_RETRIES} retries: {resp.text[:ERROR_BODY_CHARS]}"
                    )
                retry_after = resp.headers.get("Retry-After")
                error = None
            delay = min(MAX_BACKOFF, INITIAL_BACKOFF * (2 ** attempt))
            delay = random.uniform(delay / 2, delay)
            if retry_after is not None and retry_after.strip().isdigit():
                delay = float(retry_after)
            LOGGER.warning("Transient failure on %s (%s); retrying in %.1fs", url,
                           error or f"HTTP {resp.status_code}", delay)
            time.sleep(delay)
            attempt += 1

    @staticmethod
    def _unwrap(body: dict, list_key: str, url: str) -> Iterator[dict]:
        """Yield the object inside each ``{sub_request_status, <singular>: {...}}`` element.

        Raises RuntimeError on a non-SUCCESS element so the cursor never advances past it.
        """
        for element in body.get(list_key) or []:
            status = element.get("sub_request_status")
            if status != "SUCCESS":
                raise RuntimeError(
                    f"{list_key} element from {url} has sub_request_status={status}: "
                    f"{str(element.get('request_status') or element)[:ERROR_BODY_CHARS]}"
                )
            for key, value in element.items():
                if key != "sub_request_status":
                    yield value
                    break

    def _iter_list(self, path: str, list_key: str, params: dict | None = None) -> Iterator[dict]:
        """Page through a list endpoint by following ``paging.next_link`` verbatim."""
        url = f"{BASE_URL}{path}"
        while url:
            body = self._send("GET", url, params=params).json()
            yield from self._unwrap(body, list_key, url)
            url = (body.get("paging") or {}).get("next_link")
            params = None

    # --------------------------------------------------------------- parents

    def _iter_organizations(self, page_size: int) -> Iterator[dict]:
        return self._iter_list("/me/organizations", "organizations", {"limit": page_size})

    def _iter_ad_accounts(self, page_size: int) -> Iterator[dict]:
        for org in self._iter_organizations(page_size):
            yield from self._iter_list(
                f"/organizations/{org['id']}/adaccounts", "adaccounts", {"limit": page_size}
            )

    # ------------------------------------------------------------- interface

    def list_tables(self) -> list[str]:
        return list(TABLE_METADATA)

    def _validate_table(self, table_name: str) -> None:
        if table_name not in TABLE_METADATA:
            raise ValueError(f"Unsupported table: {table_name!r}")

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
        page_size = _positive_int(table_options, "limit", DEFAULT_PAGE_SIZE)
        if table_name in SNAPSHOT_TABLES:
            return self._read_snapshot(table_name, page_size)
        if table_name in ENTITY_TABLES:
            return self._read_entities(table_name, start_offset, table_options, page_size)
        return self._read_stats(table_name, start_offset, table_options, page_size)

    # -------------------------------------------------------------- snapshot

    @staticmethod
    def _to_row(table_name: str, obj: dict) -> dict:
        row = dict(obj)
        for name in JSON_STRING_FIELDS.get(table_name, ()):
            if row.get(name) is not None:
                row[name] = json.dumps(row[name], sort_keys=True)
        return row

    def _read_snapshot(self, table_name: str, page_size: int) -> tuple[Iterator[dict], dict]:
        source = (
            self._iter_organizations(page_size)
            if table_name == "organizations"
            else self._iter_ad_accounts(page_size)
        )
        rows = [self._to_row(table_name, obj) for obj in source]
        return iter(rows), {}

    # -------------------------------------------------------------- entities

    def _read_entities(
        self, table_name: str, start_offset: dict, table_options: dict[str, str], page_size: int
    ) -> tuple[Iterator[dict], dict]:
        """List every ad account's entities and keep those updated after the cursor.

        The list endpoints have no server-side updated-since filter and no sort
        order, so the full list is read, filtered and sorted client side.
        ``max_records_per_batch`` is opt-in and only cuts where ``updated_at`` changes.
        """
        cap = _positive_int(table_options, "max_records_per_batch", None)
        cursor = (start_offset or {}).get("cursor")
        cursor_ts = _parse_ts(cursor) if cursor else None
        if cursor_ts is not None and cursor_ts >= self._init_ts:
            return iter([]), start_offset

        collection, _ = ENTITY_TABLES[table_name]
        candidates = []
        for account in self._iter_ad_accounts(page_size):
            for obj in self._iter_list(
                f"/adaccounts/{account['id']}/{collection}", collection, {"limit": page_size}
            ):
                updated = _parse_ts(obj["updated_at"])
                if cursor_ts is None or updated > cursor_ts:
                    candidates.append((updated, obj))
        if not candidates:
            return iter([]), start_offset or {}
        candidates.sort(key=lambda item: item[0])

        batch = self._cut_at_cursor_change(candidates, cap)
        rows = [self._to_row(table_name, obj) for _, obj in batch]
        return iter(rows), {"cursor": batch[-1][1]["updated_at"]}

    @staticmethod
    def _cut_at_cursor_change(candidates: list, cap: int | None) -> list:
        """Apply the opt-in cap without splitting rows that share one cursor value."""
        end = len(candidates)
        if cap is not None and cap < end:
            end = cap
            while end < len(candidates) and candidates[end][0] == candidates[end - 1][0]:
                end += 1
        return candidates[:end]

    # ----------------------------------------------------------------- stats

    def _read_stats(
        self, table_name: str, start_offset: dict, table_options: dict[str, str], page_size: int
    ) -> tuple[Iterator[dict], dict]:
        """Daily stats per campaign / ad, re-reading a lookback window each trigger.

        Without ``max_records_per_batch`` the offset is the UTC date of connector
        initialisation: once a trigger has read up to that date, further calls return
        immediately. With the cap, all rows are drained, sorted by day and cut only where
        the day changes; a cut returns ``{"cursor": <last day>, "resume": True}`` and the
        next call continues from the following day with no lookback.
        """
        init_day = self._init_ts.date()
        cap = _positive_int(table_options, "max_records_per_batch", None)
        cursor = (start_offset or {}).get("cursor")
        resume = bool((start_offset or {}).get("resume"))
        if cursor and not resume and date.fromisoformat(cursor) >= init_day:
            return iter([]), start_offset

        first_day = self._stats_first_day(cursor, resume, table_options)

        extra = {k: table_options[k] for k in STATS_ATTRIBUTION_OPTIONS if table_options.get(k)}
        rows = self._iter_stats(table_name, first_day, extra, page_size)
        done = {"cursor": init_day.isoformat()}
        if cap is None:
            return rows, done
        # Rows come entity by entity, so drain and sort by local day before cutting.
        ordered = sorted(
            ((_parse_ts(row["start_time"]).date(), row) for row in rows),
            key=lambda item: item[0],
        )
        batch = self._cut_at_cursor_change(ordered, cap)
        if len(batch) == len(ordered):
            return iter([row for _, row in batch]), done
        return (
            iter([row for _, row in batch]),
            {"cursor": batch[-1][0].isoformat(), "resume": True},
        )

    def _stats_first_day(self, cursor: str | None, resume: bool, table_options: dict) -> date:
        """First local day to request: after a cut, past the cursor minus lookback, or start."""
        if cursor and resume:
            first_day = date.fromisoformat(cursor) + timedelta(days=1)
        elif cursor:
            lookback = _positive_int(table_options, "lookback_days", DEFAULT_LOOKBACK_DAYS)
            first_day = date.fromisoformat(cursor) - timedelta(days=lookback)
        elif table_options.get("start_date"):
            try:
                first_day = date.fromisoformat(table_options["start_date"][:10])
            except ValueError as e:
                raise ValueError(
                    f"Table option 'start_date' must be YYYY-MM-DD, got "
                    f"{table_options['start_date']!r}"
                ) from e
        else:
            first_day = self._init_ts.date() - timedelta(days=DEFAULT_HISTORY_DAYS)
        return first_day

    def _iter_stats(
        self, table_name: str, first_day: date, extra_params: dict, page_size: int
    ) -> Iterator[dict]:
        _, segment = STATS_TABLES[table_name]
        for account in self._iter_ad_accounts(page_size):
            try:
                tz = ZoneInfo(account["timezone"])
            except (KeyError, ZoneInfoNotFoundError) as e:
                raise RuntimeError(
                    f"Ad account {account['id']} has no usable timezone for stats windows"
                ) from e
            # Never request future days: the last day read is today in the account's zone.
            last_day = self._init_ts.astimezone(tz).date()
            entities = self._iter_list(
                f"/adaccounts/{account['id']}/{segment}", segment, {"limit": page_size}
            )
            for entity in entities:
                day = first_day
                while day <= last_day:
                    window_end = min(day + timedelta(days=MAX_STATS_WINDOW_DAYS),
                                     last_day + timedelta(days=1))
                    params = {
                        "granularity": "DAY",
                        "start_time": self._midnight(day, tz),
                        "end_time": self._midnight(window_end, tz),
                        "fields": ",".join(STATS_METRICS),
                        **extra_params,
                    }
                    yield from self._stats_rows(segment, entity["id"], account["id"], params)
                    day = window_end

    @staticmethod
    def _midnight(day: date, tz: ZoneInfo) -> str:
        return datetime.combine(day, dt_time.min, tzinfo=tz).isoformat(timespec="milliseconds")

    def _stats_rows(
        self, segment: str, entity_id: str, account_id: str, params: dict
    ) -> Iterator[dict]:
        url = f"{BASE_URL}/{segment}/{entity_id}/stats"
        body = self._send("GET", url, params=params).json()
        for series in self._unwrap(body, "timeseries_stats", url):
            for point in series.get("timeseries") or []:
                row = {
                    "id": series.get("id", entity_id),
                    "type": series.get("type"),
                    "granularity": series.get("granularity"),
                    "ad_account_id": account_id,
                    "finalized_data_end_time": series.get("finalized_data_end_time"),
                    "conversion_data_processed_end_time": series.get(
                        "conversion_data_processed_end_time"
                    ),
                    "start_time": point.get("start_time"),
                    "end_time": point.get("end_time"),
                }
                row.update(point.get("stats") or {})
                yield row
