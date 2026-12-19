"""YouTube Analytics connector (``reports.query`` of the YouTube Analytics API v2).

Tables:
    * ``channel_daily_metrics`` - one row per channel and day.
    * ``video_daily_metrics``   - one row per channel, video and day.

Both tables are read incrementally with a sliding window over the ``day``
dimension. Past days are restated by YouTube, so every trigger re-reads the last
``lookback_days`` days and rows are upserted on the primary key.
"""

import logging
import random
import time
from datetime import date, datetime, timedelta, timezone
from typing import Iterator, Optional

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.youtube_analytics.youtube_analytics_schemas import (  # noqa: E501  pylint: disable=line-too-long
    ANALYTICS_PAGE_SIZE,
    ANALYTICS_URL,
    DATA_API_PAGE_SIZE,
    DATA_API_URL,
    DEFAULT_LOOKBACK_DAYS,
    DEFAULT_START_DAYS_BACK,
    DEFAULT_WINDOW_DAYS,
    ERROR_BODY_LIMIT,
    INITIAL_BACKOFF,
    MAX_BACKOFF,
    MAX_RETRIES,
    MAX_VIDEO_IDS_PER_QUERY,
    METRIC_NAMES,
    RATE_LIMIT_REASONS,
    REQUEST_TIMEOUT,
    RETRIABLE_STATUS_CODES,
    TABLE_DIMENSIONS,
    TABLE_METADATA,
    TABLE_SCHEMAS,
    TOKEN_URL,
)


logger = logging.getLogger(__name__)


class YoutubeApiError(RuntimeError):
    """A non-retryable HTTP error from a YouTube API."""

    def __init__(self, message: str, status_code: int) -> None:
        super().__init__(message)
        self.status_code = status_code


def _parse_day(value: str, what: str) -> date:
    """Parse a ``YYYY-MM-DD`` string into a date."""
    try:
        return date.fromisoformat(str(value))
    except ValueError as e:
        raise ValueError(f"{what} must be a YYYY-MM-DD date, got {value!r}") from e


def _int_option(table_options: dict[str, str], name: str, default: Optional[int]) -> Optional[int]:
    """Read a positive/zero integer table option."""
    raw = table_options.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        value = int(raw)
    except ValueError as e:
        raise ValueError(f"Table option '{name}' must be an integer, got {raw!r}") from e
    if value < 0 or (name != "lookback_days" and value == 0):
        raise ValueError(f"Table option '{name}' is out of range: {value}")
    return value


class YoutubeAnalyticsLakeflowConnect(LakeflowConnect):  # pylint: disable=too-many-instance-attributes
    """LakeflowConnect implementation for the YouTube Analytics API."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        for key in ("client_id", "client_secret", "refresh_token"):
            if not options.get(key):
                raise ValueError(f"Missing required connection option '{key}'")
        self._client_id = options["client_id"]
        self._client_secret = options["client_secret"]
        self._refresh_token = options["refresh_token"]
        self._channel_option = options.get("channel_id") or "MINE"

        self._access_token: Optional[str] = None
        self._channel_id: Optional[str] = None
        self._uploads_playlist: Optional[str] = None
        self._video_ids: Optional[list[str]] = None
        # Tables whose lookback was already applied in this trigger.
        self._lookback_applied: set[str] = set()
        # Set when the multi-video query is rejected with HTTP 400.
        self._single_video_mode = False
        # Reads never go past this day, so a trigger always terminates.
        init_time = datetime.now(timezone.utc)
        self._init_date = init_time.date()
        # Stamped on every offset so a lookback re-read that ends on the same
        # day still yields a new offset (an unchanged offset drops the rows).
        self._as_of = init_time.isoformat()

    # ------------------------------------------------------------------
    # HTTP
    # ------------------------------------------------------------------
    def _refresh_access_token(self) -> None:
        body = self._send(
            "POST",
            TOKEN_URL,
            data={
                "grant_type": "refresh_token",
                "client_id": self._client_id,
                "client_secret": self._client_secret,
                "refresh_token": self._refresh_token,
            },
            authorized=False,
        )
        token = body.get("access_token")
        if not token:
            raise RuntimeError("Token endpoint response did not contain an access_token")
        self._access_token = token

    @staticmethod
    def _is_rate_limited(resp: requests.Response) -> bool:
        if resp.status_code == 429:
            return True
        if resp.status_code != 403:
            return False
        try:
            errors = resp.json().get("error", {}).get("errors", [])
        except ValueError:
            return False
        return any(e.get("reason") in RATE_LIMIT_REASONS for e in errors)

    @staticmethod
    def _sleep_seconds(resp: Optional[requests.Response], attempt: int) -> float:
        if resp is not None:
            retry_after = resp.headers.get("Retry-After", "")
            if retry_after.isdigit():
                return float(retry_after)
        backoff = min(INITIAL_BACKOFF * (2**attempt), MAX_BACKOFF)
        return backoff + random.uniform(0, backoff / 2)

    def _send(self, method: str, url: str, params=None, data=None, authorized: bool = True) -> dict:
        """Send a request and return the JSON body.

        Transient failures (connection errors, timeouts, 429, 5xx and Google
        rate-limit 403s) are retried with bounded backoff. A 401 refreshes the
        access token once without consuming the retry budget. Any other error
        status fails immediately.
        """
        attempt = 0
        token_refreshed = False
        while True:
            headers = {}
            if authorized:
                if self._access_token is None:
                    self._refresh_access_token()
                headers["Authorization"] = f"Bearer {self._access_token}"
            resp = None
            try:
                resp = requests.request(
                    method, url, params=params, data=data, headers=headers, timeout=REQUEST_TIMEOUT
                )
            except (requests.ConnectionError, requests.Timeout) as e:
                if attempt >= MAX_RETRIES:
                    raise RuntimeError(f"Request to {url} failed after retries: {e}") from e
                time.sleep(self._sleep_seconds(None, attempt))
                attempt += 1
                continue

            if resp.status_code == 401 and authorized and not token_refreshed:
                self._refresh_access_token()
                token_refreshed = True
                continue
            if resp.status_code in RETRIABLE_STATUS_CODES or self._is_rate_limited(resp):
                if attempt >= MAX_RETRIES:
                    raise RuntimeError(
                        f"Request to {url} failed with HTTP {resp.status_code} after retries: "
                        f"{resp.text[:ERROR_BODY_LIMIT]}"
                    )
                time.sleep(self._sleep_seconds(resp, attempt))
                attempt += 1
                continue
            if resp.status_code != 200:
                raise YoutubeApiError(
                    f"Request to {url} failed with HTTP {resp.status_code}: "
                    f"{resp.text[:ERROR_BODY_LIMIT]}",
                    resp.status_code,
                )
            return resp.json()

    # ------------------------------------------------------------------
    # Channel and video discovery (YouTube Data API v3)
    # ------------------------------------------------------------------
    def _resolve_channel(self) -> None:
        if self._channel_id is not None:
            return
        params = {"part": "id,contentDetails"}
        if self._channel_option == "MINE":
            params["mine"] = "true"
        else:
            params["id"] = self._channel_option
        body = self._send("GET", f"{DATA_API_URL}/channels", params=params)
        items = body.get("items") or []
        if not items:
            raise RuntimeError(f"No channel found for channel_id={self._channel_option!r}")
        self._channel_id = items[0]["id"]
        self._uploads_playlist = items[0]["contentDetails"]["relatedPlaylists"]["uploads"]

    def _list_video_ids(self) -> list[str]:
        if self._video_ids is not None:
            return self._video_ids
        self._resolve_channel()
        ids: list[str] = []
        seen: set[str] = set()
        page_token = None
        while True:
            params = {
                "part": "contentDetails",
                "playlistId": self._uploads_playlist,
                "maxResults": str(DATA_API_PAGE_SIZE),
            }
            if page_token:
                params["pageToken"] = page_token
            body = self._send("GET", f"{DATA_API_URL}/playlistItems", params=params)
            for item in body.get("items") or []:
                video_id = item["contentDetails"]["videoId"]
                if video_id not in seen:
                    seen.add(video_id)
                    ids.append(video_id)
            page_token = body.get("nextPageToken")
            if not page_token:
                break
        self._video_ids = ids
        return ids

    # ------------------------------------------------------------------
    # LakeflowConnect interface
    # ------------------------------------------------------------------
    def list_tables(self) -> list[str]:
        return list(TABLE_SCHEMAS)

    def _validate_table(self, table_name: str) -> None:
        if table_name not in TABLE_SCHEMAS:
            raise ValueError(
                f"Table '{table_name}' is not supported. Supported tables: {self.list_tables()}"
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
        lookback_days = _int_option(table_options, "lookback_days", DEFAULT_LOOKBACK_DAYS)
        window_days = _int_option(table_options, "window_days", DEFAULT_WINDOW_DAYS)
        max_records = _int_option(table_options, "max_records_per_batch", None)

        cursor = _parse_day(start_offset["cursor"], "offset cursor") if start_offset else None
        window_start = self._window_start(table_name, cursor, lookback_days, table_options)
        if window_start > self._init_date:
            return iter([]), start_offset
        window_end = min(window_start + timedelta(days=window_days - 1), self._init_date)
        final_window = window_end == self._init_date

        new_cursor = window_end
        capped = False
        if max_records is None:
            rows = self._fetch_rows(table_name, window_start, window_end)
        else:
            # Fetch one day at a time and stop at the first day boundary that
            # reaches the cap, so memory and requests stay bounded and the
            # deferred days are simply read by the next call.
            rows = []
            day = window_start
            while day <= window_end:
                rows.extend(self._fetch_rows(table_name, day, day))
                if len(rows) >= max_records and day < window_end:
                    new_cursor = day
                    capped = True
                    final_window = False
                    break
                day += timedelta(days=1)
        if final_window:
            # Data for the most recent days may not be available yet: only
            # advance to the last day that was actually returned.
            if not rows:
                return iter([]), start_offset
            new_cursor = _parse_day(rows[-1]["day"], "day")
        if not capped and cursor is not None and new_cursor < cursor:
            new_cursor = cursor

        end_offset = {"cursor": new_cursor.isoformat(), "as_of": self._as_of}
        return iter(rows), end_offset

    # ------------------------------------------------------------------
    # Reading helpers
    # ------------------------------------------------------------------
    def _window_start(
        self,
        table_name: str,
        cursor: Optional[date],
        lookback_days: int,
        table_options: dict[str, str],
    ) -> date:
        if cursor is None:
            # A fresh table has nothing to restate; later reads continue after the cursor.
            self._lookback_applied.add(table_name)
            configured = table_options.get("start_date")
            if configured:
                return _parse_day(configured, "Table option 'start_date'")
            return self._init_date - timedelta(days=DEFAULT_START_DAYS_BACK)
        if table_name not in self._lookback_applied:
            # Re-read recent days once per trigger: YouTube restates them.
            self._lookback_applied.add(table_name)
            return cursor - timedelta(days=lookback_days)
        return cursor + timedelta(days=1)

    def _fetch_rows(self, table_name: str, start: date, end: date) -> list[dict]:
        self._resolve_channel()
        if table_name == "channel_daily_metrics":
            rows = self._query_report(start, end, TABLE_DIMENSIONS[table_name], "day")
        else:
            rows = []
            video_ids = self._list_video_ids()
            for i in range(0, len(video_ids), MAX_VIDEO_IDS_PER_QUERY):
                chunk = video_ids[i : i + MAX_VIDEO_IDS_PER_QUERY]
                rows.extend(self._fetch_video_chunk(start, end, chunk))
        rows.sort(key=lambda r: (_parse_day(r["day"], "day"), r.get("video", "")))
        return rows

    def _fetch_video_chunk(self, start: date, end: date, chunk: list[str]) -> list[dict]:
        """Query up to 500 videos at once; fall back to one query per video.

        The multi-video ``video,day`` combination is not a listed dimension
        combination, so the API may answer HTTP 400 "query is not supported".
        In that case every video is queried on its own (``dimensions=day``).
        """
        if not self._single_video_mode:
            try:
                return self._query_report(
                    start, end, TABLE_DIMENSIONS["video_daily_metrics"], "day,video",
                    video_filter="video==" + ",".join(chunk),
                )
            except YoutubeApiError as e:
                if e.status_code != 400:
                    raise
                logger.warning("Multi-video report rejected (%s); querying videos one by one", e)
                self._single_video_mode = True
        rows: list[dict] = []
        for video_id in chunk:
            rows.extend(
                self._query_report(
                    start, end, "day", "day", video_filter=f"video=={video_id}", video=video_id
                )
            )
        return rows

    def _query_report(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self,
        start: date,
        end: date,
        dimensions: str,
        sort: str,
        video_filter: Optional[str] = None,
        video: Optional[str] = None,
    ) -> list[dict]:
        params = {
            "ids": f"channel=={self._channel_option}",
            "startDate": start.isoformat(),
            "endDate": end.isoformat(),
            "metrics": ",".join(METRIC_NAMES),
            "dimensions": dimensions,
            "sort": sort,
            "maxResults": str(ANALYTICS_PAGE_SIZE),
        }
        if video_filter is not None:
            params["filters"] = video_filter

        records: list[dict] = []
        start_index = 1
        while True:
            params["startIndex"] = str(start_index)
            body = self._send("GET", ANALYTICS_URL, params=params)
            page = body.get("rows") or []
            if not page:
                break
            names = [h["name"] for h in body["columnHeaders"]]
            for row in page:
                record = dict(zip(names, row))
                record["channel_id"] = self._channel_id
                if video is not None:
                    record["video"] = video
                records.append(record)
            start_index += len(page)
        return records
