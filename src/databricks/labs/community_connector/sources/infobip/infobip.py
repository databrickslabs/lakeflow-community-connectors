"""Infobip connector: SMS and email message logs, read in time windows."""

import logging
import math
import random
import time
from datetime import datetime, timedelta, timezone
from typing import Iterator, Sequence

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import (
    LakeflowConnect,
    SupportsPartitionedStream,
)
from databricks.labs.community_connector.sources.infobip.infobip_schemas import (
    INITIAL_BACKOFF,
    MAX_RETRIES,
    MAX_RETRY_DELAY,
    REQUEST_TIMEOUT,
    RETENTION_SECONDS,
    RETRIABLE_STATUS_CODES,
    TABLE_ENDPOINTS,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

DEFAULT_WINDOW_SECONDS = 3600
DEFAULT_WINDOWS_PER_BATCH = 24
DEFAULT_LIMIT = 1000
DEFAULT_LOOKBACK_SECONDS = 3600

_LOG = logging.getLogger(__name__)


def _parse_ts(value: str) -> datetime:
    """Parse an ISO-8601 timestamp (``Z``, ``+01:00`` or ``+0100``) to aware UTC."""
    text = value.strip().replace("Z", "+00:00")
    if len(text) > 5 and text[-5] in "+-" and text[-3] != ":":
        text = text[:-2] + ":" + text[-2:]
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).isoformat(timespec="milliseconds")


def _api_ts(ts: datetime) -> str:
    """Format as Infobip's ``yyyy-MM-dd'T'HH:mm:ss.SSSZ``."""
    ts = ts.astimezone(timezone.utc)
    return ts.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ts.microsecond // 1000:03d}+0000"


def _ingest_stamp(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class InfobipLakeflowConnect(LakeflowConnect, SupportsPartitionedStream):
    """Reads Infobip SMS and email message logs, partitioned by sentAt windows."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        api_key = options.get("api_key")
        base_url = options.get("base_url")
        if not api_key:
            raise ValueError("Infobip connector requires 'api_key' in options")
        if not base_url:
            raise ValueError("Infobip connector requires 'base_url' in options")
        # The Authorization header carries the API key, so plain HTTP is refused.
        if base_url.lower().startswith("http://"):
            raise ValueError("Infobip connector requires an https:// 'base_url'")
        if not base_url.lower().startswith("https://"):
            base_url = "https://" + base_url
        self._base_url = base_url.rstrip("/")
        # One session keeps the connection alive across the many pages of a read.
        self._session = requests.Session()
        self._session.headers.update(
            {"Authorization": f"App {api_key}", "Accept": "application/json"}
        )
        # Cap offsets at init time so a trigger never chases new data.
        self._init_time = datetime.now(timezone.utc)

    @property
    def _run(self) -> str:
        """Identifies this trigger (and is the ``_ingested_at`` value of its rows).

        It travels in the offset so that get_partitions stays a pure function of
        its inputs while the lookback still applies once per trigger.
        """
        return _ingest_stamp(self._init_time)

    # ------------------------------------------------------------------
    # Metadata
    # ------------------------------------------------------------------
    def list_tables(self) -> list[str]:
        return list(TABLE_ENDPOINTS)

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        self._validate_table(table_name)
        return TABLE_SCHEMAS[table_name]

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        self._validate_table(table_name)
        return dict(TABLE_METADATA[table_name])

    # ------------------------------------------------------------------
    # Incremental stream
    # ------------------------------------------------------------------
    def _window_seconds(self, table_options: dict[str, str]) -> int:
        return max(1, self._int_option(table_options, "window_seconds", DEFAULT_WINDOW_SECONDS))

    @staticmethod
    def _int_option(table_options: dict[str, str], name: str, default: int) -> int:
        raw = table_options.get(name, default)
        try:
            return int(raw)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Infobip option '{name}' must be an integer, got {raw!r}") from exc

    def _initial_start(self, table_options: dict[str, str]) -> datetime:
        configured = table_options.get("start_timestamp")
        if configured:
            return _parse_ts(configured)
        return self._init_time - timedelta(seconds=RETENTION_SECONDS)

    def _start_of(self, start_offset: dict | None, table_options: dict[str, str]) -> datetime:
        if start_offset and start_offset.get("cursor"):
            return _parse_ts(start_offset["cursor"])
        return self._initial_start(table_options)

    def latest_offset(
        self, table_name: str, table_options: dict[str, str], start_offset: dict | None = None
    ) -> dict:
        self._validate_table(table_name)
        start = self._start_of(start_offset, table_options)
        oldest = self._init_time - timedelta(seconds=RETENTION_SECONDS)
        if start < oldest:
            _LOG.warning(
                "Infobip table '%s': the stored cursor %s is older than the %d-hour log "
                "retention; messages sent between %s and %s are no longer available.",
                table_name,
                _iso(start),
                RETENTION_SECONDS // 3600,
                _iso(start),
                _iso(oldest),
            )
        if start >= self._init_time:
            return {"cursor": _iso(start), "run": self._run}
        windows = max(
            1, self._int_option(table_options, "windows_per_batch", DEFAULT_WINDOWS_PER_BATCH)
        )
        span = timedelta(seconds=self._window_seconds(table_options) * windows)
        return {"cursor": _iso(min(self._init_time, start + span)), "run": self._run}

    def get_partitions(
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None = None,
        end_offset: dict | None = None,
    ) -> Sequence[dict]:
        self._validate_table(table_name)
        start = self._start_of(start_offset, table_options)
        if end_offset and end_offset.get("cursor"):
            end = _parse_ts(end_offset["cursor"])
        else:
            end = self._init_time
        if start_offset and end_offset and start_offset == end_offset:
            return []
        first_of_trigger = (
            start_offset and start_offset.get("cursor") and start_offset.get("run") != self._run
        )
        if first_of_trigger and start < end:
            # Re-read recent messages once per trigger so their status, doneAt,
            # error and price are refreshed (rows are upserted by messageId).
            lookback = self._int_option(table_options, "lookback_seconds", DEFAULT_LOOKBACK_SECONDS)
            floor = self._init_time - timedelta(seconds=RETENTION_SECONDS)
            start = max(start - timedelta(seconds=max(0, lookback)), min(start, floor))
        # One value per trigger, taken from the driver-side init time. Partitions must
        # be a pure function of their inputs (Spark may plan them again on retry), so
        # the stamp is not read from a clock here, and executor clocks are not used.
        ingested_at = self._run
        step = timedelta(seconds=self._window_seconds(table_options))
        partitions = []
        cur = start
        while cur < end:
            nxt = min(cur + step, end)
            partitions.append(
                {"since": _iso(cur), "until": _iso(nxt), "ingested_at": ingested_at}
            )
            cur = nxt
        return partitions

    def read_partition(
        self, table_name: str, partition: dict, table_options: dict[str, str]
    ) -> Iterator[dict]:
        self._validate_table(table_name)
        since = _parse_ts(partition["since"])
        # Windows are [since, until): shave a millisecond so adjacent windows
        # do not return the same message twice.
        until = _parse_ts(partition["until"]) - timedelta(milliseconds=1)
        if until < since:
            return
        ingested_at = partition["ingested_at"]
        for record in self._read_window(
            table_name, since, until, self._limit(table_options)
        ):
            stamped = dict(record)
            # CDC sequence column: a re-read message keeps its sentAt, so the batch
            # read time is what makes the refreshed row win the upsert.
            stamped["_ingested_at"] = ingested_at
            yield stamped

    def _read_window(
        self, table_name: str, since: datetime, until: datetime, limit: int
    ) -> Iterator[dict]:
        """Lazily yield one window's records, following cursors page by page.

        If the first page is full but carries no cursor, the API may have cut
        the window off, so the window is split in two and each half re-read. The split costs one
        extra request: the first page is discarded and read again as part of a half.
        """
        path = TABLE_ENDPOINTS[table_name]
        params = {
            "sentSince": _api_ts(since),
            "sentUntil": _api_ts(until),
            "limit": str(limit),
            "useCursor": "true",
        }
        body = self._get(path, params)
        results = body.get("results") or []
        next_cursor = (body.get("cursor") or {}).get("nextCursor")
        if not next_cursor and len(results) >= limit:
            if until <= since:
                raise RuntimeError(
                    f"Infobip returned {len(results)} records without a cursor for table "
                    f"'{table_name}' in the 1 ms window sentSince={_api_ts(since)} "
                    f"sentUntil={_api_ts(until)} (limit={limit}); the window cannot be split "
                    "further. A larger 'limit' (up to 1000) may return the whole window."
                )
            mid = since + (until - since) / 2
            mid = mid.replace(microsecond=(mid.microsecond // 1000) * 1000)
            yield from self._read_window(table_name, since, mid, limit)
            yield from self._read_window(
                table_name, mid + timedelta(milliseconds=1), until, limit
            )
            return
        yield from results
        while next_cursor:
            params["cursor"] = next_cursor
            body = self._get(path, params)
            yield from body.get("results") or []
            new_cursor = (body.get("cursor") or {}).get("nextCursor")
            if new_cursor == next_cursor:
                break
            next_cursor = new_cursor

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Non-partitioned read, used by the simple stream reader and batch reads.

        Reads the same windows as the partitioned path, from the stored cursor
        (or the retention start) up to the cap taken at connector init.
        """
        self._validate_table(table_name)
        start_offset = start_offset or {}
        end_offset = self.latest_offset(table_name, table_options, start_offset)
        if start_offset and start_offset == end_offset:
            return iter([]), start_offset
        parts = self.get_partitions(table_name, table_options, start_offset, end_offset)

        def _records() -> Iterator[dict]:
            for part in parts:
                yield from self.read_partition(table_name, part, table_options)

        return _records(), end_offset

    # ------------------------------------------------------------------
    # HTTP helpers
    # ------------------------------------------------------------------
    @staticmethod
    def _limit(table_options: dict[str, str]) -> int:
        limit = InfobipLakeflowConnect._int_option(table_options, "limit", DEFAULT_LIMIT)
        return max(1, min(1000, limit))

    @staticmethod
    def _retry_delay(resp: requests.Response, backoff: float) -> float:
        """Seconds to wait before retrying.

        A server-supplied Retry-After is honoured but capped; otherwise the
        exponential backoff gets jitter so parallel windows do not retry in step.
        """
        retry_after = resp.headers.get("Retry-After")
        if retry_after:
            try:
                seconds = float(retry_after)
            except ValueError:
                seconds = math.nan
            if math.isfinite(seconds) and seconds >= 0:
                return min(seconds, MAX_RETRY_DELAY)
        return min(backoff * random.uniform(0.5, 1.5), MAX_RETRY_DELAY)

    def _get(self, path: str, params: dict) -> dict:
        backoff = INITIAL_BACKOFF
        resp = None
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                resp = self._session.get(
                    self._base_url + path, params=params, timeout=REQUEST_TIMEOUT
                )
            except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as exc:
                if attempt == MAX_RETRIES:
                    raise RuntimeError(
                        f"Infobip request to {path} failed after {MAX_RETRIES} attempts "
                        f"(sentSince={params.get('sentSince')} "
                        f"sentUntil={params.get('sentUntil')}): {exc}"
                    ) from exc
                delay = min(backoff * random.uniform(0.5, 1.5), MAX_RETRY_DELAY)
                _LOG.warning(
                    "Infobip %s failed (%s); retry %d of %d in %.1f s",
                    path,
                    type(exc).__name__,
                    attempt,
                    MAX_RETRIES - 1,
                    delay,
                )
                time.sleep(delay)
                backoff *= 2
                continue
            if resp.status_code not in RETRIABLE_STATUS_CODES or attempt == MAX_RETRIES:
                break
            delay = self._retry_delay(resp, backoff)
            _LOG.warning(
                "Infobip %s returned HTTP %s; retry %d of %d in %.1f s",
                path,
                resp.status_code,
                attempt,
                MAX_RETRIES - 1,
                delay,
            )
            time.sleep(delay)
            backoff *= 2
        if resp.status_code != 200:
            hint = ""
            if resp.status_code in (401, 403):
                hint = (
                    " Check 'api_key' and that 'base_url' is the base URL of your Infobip account."
                )
            raise RuntimeError(
                f"Infobip request to {path} failed: {resp.status_code} {resp.text[:300]}.{hint}"
            )
        return resp.json()

    def _validate_table(self, table_name: str) -> None:
        if table_name not in TABLE_ENDPOINTS:
            raise ValueError(
                f"Table '{table_name}' is not supported. Supported tables: {list(TABLE_ENDPOINTS)}"
            )
