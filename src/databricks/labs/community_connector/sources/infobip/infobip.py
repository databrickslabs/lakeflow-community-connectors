"""Infobip connector: SMS / email message logs and delivery reports."""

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
    LOG_TABLES,
    MAX_RETRIES,
    REQUEST_TIMEOUT,
    RETENTION_SECONDS,
    RETRIABLE_STATUS_CODES,
    TABLE_ENDPOINTS,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

DEFAULT_WINDOW_SECONDS = 3600
DEFAULT_WINDOWS_PER_BATCH = 24
DEFAULT_LIMIT = 500
DEFAULT_LOOKBACK_SECONDS = 3600
DEFAULT_MAX_RECORDS = 5000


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


class InfobipLakeflowConnect(LakeflowConnect, SupportsPartitionedStream):
    """Reads Infobip message logs (time-window partitioned) and delivery reports."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        api_key = options.get("api_key")
        base_url = options.get("base_url")
        if not api_key:
            raise ValueError("Infobip connector requires 'api_key' in options")
        if not base_url:
            raise ValueError("Infobip connector requires 'base_url' in options")
        if not base_url.startswith(("http://", "https://")):
            base_url = "https://" + base_url
        self._base_url = base_url.rstrip("/")
        self._headers = {
            "Authorization": f"App {api_key}",
            "Accept": "application/json",
        }
        # Cap offsets at init time so a trigger never chases new data.
        self._init_time = datetime.now(timezone.utc)
        # The lookback is applied once per trigger (first non-empty read).
        self._lookback_done = False
        # Last drained report batch, kept so a replay of the same batch in
        # this process does not lose reports already consumed server-side.
        self._report_cache: tuple[str, list[dict], dict] | None = None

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

    def is_partitioned(self, table_name: str) -> bool:
        # Delivery reports are consumed on read: no time filter, no parallelism.
        return table_name in LOG_TABLES

    # ------------------------------------------------------------------
    # Incremental stream for logs
    # ------------------------------------------------------------------
    def _window_seconds(self, table_options: dict[str, str]) -> int:
        return max(1, int(table_options.get("window_seconds", DEFAULT_WINDOW_SECONDS)))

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
        if table_name not in LOG_TABLES:
            return start_offset or {}
        start = self._start_of(start_offset, table_options)
        if start >= self._init_time:
            return {"cursor": _iso(start)}
        windows = max(1, int(table_options.get("windows_per_batch", DEFAULT_WINDOWS_PER_BATCH)))
        if "max_records_per_batch" in table_options:
            # Each window costs at least one page of ``limit`` records, so the
            # record cap bounds how many windows one micro-batch may cover.
            cap = int(table_options["max_records_per_batch"])
            pages = max(1, cap // self._limit(table_options))
            windows = min(windows, pages)
        span = timedelta(seconds=self._window_seconds(table_options) * windows)
        return {"cursor": _iso(min(self._init_time, start + span))}

    def get_partitions(
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None = None,
        end_offset: dict | None = None,
    ) -> Sequence[dict]:
        self._validate_table(table_name)
        if table_name not in LOG_TABLES:
            raise ValueError(f"Table '{table_name}' does not support partitioned reads")
        start = self._start_of(start_offset, table_options)
        if end_offset and end_offset.get("cursor"):
            end = _parse_ts(end_offset["cursor"])
        else:
            end = self._init_time
        if start_offset and end_offset and start_offset == end_offset:
            return []
        if start_offset and start_offset.get("cursor") and not self._lookback_done and start < end:
            # Re-read recent messages once per trigger so their status, doneAt,
            # error and price are refreshed (rows are upserted by messageId).
            lookback = int(table_options.get("lookback_seconds", DEFAULT_LOOKBACK_SECONDS))
            floor = self._init_time - timedelta(seconds=RETENTION_SECONDS)
            start = max(start - timedelta(seconds=max(0, lookback)), min(start, floor))
            self._lookback_done = True
        step = timedelta(seconds=self._window_seconds(table_options))
        partitions = []
        cur = start
        while cur < end:
            nxt = min(cur + step, end)
            partitions.append({"since": _iso(cur), "until": _iso(nxt)})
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
            return iter([])
        return self._stamp(
            self._read_window(
                TABLE_ENDPOINTS[table_name], since, until, self._limit(table_options)
            )
        )

    @staticmethod
    def _stamp(records: Iterator[dict]) -> Iterator[dict]:
        """Add ``_ingested_at`` (read time), the CDC sequence column.

        A re-read message keeps the same ``sentAt``, so ``sentAt`` cannot order
        its versions; the later read time makes the refreshed row win the upsert.
        """
        for record in records:
            stamped = dict(record)
            stamped["_ingested_at"] = datetime.now(timezone.utc).strftime(
                "%Y-%m-%dT%H:%M:%S.%fZ"
            )
            yield stamped

    def _read_window(
        self, path: str, since: datetime, until: datetime, limit: int
    ) -> Iterator[dict]:
        """Lazily yield one window's records, following cursors page by page.

        If the first page is full but carries no cursor, the API may have cut
        the window off, so the window is split in two and each half re-read.
        """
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
            if until - since < timedelta(milliseconds=2):
                raise RuntimeError(
                    f"Infobip returned {len(results)} records without a cursor for a "
                    f"1 ms window on {path}; cannot read it completely."
                )
            mid = since + (until - since) / 2
            mid = mid.replace(microsecond=(mid.microsecond // 1000) * 1000)
            yield from self._read_window(path, since, mid, limit)
            yield from self._read_window(path, mid + timedelta(milliseconds=1), until, limit)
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

    def _read_logs(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        end_offset = self.latest_offset(table_name, table_options, start_offset)
        if start_offset and start_offset == end_offset:
            return iter([]), start_offset
        parts = self.get_partitions(table_name, table_options, start_offset, end_offset)

        def _records() -> Iterator[dict]:
            for part in parts:
                yield from self.read_partition(table_name, part, table_options)

        return _records(), end_offset

    # ------------------------------------------------------------------
    # read_table
    # ------------------------------------------------------------------
    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        self._validate_table(table_name)
        if table_name in LOG_TABLES:
            return self._read_logs(table_name, start_offset or {}, table_options)
        return self._read_reports(table_name, start_offset or {}, table_options)

    def _read_reports(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Drain the server-side report queue (reports are returned only once).

        The offset is a batch counter: it advances when the queue yielded data
        and stays unchanged once the queue is empty, which ends the trigger.
        """
        cache_key = f"{table_name}:{sorted(start_offset.items())}"
        if self._report_cache and self._report_cache[0] == cache_key:
            # Replay of a batch already drained by this process.
            return iter(self._report_cache[1]), self._report_cache[2]
        limit = self._limit(table_options)
        max_records = int(table_options.get("max_records_per_batch", DEFAULT_MAX_RECORDS))
        path = TABLE_ENDPOINTS[table_name]
        records: list[dict] = []
        while len(records) < max_records:
            body = self._get(path, {"limit": str(limit)})
            batch = body.get("results") or []
            records.extend(batch)
            if len(batch) < limit:
                break
        if not records:
            return iter([]), start_offset
        batch_no = int(start_offset.get("batch", 0)) + 1 if start_offset else 1
        end_offset = {"batch": batch_no}
        self._report_cache = (cache_key, records, end_offset)
        return iter(records), end_offset

    # ------------------------------------------------------------------
    # HTTP helpers
    # ------------------------------------------------------------------
    @staticmethod
    def _limit(table_options: dict[str, str]) -> int:
        return max(1, min(1000, int(table_options.get("limit", DEFAULT_LIMIT))))

    def _get(self, path: str, params: dict) -> dict:
        backoff = INITIAL_BACKOFF
        resp = None
        for attempt in range(MAX_RETRIES):
            resp = requests.get(
                self._base_url + path,
                headers=self._headers,
                params=params,
                timeout=REQUEST_TIMEOUT,
            )
            if resp.status_code not in RETRIABLE_STATUS_CODES:
                break
            if attempt < MAX_RETRIES - 1:
                retry_after = resp.headers.get("Retry-After")
                try:
                    delay = float(retry_after) if retry_after else backoff
                except ValueError:
                    delay = backoff
                time.sleep(delay)
                backoff *= 2
        if resp.status_code != 200:
            raise RuntimeError(
                f"Infobip request to {path} failed: {resp.status_code} {resp.text[:300]}"
            )
        return resp.json()

    def _validate_table(self, table_name: str) -> None:
        if table_name not in TABLE_ENDPOINTS:
            raise ValueError(
                f"Table '{table_name}' is not supported. Supported tables: {list(TABLE_ENDPOINTS)}"
            )
