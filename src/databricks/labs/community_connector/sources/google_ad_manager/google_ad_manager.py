"""Google Ad Manager (REST v1) connector."""

import json
import logging
import random
import re
import time
from datetime import date, datetime, timedelta, timezone
from typing import Iterator, Optional

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.google_ad_manager.google_ad_manager_schemas import (  # pylint: disable=line-too-long
    INCREMENTAL_COLLECTIONS,
    JSON_FIELDS,
    REPORT_COLUMNS,
    REPORT_DIMENSIONS,
    REPORT_METRICS,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

logger = logging.getLogger(__name__)

_BASE_URL = "https://admanager.googleapis.com"
_TOKEN_URL = "https://oauth2.googleapis.com/token"

_REQUEST_TIMEOUT = 60
_MAX_ATTEMPTS = 5
_MAX_BACKOFF_SECONDS = 60
_RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})
_ERROR_BODY_LIMIT = 300

_REPORT_POLL_INITIAL_SECONDS = 5
_REPORT_POLL_TIMEOUT_SECONDS = 1800
_REPORT_PAGE_SIZE = 10000

_DEFAULT_PAGE_SIZE = 1000
_MAX_PAGE_SIZE = 1000
_DEFAULT_MAX_RECORDS_PER_BATCH = 10000
_DEFAULT_LOOKBACK_DAYS = 3
_DEFAULT_WINDOW_DAYS = 31
_DEFAULT_START_DAYS_AGO = 30
_TOKEN_EXPIRY_MARGIN_SECONDS = 60

_FRACTION_RE = re.compile(r"\.(\d+)")
_COMPACT_DATE_RE = re.compile(r"(\d{4})(\d{2})(\d{2})")
_COLUMN_BY_FIELD = dict(zip(REPORT_DIMENSIONS + REPORT_METRICS, REPORT_COLUMNS))


def _parse_timestamp(value: str, label: str) -> datetime:
    """Parse an RFC 3339 timestamp into an aware datetime (naive values are UTC)."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label} must be an RFC 3339 timestamp, got {value!r}")
    text = value.strip()
    if text[-1] in "Zz":
        text = text[:-1] + "+00:00"
    text = _FRACTION_RE.sub(lambda m: "." + m.group(1)[:6].ljust(6, "0"), text, count=1)
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as e:
        raise ValueError(f"{label} must be an RFC 3339 timestamp, got {value!r}") from e
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _parse_date(value: str, label: str) -> date:
    try:
        return date.fromisoformat(value.strip())
    except (ValueError, AttributeError) as e:
        raise ValueError(f"{label} must be a date in YYYY-MM-DD format, got {value!r}") from e


def _int_option(
    options: dict, name: str, default: int, maximum: Optional[int] = None, minimum: int = 1
) -> int:
    """Read an integer table option; raise ValueError when malformed."""
    raw = options.get(name)
    if raw is None:
        return default
    try:
        value = int(str(raw).strip())
    except ValueError as e:
        raise ValueError(f"Option '{name}' must be an integer, got {raw!r}") from e
    if value < minimum or (maximum is not None and value > maximum):
        bound = f"between {minimum} and {maximum}" if maximum else f"at least {minimum}"
        raise ValueError(f"Option '{name}' must be {bound}, got {raw!r}")
    return value


def _retry_delay(attempt: int, response: Optional[requests.Response]) -> float:
    """Seconds to wait: a numeric Retry-After header, else exponential backoff with jitter."""
    if response is not None:
        try:
            return min(float(response.headers["Retry-After"]), _MAX_BACKOFF_SECONDS)
        except (KeyError, ValueError):
            pass
    return min(2**attempt + random.uniform(0, 1), _MAX_BACKOFF_SECONDS)


def _api_date(value: date) -> dict:
    return {"year": value.year, "month": value.month, "day": value.day}


def _report_value(value: dict, field: str):
    """Unwrap one ``ReportValue`` into a plain Python value."""
    if not isinstance(value, dict):
        raise RuntimeError(f"Unexpected report value for '{field}': {value!r}")
    if "dateValue" in value:
        d = value["dateValue"]
        return date(int(d["year"]), int(d["month"]), int(d["day"])).isoformat()
    for key in ("intValue", "doubleValue", "stringValue", "boolValue"):
        if key in value:
            return value[key]
    raise RuntimeError(f"Unsupported report value for '{field}': {sorted(value)}")


class GoogleAdManagerLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for the Google Ad Manager REST API."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        network_code = str(options.get("network_code", "")).strip()
        if not network_code.isdigit():
            raise ValueError("Connection option 'network_code' must be a numeric network code")
        self._network_code = network_code
        self._oauth = {"grant_type": "refresh_token"}
        for name in ("client_id", "client_secret", "refresh_token"):
            value = str(options.get(name, "")).strip()
            if not value:
                raise ValueError(f"Connection option '{name}' is required")
            self._oauth[name] = value
        self._access_token = None
        self._token_expires_at = 0.0

        # Cursors stop at init time so a trigger never chases new data.
        self._init_ts = datetime.now(timezone.utc)
        self._init_date = self._init_ts.date()

        self._session = requests.Session()
        self._lookback_applied = False
        self._pending = None  # report read state kept between capped batches

    # ------------------------------------------------------------------
    # HTTP
    # ------------------------------------------------------------------

    def _token(self, force_refresh: bool = False) -> str:
        """Return the OAuth access token, exchanging the refresh token when needed.

        The token is renewed shortly before it expires and when a request gets a 401.
        """
        if force_refresh or time.monotonic() >= self._token_expires_at:
            response = self._send("POST", _TOKEN_URL, "token", data=self._oauth)
            try:
                body = response.json()
            except ValueError as e:
                raise RuntimeError(
                    f"Token request returned a non-JSON body (HTTP {response.status_code})"
                ) from e
            if not response.ok or not body.get("access_token"):
                raise RuntimeError(
                    f"Token request failed with HTTP {response.status_code}: "
                    f"{str(body.get('error', ''))[:_ERROR_BODY_LIMIT]}"
                )
            self._access_token = body["access_token"]
            lifetime = float(body.get("expires_in", 0))
            self._token_expires_at = (
                time.monotonic() + lifetime - _TOKEN_EXPIRY_MARGIN_SECONDS
            )
        return self._access_token

    def _send(self, method: str, url: str, label: str, **kwargs) -> requests.Response:
        """Send one request, retrying transient failures.

        Connection errors, timeouts, SSL errors and HTTP 429/500/502/503/504 are retried
        until 5 attempts have been made in total, waiting the numeric Retry-After header
        (capped at 60s) or exponential backoff with jitter. Any other response is returned.
        """
        attempt = 0
        while True:
            response = None
            cause = None
            try:
                response = self._session.request(
                    method, url, timeout=_REQUEST_TIMEOUT, **kwargs
                )
            except (requests.ConnectionError, requests.Timeout) as e:
                cause = e
            if cause is None and response.status_code not in _RETRYABLE_STATUS:
                return response
            failure = type(cause).__name__ if cause else f"HTTP {response.status_code}"
            attempt += 1
            if attempt >= _MAX_ATTEMPTS:
                raise RuntimeError(
                    f"{method} {label} failed after {_MAX_ATTEMPTS} attempts: {failure}"
                ) from cause
            delay = _retry_delay(attempt, response)
            logger.warning(
                "Retrying %s %s (%s, attempt %d/%d) in %.1fs",
                method, label, failure, attempt, _MAX_ATTEMPTS, delay,
            )
            time.sleep(delay)

    def _call(self, method: str, path: str, params=None, body=None) -> dict:
        """Send one authenticated API request; a 401 renews the token once, outside the
        retry budget. Returns the decoded JSON body."""
        url = f"{_BASE_URL}{path}"
        force_refresh = False
        while True:
            headers = {"Authorization": f"Bearer {self._token(force_refresh)}"}
            response = self._send(method, url, path, params=params, json=body, headers=headers)
            if response.status_code == 401 and not force_refresh:
                force_refresh = True
                continue
            return self._decode(response, method, path)

    @staticmethod
    def _decode(response: requests.Response, method: str, path: str) -> dict:
        if not response.ok:
            raise RuntimeError(
                f"{method} {path} failed with HTTP {response.status_code}: "
                f"{response.text[:_ERROR_BODY_LIMIT]}"
            )
        try:
            return response.json()
        except ValueError as e:
            raise RuntimeError(f"{method} {path} returned a non-JSON body") from e

    def _network_path(self, suffix: str) -> str:
        return f"/v1/networks/{self._network_code}/{suffix}"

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
        if table_name == "networks":
            return self._read_networks()
        if table_name == "delivery_report_daily":
            return self._read_delivery_report(start_offset, table_options)
        return self._read_incremental(table_name, start_offset, table_options)

    # ------------------------------------------------------------------
    # Snapshot: networks
    # ------------------------------------------------------------------

    def _read_networks(self) -> tuple[Iterator[dict], dict]:
        records = []
        token = None
        while True:
            params = {"pageSize": str(_MAX_PAGE_SIZE)}
            if token:
                params["pageToken"] = token
            body = self._call("GET", "/v1/networks", params=params)
            records.extend(body.get("networks") or [])
            token = body.get("nextPageToken")
            if not token:
                return iter(records), {}

    # ------------------------------------------------------------------
    # Incremental: orders, line_items, ad_units, placements, companies
    # ------------------------------------------------------------------

    @staticmethod
    def _cursor_of(record: dict) -> datetime:
        value = record.get("updateTime")
        if value is None:
            raise RuntimeError(f"Record {record.get('name')!r} has no updateTime")
        return _parse_timestamp(value, "updateTime")

    def _read_incremental(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        page_size = _int_option(table_options, "page_size", _DEFAULT_PAGE_SIZE, _MAX_PAGE_SIZE)
        max_records = _int_option(
            table_options, "max_records_per_batch", _DEFAULT_MAX_RECORDS_PER_BATCH
        )
        start_raw = start_offset.get("cursor") if start_offset else None
        if start_raw is None and table_options.get("start_timestamp"):
            start_dt = _parse_timestamp(table_options["start_timestamp"], "start_timestamp")
            start_raw = start_dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
        start_dt = _parse_timestamp(start_raw, "cursor") if start_raw else None
        if start_offset and start_dt >= self._init_ts:
            return iter([]), start_offset

        params = {"pageSize": str(page_size), "orderBy": "updateTime asc"}
        if start_raw:
            params["filter"] = f'updateTime >= "{start_raw}"'
        collection = INCREMENTAL_COLLECTIONS[table_name]

        records = []
        token = None
        while True:
            if token:
                params["pageToken"] = token
            body = self._call(
                "GET", self._network_path(collection), params=params
            )
            for record in body.get(collection) or []:
                cursor = self._cursor_of(record)  # raises when updateTime is missing
                if records and cursor < self._cursor_of(records[-1]):
                    raise RuntimeError(
                        f"'{table_name}' list was not sorted ascending by updateTime"
                    )
                records.append(record)
            token = body.get("nextPageToken")
            if not token:
                break
            if len(records) >= max_records:
                kept = self._complete_groups(records, start_dt)
                if kept:
                    records = kept
                    break

        if not records:
            return iter([]), start_offset or {}
        # "ties" counts the rows that share the last cursor value. A row committed late
        # with that same updateTime raises the count, so the offset changes and the batch
        # is emitted (re-read rows are upserted on the key).
        last_dt = self._cursor_of(records[-1])
        ties = sum(1 for r in records if self._cursor_of(r) == last_dt)
        end_offset = {"cursor": records[-1]["updateTime"], "ties": ties}
        if end_offset == start_offset:
            return iter([]), start_offset
        return iter(self._to_rows(table_name, records)), end_offset

    def _complete_groups(self, records: list, start_dt: Optional[datetime]) -> list:
        """Drop the trailing records that share the last cursor value.

        That group may continue on the next page, so it is deferred to the next
        read (which resumes with ``>=``). Returns [] when the rest would not move
        the cursor past ``start_dt``, so the caller keeps paging.
        """
        last = self._cursor_of(records[-1])
        kept = [r for r in records if self._cursor_of(r) < last]
        if not kept:
            return []
        if start_dt is not None and self._cursor_of(kept[-1]) <= start_dt:
            return []
        return kept

    @staticmethod
    def _to_rows(table_name: str, records: list) -> list:
        json_fields = JSON_FIELDS.get(table_name, ())
        rows = []
        for record in records:
            row = dict(record)
            for field in json_fields:
                if row.get(field) is not None:
                    row[field] = json.dumps(row[field], sort_keys=True)
            rows.append(row)
        return rows

    # ------------------------------------------------------------------
    # delivery_report_daily
    # ------------------------------------------------------------------

    def _read_delivery_report(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        lookback_days = _int_option(
            table_options, "lookback_days", _DEFAULT_LOOKBACK_DAYS, minimum=0
        )
        window_days = _int_option(table_options, "window_days", _DEFAULT_WINDOW_DAYS)
        max_records = _int_option(
            table_options, "max_records_per_batch", _DEFAULT_MAX_RECORDS_PER_BATCH
        )

        last_day = self._init_date - timedelta(days=1)  # the current day is partial
        cursor = start_offset.get("cursor") if start_offset else None
        if cursor:
            next_day = _parse_date(cursor, "cursor") + timedelta(days=1)
        elif table_options.get("start_date"):
            next_day = _parse_date(table_options["start_date"], "start_date")
        else:
            next_day = last_day - timedelta(days=_DEFAULT_START_DAYS_AGO)
        if next_day > last_day:
            return iter([]), start_offset or {}

        window_end = min(next_day + timedelta(days=window_days - 1), last_day)
        read_from = next_day
        if cursor and not self._lookback_applied:
            read_from = next_day - timedelta(days=lookback_days)
        self._lookback_applied = True

        if cursor and self._pending and self._pending["cursor"] == cursor:
            report = self._pending
        else:
            report = self._start_report(read_from, window_end)
        self._pending = None

        rows = []
        last_seen = None
        while True:
            if not report["rows"] and report["token"] is not None:
                self._fetch_page(report, max_records)
            if not report["rows"]:
                return iter(rows), {"cursor": report["window_end"].isoformat()}
            row = report["rows"][0]
            day = date.fromisoformat(row["date"])
            if last_seen and day < last_seen:
                raise RuntimeError("Report rows were not sorted ascending by date")
            if len(rows) >= max_records and next_day <= last_seen < day:
                report["cursor"] = last_seen.isoformat()
                self._pending = report
                return iter(rows), {"cursor": report["cursor"]}
            rows.append(report["rows"].pop(0))
            last_seen = day

    def _start_report(self, start: date, end: date) -> dict:
        """Create and run a hidden report for ``start``..``end``; return its read state.

        Rows are requested sorted by date. The API has no call this connector uses to
        delete the report, so each window leaves one hidden report in the network.
        """
        report = self._call(
            "POST",
            self._network_path("reports"),
            body={
                "displayName": f"lakeflow_delivery_report_daily_{start}_{end}",
                "visibility": "HIDDEN",
                "reportDefinition": {
                    "dimensions": REPORT_DIMENSIONS,
                    "metrics": REPORT_METRICS,
                    "sorts": [{"field": {"dimension": "DATE"}, "descending": False}],
                    "reportType": "HISTORICAL",
                    "dateRange": {
                        "fixed": {
                            "startDate": _api_date(start),
                            "endDate": _api_date(end),
                        }
                    },
                },
            },
        )
        # Rows follow the definition the API stored, so read the field order from it.
        definition = report.get("reportDefinition") or {}
        operation = self._call("POST", f"/v1/{report['name']}:run", body={})
        return {
            "result": self._wait_for_report(operation),
            "dimensions": definition.get("dimensions") or REPORT_DIMENSIONS,
            "metrics": definition.get("metrics") or REPORT_METRICS,
            "window_end": end,
            "token": "",  # "" = first page not fetched yet, None = no more pages
            "rows": [],
        }

    def _fetch_page(self, report: dict, page_size: int) -> None:
        params = {"pageSize": str(min(page_size, _REPORT_PAGE_SIZE))}
        if report["token"]:
            params["pageToken"] = report["token"]
        body = self._call("GET", f"/v1/{report['result']}:fetchRows", params=params)
        report["rows"] = [
            self._report_row(r, report["dimensions"], report["metrics"])
            for r in body.get("rows") or []
        ]
        report["token"] = body.get("nextPageToken") or None

    def _wait_for_report(self, operation: dict) -> str:
        """Poll the long-running report operation; return the report result name."""
        delay = _REPORT_POLL_INITIAL_SECONDS
        deadline = time.monotonic() + _REPORT_POLL_TIMEOUT_SECONDS
        while not operation.get("done"):
            if time.monotonic() > deadline:
                raise RuntimeError(f"Report {operation.get('name')} did not finish in time")
            operation = self._call("GET", f"/v1/{operation['name']}")
            if not operation.get("done"):
                time.sleep(delay)
                delay = min(delay * 2, _MAX_BACKOFF_SECONDS)
        if operation.get("error"):
            error = json.dumps(operation["error"])[:_ERROR_BODY_LIMIT]
            raise RuntimeError(f"Report run failed: {error}")
        return operation["response"]["reportResult"]

    @staticmethod
    def _report_row(row: dict, dimensions: list, metrics: list) -> dict:
        groups = row.get("metricValueGroups") or []
        metric_values = groups[0].get("primaryValues") if groups else None
        dimension_values = row.get("dimensionValues")
        if len(dimension_values or []) != len(dimensions) or len(metric_values or []) != len(
            metrics
        ):
            raise RuntimeError("Report row does not match the report's dimensions and metrics")
        out = {}
        for field, value in zip(dimensions + metrics, dimension_values + metric_values):
            if field not in _COLUMN_BY_FIELD:
                raise RuntimeError(f"Unexpected report field '{field}'")
            column = _COLUMN_BY_FIELD[field]
            parsed = _report_value(value, column)
            if column == "date" and _COMPACT_DATE_RE.fullmatch(str(parsed)):
                parsed = _COMPACT_DATE_RE.sub(r"\1-\2-\3", str(parsed))
            out[column] = parsed
        return out
