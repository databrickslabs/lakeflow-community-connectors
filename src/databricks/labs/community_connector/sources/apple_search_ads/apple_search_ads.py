"""Apple Search Ads (Campaign Management API v5) connector.

Apple sunsets API v5 on 2027-01-26; see README for the successor and the migration note.
"""

import json
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Iterable, Iterator, Optional

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.apple_search_ads.apple_search_ads_schemas import (
    CAMPAIGN_METRIC_FIELDS,
    INITIAL_BACKOFF,
    KEYWORD_METRIC_FIELDS,
    MAX_BACKOFF,
    MAX_RETRIES,
    RETRIABLE_STATUS_CODES,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

API_BASE = "https://api.searchads.apple.com/api/v5"
TOKEN_URL = "https://appleid.apple.com/auth/oauth2/token"
PAGE_LIMIT = 1000
TIMEOUT = 60
MAX_REPORT_HISTORY_DAYS = 90
MAX_LOOKBACK_DAYS = 30
MAX_RETRY_AFTER = 120.0
NO_KEYWORD_MARKER = "CAMPAIGN DOES NOT CONTAIN KEYWORD"
REPORT_TABLES = ("campaign_report_daily", "keyword_report_daily")
REPORT_TIME_ZONES = ("UTC", "ORTZ")


@dataclass(frozen=True)
class _ReportOptions:
    window_days: int
    lookback_days: int
    max_records: int
    time_zone: str
    start_date: Optional[date]


class AppleSearchAdsLakeflowConnect(LakeflowConnect):
    """Reads campaigns, ad groups, keywords, ads and daily reports."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self._org_id = str(options["org_id"]).strip()
        self._client_id = options["client_id"]
        self._client_secret = options["client_secret"]
        self._token: Optional[str] = None
        # Reports never chase data past the day the trigger started.
        self._init_date = datetime.now(timezone.utc).date()

    # ------------------------------------------------------------------
    # HTTP helpers
    # ------------------------------------------------------------------
    def _fetch_token(self) -> str:
        resp = requests.post(
            TOKEN_URL,
            data={
                "grant_type": "client_credentials",
                "scope": "searchadsorg",
                "client_id": self._client_id,
                "client_secret": self._client_secret,
            },
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            timeout=TIMEOUT,
        )
        if resp.status_code != 200:
            raise RuntimeError(
                f"Apple token request failed ({resp.status_code}): {resp.text[:300]}. "
                "The client secret JWT may have expired (max validity 180 days), "
                "or the client_id is wrong."
            )
        return resp.json()["access_token"]

    def _request(self, method: str, path: str, params=None, body=None) -> requests.Response:
        """Authenticated request.

        Refreshes the token once on 401. Retries 429, 5xx and connection errors with
        exponential backoff, and waits at least as long as a numeric Retry-After.
        """
        if self._token is None:
            self._token = self._fetch_token()
        backoff = INITIAL_BACKOFF
        refreshed = False
        attempt = 0
        while True:
            attempt += 1
            out_of_retries = attempt >= MAX_RETRIES
            headers = {
                "Authorization": f"Bearer {self._token}",
                "X-AP-Context": f"orgId={self._org_id}",
                "Content-Type": "application/json",
            }
            try:
                resp = requests.request(
                    method,
                    f"{API_BASE}{path}",
                    params=params,
                    json=body,
                    headers=headers,
                    timeout=TIMEOUT,
                )
            except (requests.exceptions.ConnectionError, requests.exceptions.Timeout):
                if out_of_retries:
                    raise
                time.sleep(backoff)
                backoff = min(backoff * 2, MAX_BACKOFF)
                continue
            if resp.status_code == 401 and not refreshed:
                refreshed = True
                self._token = self._fetch_token()
                continue
            if resp.status_code in RETRIABLE_STATUS_CODES and not out_of_retries:
                time.sleep(_retry_delay(resp, backoff))
                backoff = min(backoff * 2, MAX_BACKOFF)
                continue
            return resp

    def _iter_pages(self, path: str, skip_missing: bool = True) -> Iterator[list]:
        """Yields the offset pages of a GET list endpoint.

        A 404 ends the list only when ``skip_missing``, which child lists use because a
        deleted parent has no children. The top-level campaigns list must raise, so a
        snapshot never wipes the table.
        """
        offset = 0
        while True:
            resp = self._request("GET", path, params={"limit": PAGE_LIMIT, "offset": offset})
            if resp.status_code == 404 and skip_missing:
                return
            if resp.status_code != 200:
                raise RuntimeError(f"GET {path} failed: {resp.status_code} {resp.text[:300]}")
            page = resp.json().get("data") or []
            yield page
            if len(page) < PAGE_LIMIT:
                return
            offset += PAGE_LIMIT

    def _list_all(self, path: str, skip_missing: bool = True) -> list[dict]:
        return [row for page in self._iter_pages(path, skip_missing) for row in page]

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
        if table_name in REPORT_TABLES:
            return self._read_report(table_name, start_offset or {}, table_options)
        return _dedupe(self._iter_entities(table_name), ("id",)), {}

    # ------------------------------------------------------------------
    # Entity tables (snapshot)
    # ------------------------------------------------------------------
    def _campaigns(self) -> list[dict]:
        return self._list_all("/campaigns", skip_missing=False)

    def _iter_ad_groups(self, campaigns: list[dict]) -> Iterator[dict]:
        for camp in campaigns:
            for page in self._iter_pages(f"/campaigns/{camp['id']}/adgroups"):
                for row in page:
                    row.setdefault("campaignId", camp["id"])
                    yield row

    def _iter_ad_group_children(self, table_name: str, campaigns: list[dict]) -> Iterator[dict]:
        suffix = "targetingkeywords" if table_name == "keywords" else "ads"
        for group in self._iter_ad_groups(campaigns):
            cid = group["campaignId"]
            path = f"/campaigns/{cid}/adgroups/{group['id']}/{suffix}"
            for page in self._iter_pages(path):
                for row in page:
                    row.setdefault("campaignId", cid)
                    row.setdefault("adGroupId", group["id"])
                    yield row

    def _iter_entities(self, table_name: str) -> Iterator[dict]:
        campaigns = self._campaigns()
        if table_name == "campaigns":
            rows: Iterator[dict] = iter(campaigns)
        elif table_name == "ad_groups":
            rows = self._iter_ad_groups(campaigns)
        else:
            rows = self._iter_ad_group_children(table_name, campaigns)
        for row in rows:
            if "countryOrRegionServingStateReasons" in row:
                row["countryOrRegionServingStateReasons"] = _json_or_none(
                    row["countryOrRegionServingStateReasons"]
                )
            yield _null_empty_dicts(row)

    # ------------------------------------------------------------------
    # Report tables (cdc, cursor = date)
    # ------------------------------------------------------------------
    def _read_report(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        today = self._init_date
        opts = _report_options(table_options, today)
        cursor = start_offset.get("cursor")
        mode = start_offset.get("mode", "done")
        if cursor and mode == "done" and date.fromisoformat(cursor) >= today:
            return iter([]), start_offset

        earliest = today - timedelta(days=MAX_REPORT_HISTORY_DAYS)
        if opts.start_date is not None:
            earliest = max(earliest, opts.start_date)
        if not cursor:
            first = earliest
        elif mode == "done":
            # The lookback re-reads recently revised days once, at the start of a pass.
            first = max(earliest, date.fromisoformat(cursor) - timedelta(days=opts.lookback_days))
        else:
            first = max(earliest, date.fromisoformat(cursor) + timedelta(days=1))
        last = min(first + timedelta(days=opts.window_days - 1), today)

        # A batch that stopped inside a day resumes after the last campaign it finished.
        resume_after = None
        if cursor and mode == "resume" and first == date.fromisoformat(cursor) + timedelta(days=1):
            resume_after = start_offset.get("campaign_id")

        campaign_ids = None
        if table_name == "keyword_report_daily":
            campaign_ids = sorted(c["id"] for c in self._campaigns() if not c.get("deleted"))

        records: list[dict] = []
        covered = first - timedelta(days=1)
        partial_campaign = None
        day = first
        while day <= last:
            if campaign_ids is None:
                records.extend(self._campaign_report_day(day, opts.time_zone))
            else:
                for position, campaign_id in enumerate(campaign_ids):
                    if resume_after is not None and campaign_id <= resume_after:
                        continue
                    records.extend(self._keyword_report_day(campaign_id, day, opts.time_zone))
                    if len(records) >= opts.max_records and position < len(campaign_ids) - 1:
                        partial_campaign = campaign_id
                        break
            resume_after = None
            if partial_campaign is not None:
                break
            covered = day
            day += timedelta(days=1)
            if len(records) >= opts.max_records:
                break

        end_offset: dict = {
            "cursor": covered.isoformat(),
            "mode": "done" if covered >= today else "resume",
        }
        if partial_campaign is not None:
            end_offset["campaign_id"] = partial_campaign
        if end_offset == start_offset:
            return iter([]), start_offset
        pk_fields = tuple(TABLE_METADATA[table_name]["primary_keys"])
        return _dedupe(records, pk_fields), end_offset

    def _report_rows(
        self, path: str, day: date, time_zone: str, skip_missing: bool
    ) -> Iterator[dict]:
        """Yields the ``row`` dicts of one day's report, paginated by offset.

        ``skip_missing`` is set only for the keyword report. Apple answers a campaign
        with no keywords with a 400 or 404 carrying NO_KEYWORD_MARKER. Every other
        error raises, including a 404 on a retired path.
        """
        offset = 0
        while True:
            body = {
                "startTime": day.isoformat(),
                "endTime": day.isoformat(),
                "granularity": "DAILY",
                "timeZone": time_zone,
                "groupBy": ["countryOrRegion"],
                # Sort keys stay within the groupBy dimension.
                "selector": {
                    "orderBy": [{"field": "countryOrRegion", "sortOrder": "ASCENDING"}],
                    "pagination": {"offset": offset, "limit": PAGE_LIMIT},
                },
                "returnRecordsWithNoMetrics": False,
                "returnRowTotals": False,
                "returnGrandTotals": False,
            }
            resp = self._request("POST", path, body=body)
            if (
                skip_missing
                and resp.status_code in (400, 404)
                and NO_KEYWORD_MARKER in resp.text.upper()
            ):
                return
            if resp.status_code != 200:
                raise RuntimeError(f"POST {path} failed: {resp.status_code} {resp.text[:300]}")
            payload = resp.json().get("data") or {}
            rows = (payload.get("reportingDataResponse") or {}).get("row") or []
            yield from rows
            if len(rows) < PAGE_LIMIT:
                return
            offset += PAGE_LIMIT

    def _campaign_report_day(self, day: date, time_zone: str) -> list[dict]:
        out = []
        for row in self._report_rows("/reports/campaigns", day, time_zone, skip_missing=False):
            if row.get("other"):
                continue
            meta = dict(row.get("metadata") or {})
            if "countryOrRegionServingStateReasons" in meta:
                meta["countryOrRegionServingStateReasons"] = _json_or_none(
                    meta["countryOrRegionServingStateReasons"]
                )
            for metrics in _elements_for_day(row, day):
                rec = {
                    "campaignId": meta.get("campaignId"),
                    "countryOrRegion": meta.get("countryOrRegion"),
                    "date": day.isoformat(),
                    "metadata": meta,
                }
                rec.update({k: metrics.get(k) for k in CAMPAIGN_METRIC_FIELDS})
                out.append(_null_empty_dicts(rec))
        return out

    def _keyword_report_day(self, campaign_id: int, day: date, time_zone: str) -> list[dict]:
        out = []
        path = f"/reports/campaigns/{campaign_id}/keywords"
        for row in self._report_rows(path, day, time_zone, skip_missing=True):
            if row.get("other"):
                continue
            meta = dict(row.get("metadata") or {})
            for metrics in _elements_for_day(row, day):
                rec = {
                    "keywordId": meta.get("keywordId"),
                    "campaignId": meta.get("campaignId", campaign_id),
                    "countryOrRegion": meta.get("countryOrRegion"),
                    "date": day.isoformat(),
                    "metadata": meta,
                    "insights": row.get("insights"),
                }
                rec.update({k: metrics.get(k) for k in KEYWORD_METRIC_FIELDS})
                out.append(_null_empty_dicts(rec))
        return out


def _report_options(table_options: dict[str, str], today: date) -> _ReportOptions:
    """Parses the report options once per read. Each error names its option."""
    start_date = None
    raw_start = _option(table_options, "start_date")
    if raw_start is not None:
        try:
            start_date = date.fromisoformat(raw_start)
        except ValueError as e:
            raise ValueError(
                f"Option 'start_date' must be a date as YYYY-MM-DD, got '{raw_start}'."
            ) from e
        if start_date > today:
            raise ValueError(
                f"Option 'start_date' ({raw_start}) is after the current UTC day "
                f"({today.isoformat()})."
            )
    time_zone = _option(table_options, "timezone") or "UTC"
    if time_zone not in REPORT_TIME_ZONES:
        raise ValueError(f"Option 'timezone' must be 'UTC' or 'ORTZ', got '{time_zone}'.")
    return _ReportOptions(
        window_days=_int_option(table_options, "window_days", 7, minimum=1),
        lookback_days=_int_option(
            table_options, "lookback_window", 30, minimum=1, maximum=MAX_LOOKBACK_DAYS
        ),
        max_records=_int_option(table_options, "max_records_per_batch", 10000, minimum=1),
        time_zone=time_zone,
        start_date=start_date,
    )


def _option(table_options: dict[str, str], name: str) -> Optional[str]:
    raw = table_options.get(name)
    if raw is None:
        return None
    return str(raw).strip() or None


def _int_option(
    table_options: dict[str, str],
    name: str,
    default: int,
    minimum: int,
    maximum: Optional[int] = None,
) -> int:
    raw = _option(table_options, name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError as e:
        raise ValueError(f"Option '{name}' must be a whole number, got '{raw}'.") from e
    if value < minimum or (maximum is not None and value > maximum):
        bound = f"at least {minimum}" if maximum is None else f"{minimum} to {maximum}"
        raise ValueError(f"Option '{name}' must be {bound}, got {value}.")
    return value


def _retry_delay(resp: requests.Response, backoff: float) -> float:
    """The backoff, raised to a numeric Retry-After and capped at MAX_RETRY_AFTER."""
    try:
        advised = float(resp.headers.get("Retry-After"))
    except (TypeError, ValueError):
        return backoff
    return max(backoff, min(advised, MAX_RETRY_AFTER))


def _dedupe(records: Iterable[dict], key_fields: tuple) -> Iterator[dict]:
    """Yields each primary key once, keeping the first row seen."""
    seen = set()
    for rec in records:
        key = tuple(rec.get(f) for f in key_fields)
        if key not in seen:
            seen.add(key)
            yield rec


def _null_empty_dicts(value: Any) -> Any:
    """Maps empty dicts to None: Spark's row conversion rejects a StructType set to {}."""
    if isinstance(value, dict):
        if not value:
            return None
        return {k: _null_empty_dicts(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_null_empty_dicts(v) for v in value]
    return value


def _json_or_none(value):
    if value is None or isinstance(value, str):
        return value
    return json.dumps(value, sort_keys=True)


def _parse_report_date(value) -> Optional[date]:
    if not isinstance(value, str):
        return None
    for fmt in ("%Y-%m-%d", "%m-%d-%Y %H", "%m-%d-%Y", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(value, fmt).date()
        except ValueError:
            continue
    return None


def _elements_for_day(row: dict, day: date) -> list[dict]:
    """``granularity[]`` entries belonging to ``day`` (unparseable dates are kept)."""
    out = []
    for element in row.get("granularity") or []:
        parsed = _parse_report_date(element.get("date"))
        if parsed is None or parsed == day:
            out.append(element)
    return out
