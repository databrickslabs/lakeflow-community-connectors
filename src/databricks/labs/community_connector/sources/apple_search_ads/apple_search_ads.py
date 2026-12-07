"""Apple Search Ads (Campaign Management API v5) connector."""

import json
import time
from datetime import date, datetime, timedelta, timezone
from typing import Iterator, Optional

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
NO_KEYWORD_MARKER = "CAMPAIGN DOES NOT CONTAIN KEYWORD"
REPORT_TABLES = ("campaign_report_daily", "keyword_report_daily")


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
                f"Apple token request failed ({resp.status_code}). The client secret "
                "JWT may have expired (max validity 180 days)."
            )
        return resp.json()["access_token"]

    def _request(self, method: str, path: str, params=None, body=None):
        """Authenticated request with 401 refresh and 429/5xx backoff."""
        if self._token is None:
            self._token = self._fetch_token()
        backoff = INITIAL_BACKOFF
        refreshed = False
        resp = None
        for attempt in range(MAX_RETRIES):
            headers = {
                "Authorization": f"Bearer {self._token}",
                "X-AP-Context": f"orgId={self._org_id}",
                "Content-Type": "application/json",
            }
            resp = requests.request(
                method,
                f"{API_BASE}{path}",
                params=params,
                json=body,
                headers=headers,
                timeout=TIMEOUT,
            )
            if resp.status_code == 401 and not refreshed:
                refreshed = True
                self._token = self._fetch_token()
                continue
            if resp.status_code in RETRIABLE_STATUS_CODES and attempt < MAX_RETRIES - 1:
                time.sleep(backoff)
                backoff = min(backoff * 2, MAX_BACKOFF)
                continue
            return resp
        return resp

    def _list_all(self, path: str, skip_missing: bool = True) -> list[dict]:
        """Offset-paginate a GET list endpoint.

        A 404 yields [] only for child lists (deleted parent) when ``skip_missing``;
        the top-level campaigns list must raise so a snapshot never wipes the table.
        """
        records: list[dict] = []
        offset = 0
        while True:
            resp = self._request("GET", path, params={"limit": PAGE_LIMIT, "offset": offset})
            if resp.status_code == 404 and skip_missing:
                return records
            if resp.status_code != 200:
                raise RuntimeError(f"GET {path} failed: {resp.status_code} {resp.text[:300]}")
            page = resp.json().get("data") or []
            records.extend(page)
            if len(page) < PAGE_LIMIT:
                return records
            offset += PAGE_LIMIT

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
        return iter(self._read_entities(table_name)), {}

    # ------------------------------------------------------------------
    # Entity tables (snapshot)
    # ------------------------------------------------------------------
    def _campaigns(self) -> list[dict]:
        return self._list_all("/campaigns", skip_missing=False)

    def _ad_groups(self, campaigns: list[dict]) -> list[dict]:
        out = []
        for camp in campaigns:
            for row in self._list_all(f"/campaigns/{camp['id']}/adgroups"):
                row.setdefault("campaignId", camp["id"])
                out.append(row)
        return out

    def _read_entities(self, table_name: str) -> list[dict]:
        campaigns = self._campaigns()
        if table_name == "campaigns":
            rows = campaigns
        elif table_name == "ad_groups":
            rows = self._ad_groups(campaigns)
        else:
            suffix = "targetingkeywords" if table_name == "keywords" else "ads"
            rows = []
            for group in self._ad_groups(campaigns):
                cid = group["campaignId"]
                path = f"/campaigns/{cid}/adgroups/{group['id']}/{suffix}"
                for row in self._list_all(path):
                    row.setdefault("campaignId", cid)
                    row.setdefault("adGroupId", group["id"])
                    rows.append(row)
        unique: dict = {}
        for row in rows:
            if "countryOrRegionServingStateReasons" in row:
                row["countryOrRegionServingStateReasons"] = _json_or_none(
                    row["countryOrRegionServingStateReasons"]
                )
            unique[row["id"]] = row
        return list(unique.values())

    # ------------------------------------------------------------------
    # Report tables (cdc, cursor = date)
    # ------------------------------------------------------------------
    def _read_report(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        today = self._init_date
        cursor = start_offset.get("cursor")
        mode = start_offset.get("mode", "done")
        if cursor and mode == "done" and date.fromisoformat(cursor) >= today:
            return iter([]), start_offset

        window_days = max(1, int(table_options.get("window_days", "7")))
        lookback = min(30, max(1, int(table_options.get("lookback_window", "30"))))
        max_records = int(table_options.get("max_records_per_batch", "10000"))
        time_zone = table_options.get("timezone", "UTC")

        earliest = today - timedelta(days=MAX_REPORT_HISTORY_DAYS)
        if table_options.get("start_date"):
            earliest = max(earliest, date.fromisoformat(table_options["start_date"]))

        if not cursor:
            first = earliest
        elif mode == "done":
            # Lookback applies only at the start of a trigger's pass.
            first = max(earliest, date.fromisoformat(cursor) - timedelta(days=lookback))
        else:
            first = max(earliest, date.fromisoformat(cursor) + timedelta(days=1))
        last = min(first + timedelta(days=window_days - 1), today)

        campaign_ids = None
        if table_name == "keyword_report_daily":
            campaign_ids = [c["id"] for c in self._campaigns()]

        records: list[dict] = []
        day = first
        covered = first - timedelta(days=1)
        while day <= last:
            if table_name == "campaign_report_daily":
                records.extend(self._campaign_report_day(day, time_zone))
            else:
                for cid in campaign_ids:
                    records.extend(self._keyword_report_day(cid, day, time_zone))
            covered = day
            day += timedelta(days=1)
            if len(records) >= max_records:
                break

        records = _dedupe(records, tuple(TABLE_METADATA[table_name]["primary_keys"]))
        end_offset = {
            "cursor": covered.isoformat(),
            "mode": "done" if covered >= today else "resume",
        }
        if end_offset == start_offset:
            return iter([]), start_offset
        return iter(records), end_offset

    def _report_rows(self, path: str, day: date, time_zone: str, id_field: str):
        """POST a one-day report; yields raw ``row`` dicts, paginating by offset."""
        offset = 0
        while True:
            body = {
                "startTime": day.isoformat(),
                "endTime": day.isoformat(),
                "granularity": "DAILY",
                "timeZone": time_zone,
                "groupBy": ["countryOrRegion"],
                "selector": {
                    "orderBy": [
                        {"field": "countryOrRegion", "sortOrder": "ASCENDING"},
                        {"field": id_field, "sortOrder": "ASCENDING"},
                    ],
                    "pagination": {"offset": offset, "limit": PAGE_LIMIT},
                },
                "returnRecordsWithNoMetrics": False,
                "returnRowTotals": False,
                "returnGrandTotals": False,
            }
            resp = self._request("POST", path, body=body)
            if resp.status_code in (400, 404) and NO_KEYWORD_MARKER in resp.text.upper():
                return
            if resp.status_code == 404:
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
        for row in self._report_rows("/reports/campaigns", day, time_zone, "campaignId"):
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
                out.append(rec)
        return out

    def _keyword_report_day(self, campaign_id: int, day: date, time_zone: str) -> list[dict]:
        out = []
        path = f"/reports/campaigns/{campaign_id}/keywords"
        for row in self._report_rows(path, day, time_zone, "keywordId"):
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
                out.append(rec)
        return out


def _dedupe(records: list[dict], key_fields: tuple) -> list[dict]:
    """Drop repeated rows with the same primary key (keeps the first)."""
    seen = set()
    out = []
    for rec in records:
        key = tuple(rec.get(f) for f in key_fields)
        if key not in seen:
            seen.add(key)
            out.append(rec)
    return out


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
