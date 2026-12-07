"""Amazon Ads (Sponsored Products) connector."""

import gzip
import json
import re
import time
from datetime import date, datetime, timedelta, timezone
from typing import Iterator, Optional

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.amazon_ads.amazon_ads_schemas import (
    LIST_ENDPOINTS,
    REGION_HOSTS,
    REPORT_COLUMNS,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

TOKEN_URL = "https://api.amazon.com/auth/o2/token"
TIMEOUT = 60
MAX_RETRIES = 5
RETRIABLE = {429, 500, 502, 503, 504}
MAX_REPORT_RETENTION_DAYS = 60  # minimum start clamp for report requests
DEFAULT_LOOKBACK_DAYS = 3
DEFAULT_WINDOW_DAYS = 30
DEFAULT_CHUNK_DAYS = 7


def _csv(value: Optional[str]) -> list[str]:
    return [v.strip() for v in (value or "").split(",") if v.strip()]


class AmazonAdsLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for Amazon Ads Sponsored Products."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self._client_id = options.get("client_id", "")
        self._client_secret = options.get("client_secret", "")
        self._refresh_token = options.get("refresh_token", "")
        region = (options.get("region") or "NA").upper()
        if region not in REGION_HOSTS:
            raise ValueError(f"Unsupported region '{region}'. Use one of NA, EU, FE.")
        self._host = REGION_HOSTS[region]
        self._access_token: Optional[str] = None
        self._token_expiry = 0.0
        # Cap cursors so a trigger never chases new data; lookback applies once per trigger.
        self._init_ts = datetime.now(timezone.utc)
        self._lookback_applied = False

    # ------------------------------------------------------------------ auth / http

    def _refresh_access_token(self) -> str:
        resp = requests.post(
            TOKEN_URL,
            data={
                "grant_type": "refresh_token",
                "refresh_token": self._refresh_token,
                "client_id": self._client_id,
                "client_secret": self._client_secret,
            },
            timeout=TIMEOUT,
        )
        if resp.status_code != 200:
            raise RuntimeError(
                f"Amazon LWA token refresh failed ({resp.status_code}): {resp.text[:300]}"
            )
        body = resp.json()
        self._access_token = body["access_token"]
        self._token_expiry = time.time() + int(body.get("expires_in", 3600)) - 300
        return self._access_token

    def _token(self) -> str:
        if not self._access_token or time.time() >= self._token_expiry:
            self._refresh_access_token()
        return self._access_token

    def _headers(self, profile_id: Optional[int] = None, media_type: Optional[str] = None):
        headers = {
            "Authorization": f"Bearer {self._token()}",
            "Amazon-Advertising-API-ClientId": self._client_id,
        }
        if profile_id is not None:
            headers["Amazon-Advertising-API-Scope"] = str(profile_id)
        if media_type:
            headers["Accept"] = media_type
            headers["Content-Type"] = media_type
        return headers

    def _request(self, method, path, profile_id=None, media_type=None, ok_statuses=(), **kwargs):
        """HTTP call with retry on 429/5xx and one token refresh on 401."""
        url = f"{self._host}{path}"
        refreshed = False
        resp = None
        for attempt in range(MAX_RETRIES):
            resp = requests.request(
                method,
                url,
                headers=self._headers(profile_id, media_type),
                timeout=TIMEOUT,
                **kwargs,
            )
            if resp.status_code == 401 and not refreshed:
                refreshed = True
                self._refresh_access_token()
                continue
            if resp.status_code in RETRIABLE and attempt < MAX_RETRIES - 1:
                try:
                    wait = min(float(resp.headers.get("Retry-After", 2**attempt)), 900)
                except ValueError:
                    wait = 2**attempt
                time.sleep(wait)
                continue
            break
        if resp.status_code >= 400 and resp.status_code not in ok_statuses:
            raise RuntimeError(
                f"Amazon Ads {method} {path} failed ({resp.status_code}): {resp.text[:500]}"
            )
        return resp

    # ------------------------------------------------------------------ interface

    def list_tables(self) -> list[str]:
        return list(TABLE_SCHEMAS)

    def _validate(self, table_name: str) -> None:
        if table_name not in TABLE_SCHEMAS:
            raise ValueError(
                f"Table '{table_name}' is not supported. Supported tables: {self.list_tables()}"
            )

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        self._validate(table_name)
        return TABLE_SCHEMAS[table_name]

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        self._validate(table_name)
        return dict(TABLE_METADATA[table_name])

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        self._validate(table_name)
        if table_name == "profiles":
            return iter(self._fetch_profiles(table_options)), {}
        if table_name in LIST_ENDPOINTS:
            return self._read_list_table(table_name, table_options), {}
        return self._read_report(start_offset or {}, table_options)

    # ------------------------------------------------------------------ profiles

    def _fetch_profiles(self, table_options: dict[str, str]) -> list[dict]:
        resp = self._request(
            "GET",
            "/v2/profiles",
            params={"profileTypeFilter": "seller,vendor", "accessLevel": "view"},
        )
        profiles = resp.json() or []
        wanted_ids = set(_csv(table_options.get("profile_ids")))
        wanted_markets = set(_csv(table_options.get("marketplace_ids")))
        if wanted_ids or wanted_markets:
            profiles = [
                p
                for p in profiles
                if str(p.get("profileId")) in wanted_ids
                or (p.get("accountInfo") or {}).get("marketplaceStringId") in wanted_markets
            ]
        return profiles

    # ------------------------------------------------------------------ list tables

    def _read_list_table(self, table_name: str, table_options: dict[str, str]) -> Iterator[dict]:
        path, media_type, key = LIST_ENDPOINTS[table_name]
        records = []
        for profile in self._fetch_profiles(table_options):
            profile_id = profile["profileId"]
            next_token = None
            while True:
                body = {
                    "maxResults": 100,
                    "stateFilter": {"include": ["ENABLED", "PAUSED", "ARCHIVED"]},
                }
                if next_token:
                    body["nextToken"] = next_token
                resp = self._request(
                    "POST",
                    path,
                    profile_id=profile_id,
                    media_type=media_type,
                    data=json.dumps(body),
                )
                payload = resp.json() or {}
                for rec in payload.get(key) or []:
                    rec["profileId"] = profile_id
                    records.append(rec)
                next_token = payload.get("nextToken")
                if not next_token:
                    break
        return iter(records)

    # ------------------------------------------------------------------ report

    def _read_report(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        today = self._init_ts.date()
        end_limit = today - timedelta(days=1)  # today's data is partial
        lookback = int(table_options.get("look_back_window", DEFAULT_LOOKBACK_DAYS))
        window_days = max(1, int(table_options.get("window_days", DEFAULT_WINDOW_DAYS)))
        min_start = today - timedelta(days=MAX_REPORT_RETENTION_DAYS)

        cursor = start_offset.get("cursor") if start_offset else None
        if cursor:
            since = date.fromisoformat(cursor) + timedelta(days=1)
            if not self._lookback_applied:
                since -= timedelta(days=lookback)
        else:
            configured = table_options.get("start_date")
            since = date.fromisoformat(configured) if configured else end_limit
        since = max(since, min_start)
        first_call = not self._lookback_applied
        self._lookback_applied = True

        caught_up = bool(cursor) and not first_call and date.fromisoformat(cursor) >= end_limit
        if since > end_limit or caught_up:
            return iter([]), start_offset or {}

        window_end = min(since + timedelta(days=window_days - 1), end_limit)
        chunk_days = max(1, int(table_options.get("report_chunk_days", DEFAULT_CHUNK_DAYS)))
        max_records = int(table_options.get("max_records_per_batch", 100000))
        profiles = self._fetch_profiles(table_options)

        # Read the window in chunks and stop once max_records_per_batch is reached;
        # the cursor only advances over chunks that were fully read, so nothing is
        # fetched and then discarded.
        records: list[dict] = []
        until = since - timedelta(days=1)
        chunk_start = since
        while chunk_start <= window_end:
            chunk_end = min(chunk_start + timedelta(days=chunk_days - 1), window_end)
            records.extend(
                self._run_reports(
                    [profile["profileId"] for profile in profiles],
                    chunk_start,
                    chunk_end,
                    table_options,
                )
            )
            until = chunk_end
            if len(records) >= max_records:
                break
            chunk_start = chunk_end + timedelta(days=1)

        # The run marker makes the first read of every trigger yield a new offset,
        # so look-back rows are kept even when the cursor is already at yesterday.
        end_offset = {"cursor": until.isoformat(), "run": self._init_ts.isoformat()}
        if start_offset and start_offset == end_offset:
            return iter(records), start_offset
        return iter(records), end_offset

    def _create_report(self, profile_id: int, since: date, until: date) -> str:
        media_type = "application/vnd.createasyncreportrequest.v3+json"
        body = {
            "name": f"campaigns report daily {since} {until}",
            "startDate": since.isoformat(),
            "endDate": until.isoformat(),
            "configuration": {
                "adProduct": "SPONSORED_PRODUCTS",
                "reportTypeId": "spCampaigns",
                "groupBy": ["campaign"],
                "columns": REPORT_COLUMNS,
                "filters": [],
                "timeUnit": "DAILY",
                "format": "GZIP_JSON",
            },
        }
        resp = self._request(
            "POST",
            "/reporting/reports",
            profile_id=profile_id,
            media_type=media_type,
            ok_statuses=(425,),
            data=json.dumps(body),
        )
        if resp.status_code == 425:
            # Duplicate request: the existing report id is in the error detail.
            report_id = self._duplicate_report_id(resp)
        else:
            report_id = resp.json()["reportId"]

        return report_id

    @staticmethod
    def _duplicate_report_id(resp) -> str:
        match = re.search(
            r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
            resp.text,
        )
        if not match:
            raise RuntimeError(f"Duplicate report request without report id: {resp.text[:300]}")
        return match.group(0)

    def _run_reports(
        self, profile_ids: list[int], since: date, until: date, table_options: dict
    ) -> list[dict]:
        # Start every profile's report before polling so generation overlaps without
        # concurrent access to the shared OAuth token. Keep chunks sequential for the cap.
        pending = [
            (profile_id, self._create_report(profile_id, since, until))
            for profile_id in profile_ids
        ]
        interval = float(table_options.get("poll_interval_seconds", 30))
        timeout = float(table_options.get("report_timeout_seconds", 3600))
        deadline = time.monotonic() + timeout
        records = []
        while pending:
            waiting = []
            for profile_id, report_id in pending:
                resp = self._request(
                    "GET", f"/reporting/reports/{report_id}", profile_id=profile_id
                )
                payload = resp.json()
                status = payload.get("status")
                if status == "COMPLETED":
                    rows = self._download_report(payload["url"])
                    for row in rows:
                        row["profileId"] = profile_id
                    records.extend(rows)
                elif status == "FAILED":
                    raise RuntimeError(
                        f"Amazon Ads report {report_id} failed: {payload.get('failureReason')}"
                    )
                else:
                    waiting.append((profile_id, report_id))
            pending = waiting
            if pending:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(f"Amazon Ads reports not ready after {timeout}s")
                time.sleep(min(interval, remaining))
        return records

    @staticmethod
    def _download_report(url: str) -> list[dict]:
        # Pre-signed URL: no Authorization header.
        resp = requests.get(url, timeout=TIMEOUT)
        if resp.status_code != 200:
            raise RuntimeError(f"Report download failed ({resp.status_code})")
        data = resp.content
        while data[:2] == b"\x1f\x8b":
            data = gzip.decompress(data)
        rows = json.loads(data.decode("utf-8")) if data else []
        return rows if isinstance(rows, list) else []
