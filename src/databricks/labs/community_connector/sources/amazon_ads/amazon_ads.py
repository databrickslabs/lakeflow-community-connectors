"""Amazon Ads (Sponsored Products) connector."""

import gzip
import json
import logging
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

logger = logging.getLogger(__name__)

TOKEN_URL = "https://api.amazon.com/auth/o2/token"
TIMEOUT = 60
MAX_RETRIES = 5
RETRIABLE = {429, 500, 502, 503, 504}
MAX_REPORT_RETENTION_DAYS = 60  # minimum start clamp for report requests
DEFAULT_LOOKBACK_DAYS = 3
DEFAULT_WINDOW_DAYS = 30
DEFAULT_CHUNK_DAYS = 7


def _call_with_retry(send, label, on_unauthorized=None):
    """Run ``send()`` retrying 429/5xx and connection errors; refresh once on 401."""
    refreshed = False
    resp = None
    for attempt in range(MAX_RETRIES):
        last = attempt == MAX_RETRIES - 1
        try:
            resp = send()
        except requests.RequestException as exc:
            if last:
                raise
            wait = 2**attempt
            logger.warning("%s raised %s; retrying in %ss", label, exc.__class__.__name__, wait)
            time.sleep(wait)
            continue
        if resp.status_code == 401 and on_unauthorized and not refreshed:
            refreshed = True
            on_unauthorized()
            continue
        if resp.status_code in RETRIABLE and not last:
            try:
                wait = min(float(resp.headers.get("Retry-After", 2**attempt)), 900)
            except ValueError:
                wait = 2**attempt
            logger.warning("%s: HTTP %s; retrying in %ss", label, resp.status_code, wait)
            time.sleep(wait)
            continue
        break
    return resp


def _chunk_ranges(since: date, until: date, chunk_days: int) -> list[tuple[date, date]]:
    chunks = []
    start = since
    while start <= until:
        end = min(start + timedelta(days=chunk_days - 1), until)
        chunks.append((start, end))
        start = end + timedelta(days=1)
    return chunks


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
            supported = ", ".join(REGION_HOSTS)
            raise ValueError(f"Unsupported region '{region}'. Use one of {supported}.")
        self._host = REGION_HOSTS[region]
        self._access_token: Optional[str] = None
        self._token_expiry = 0.0
        # Cap cursors so a trigger never chases new data; lookback applies once per trigger.
        self._init_ts = datetime.now(timezone.utc)
        self._lookback_applied = False

    # ------------------------------------------------------------------ auth / http

    def _refresh_access_token(self) -> str:
        resp = _call_with_retry(
            lambda: requests.post(
                TOKEN_URL,
                data={
                    "grant_type": "refresh_token",
                    "refresh_token": self._refresh_token,
                    "client_id": self._client_id,
                    "client_secret": self._client_secret,
                },
                timeout=TIMEOUT,
            ),
            "Amazon LWA token refresh",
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
        resp = _call_with_retry(
            lambda: requests.request(
                method,
                url,
                headers=self._headers(profile_id, media_type),
                timeout=TIMEOUT,
                **kwargs,
            ),
            f"Amazon Ads {method} {path}",
            on_unauthorized=self._refresh_access_token,
        )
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
        # Generator: sp_keywords can be large, so records stream instead of buffering.
        path, media_type, key = LIST_ENDPOINTS[table_name]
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
                    yield rec
                next_token = payload.get("nextToken")
                if not next_token:
                    break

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
        if since < min_start and cursor:
            logger.warning(
                "Saved cursor %s is older than the %d-day report retention; days %s to %s "
                "will not be ingested. Run a full refresh to rebuild history.",
                cursor,
                MAX_REPORT_RETENTION_DAYS,
                since,
                min_start - timedelta(days=1),
            )
        since = max(since, min_start)
        first_call = not self._lookback_applied
        self._lookback_applied = True

        caught_up = bool(cursor) and not first_call and date.fromisoformat(cursor) >= end_limit
        if since > end_limit or caught_up:
            return iter([]), start_offset or {}

        window_end = min(since + timedelta(days=window_days - 1), end_limit)
        chunk_days = max(1, int(table_options.get("report_chunk_days", DEFAULT_CHUNK_DAYS)))
        max_records = int(table_options.get("max_records_per_batch", 100000))
        profile_ids = self._report_profile_ids(table_options)

        chunks = _chunk_ranges(since, window_end, chunk_days)

        # Reports for the next chunk are requested before the current one is polled so
        # generation overlaps. If the cap stops the batch, the unread reports come back
        # through the duplicate-request (425) path on the next read.
        records: list[dict] = []
        until = since - timedelta(days=1)
        pending = self._start_reports(profile_ids, *chunks[0])
        for index, (chunk_start, chunk_end) in enumerate(chunks):
            upcoming = (
                self._start_reports(profile_ids, *chunks[index + 1])
                if index + 1 < len(chunks)
                else None
            )
            records.extend(self._collect_reports(pending, chunk_start, chunk_end, table_options))
            until = chunk_end
            if len(records) >= max_records:
                break
            pending = upcoming
        if cursor:
            # Look-back can start before the cursor; never move the offset backwards.
            until = max(until, date.fromisoformat(cursor))

        # The run marker makes the first read of every trigger yield a new offset,
        # so look-back rows are kept even when the cursor is already at yesterday.
        return iter(records), {"cursor": until.isoformat(), "run": self._init_ts.isoformat()}

    def _report_profile_ids(self, table_options: dict[str, str]) -> list[int]:
        profiles = self._fetch_profiles(table_options)
        if not profiles:
            # One cursor covers all profiles, so advancing it with no profile would
            # permanently skip those days once the filter is fixed.
            raise ValueError(
                "No Amazon Ads profiles matched "
                f"profile_ids={table_options.get('profile_ids')!r} "
                f"marketplace_ids={table_options.get('marketplace_ids')!r}."
            )
        return [profile["profileId"] for profile in profiles]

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

    def _start_reports(self, profile_ids: list[int], since: date, until: date) -> list[tuple]:
        # Start every profile's report before polling so generation overlaps without
        # concurrent access to the shared OAuth token.
        return [
            (profile_id, self._create_report(profile_id, since, until))
            for profile_id in profile_ids
        ]

    def _collect_reports(
        self, pending: list[tuple], since: date, until: date, table_options: dict
    ) -> list[dict]:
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
                        f"Amazon Ads report {report_id} failed for profile {profile_id} "
                        f"({since} to {until}): {payload.get('failureReason')}. "
                        "Exclude this profile with profile_ids or marketplace_ids."
                    )
                else:
                    waiting.append((profile_id, report_id))
            pending = waiting
            if pending:
                logger.info(
                    "Amazon Ads reports %s to %s: %d pending", since, until, len(pending)
                )
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(f"Amazon Ads reports not ready after {timeout}s")
                time.sleep(min(interval, remaining))
        return records

    @staticmethod
    def _download_report(url: str) -> list[dict]:
        # Pre-signed URL: no Authorization header.
        resp = _call_with_retry(lambda: requests.get(url, timeout=TIMEOUT), "Report download")
        if resp.status_code != 200:
            raise RuntimeError(f"Report download failed ({resp.status_code})")
        data = resp.content
        while data[:2] == b"\x1f\x8b":
            data = gzip.decompress(data)
        rows = json.loads(data.decode("utf-8")) if data else []
        return rows if isinstance(rows, list) else []
