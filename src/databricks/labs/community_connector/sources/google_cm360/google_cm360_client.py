"""CM360 Reporting API client, report CSV parsing and table-option parsing."""

import csv
import io
import json
import logging
import math
import re
import time
from contextlib import contextmanager
from dataclasses import dataclass, field as dataclass_field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import requests

from databricks.labs.community_connector.sources.google_cm360.google_cm360_schemas import (
    FIELD_SPECS,
)


AD_REPORT_TABLE_NAME = "ad_report_daily"

REACH_REPORT_TABLE_NAME = "reach_report_daily"

PLACEMENT_REPORT_TABLE_NAME = "ad_report_placement_daily"

PERIOD_REACH_TABLE_NAME = "reach_report_period"

NOT_REFRESHED = "NOT_REFRESHED"

_API_BASE_URL = "https://dfareporting.googleapis.com/dfareporting/v5"

_RETRIABLE_STATUS_CODES = {429, 500, 502, 503, 504}

_MAX_HTTP_ATTEMPTS = 5

_HTTP_TIMEOUT_SECONDS = 30

_MAX_RETRY_DELAY_SECONDS = 30.0

_MAX_FILE_POLLS = 60

_SNAPSHOT_TIMEOUT_SECONDS = 2700

_CLEANUP_TIMEOUT_SECONDS = 30

_CSV_FOOTER_LABELS = {"Grand Total:", "Grand Total", "Report Time:", "Report Time"}

_ISO_DATE_PATTERN = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")

_INTEGER_PATTERN = re.compile(r"[0-9]+")

_DECIMAL_PATTERN = re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?")

_DECIMAL_QUANTUM = Decimal("0.000000001")

logger = logging.getLogger(__name__)

DELIVERY_COUNTRY_NAMES = {
    "US": "United States",
    "DE": "Germany",
    "CH": "Switzerland",
}

_TABLE_OPTION_NAMES = {
    "sync_start_date",
    "sync_end_date",
    "initial_lookback_months",
    "lookback_window_days",
    "reporting_timezone",
    "advertiser_ids",
    "delivery_country_codes",
    "daily_row_warning_threshold",
    "emit_request_telemetry",
    "refresh_ended_within_days",
    "abandon_unfinished_cutoff",
}

_RESPONSE_STATUS_KEYS = (
    "200",
    "202",
    "204",
    "400",
    "401",
    "403",
    "404",
    "429",
    "500",
    "502",
    "503",
    "504",
    "other",
)

_RETRY_STATUS_KEYS = tuple(str(code) for code in sorted(_RETRIABLE_STATUS_CODES | {403}))

_IDEMPOTENT_METHODS = frozenset({"GET", "DELETE"})

_RATE_LIMIT_REASONS = frozenset({"rateLimitExceeded", "userRateLimitExceeded", "quotaExceeded"})

def _parse_delivery_country_codes(raw: object | None) -> tuple[str, ...]:
    if raw is None:
        return ()
    try:
        parsed = json.loads(raw)
    except (TypeError, json.JSONDecodeError) as error:
        raise ValueError(
            'delivery_country_codes must be one of ["US"], ["DE"], or ["CH"]'
        ) from error
    if (
        not isinstance(parsed, list)
        or len(parsed) != 1
        or not isinstance(parsed[0], str)
        or parsed[0] not in DELIVERY_COUNTRY_NAMES
    ):
        raise ValueError('delivery_country_codes must be one of ["US"], ["DE"], or ["CH"]')
    return (parsed[0],)

@dataclass(frozen=True)
class ReadOptions:
    """Validated table options for one trigger."""

    sync_start_date: date | None
    sync_end_date: date | None
    initial_lookback_months: int
    lookback_window_days: int
    reporting_timezone: ZoneInfo
    advertiser_ids: tuple[str, ...]
    delivery_country_codes: tuple[str, ...]
    daily_row_warning_threshold: int
    emit_request_telemetry: bool
    refresh_ended_within_days: int | None = None
    abandon_unfinished_cutoff: bool = False

@dataclass(frozen=True)
class ReadState:
    """Durable date state for an initial read or one lookback replay."""

    high_watermark: date | None
    next_date: date
    upper_bound: date
    initial_start: date

@dataclass
class RequestTelemetry:
    """Sanitized request counters optionally persisted in one table read offset."""

    daily_reports_completed: int = 0
    http_attempts: int = 0
    http_retries: int = 0
    file_poll_calls: int = 0
    transport_errors: int = 0
    response_status_counts: dict[str, int] = dataclass_field(
        default_factory=lambda: {key: 0 for key in _RESPONSE_STATUS_KEYS}
    )
    retry_status_counts: dict[str, int] = dataclass_field(
        default_factory=lambda: {key: 0 for key in _RETRY_STATUS_KEYS}
    )

    def increment(self, name: str) -> None:
        value = getattr(self, name)
        setattr(self, name, value + 1)

    def record_response(self, status_code: int) -> None:
        key = str(status_code)
        if key not in self.response_status_counts:
            key = "other"
        self.response_status_counts[key] += 1

    def record_retry(self, status_code: int) -> None:
        self.http_retries += 1
        self.retry_status_counts[str(status_code)] += 1

    def as_dict(self) -> dict:
        return {
            "daily_reports_completed": self.daily_reports_completed,
            "http_attempts": self.http_attempts,
            "http_retries": self.http_retries,
            "file_poll_calls": self.file_poll_calls,
            "transport_errors": self.transport_errors,
            "response_status_counts": dict(self.response_status_counts),
            "retry_status_counts": dict(self.retry_status_counts),
        }

    @classmethod
    def from_dict(cls, value: object) -> "RequestTelemetry":
        expected_scalar_keys = {
            "daily_reports_completed",
            "http_attempts",
            "http_retries",
            "file_poll_calls",
            "transport_errors",
        }
        expected_keys = expected_scalar_keys | {
            "response_status_counts",
            "retry_status_counts",
        }
        if not isinstance(value, dict) or set(value) != expected_keys:
            raise ValueError("request_telemetry has missing or unknown keys")
        if any(
            not isinstance(value[key], int) or isinstance(value[key], bool) or value[key] < 0
            for key in expected_scalar_keys
        ):
            raise ValueError("request_telemetry counters must be non-negative integers")
        response_counts = value["response_status_counts"]
        retry_counts = value["retry_status_counts"]
        if (
            not isinstance(response_counts, dict)
            or set(response_counts) != set(_RESPONSE_STATUS_KEYS)
            or not isinstance(retry_counts, dict)
            or set(retry_counts) != set(_RETRY_STATUS_KEYS)
        ):
            raise ValueError("request_telemetry status counters have missing or unknown keys")
        if any(
            not isinstance(counter, int) or isinstance(counter, bool) or counter < 0
            for counter in (*response_counts.values(), *retry_counts.values())
        ):
            raise ValueError("request_telemetry status counters must be non-negative integers")
        return cls(
            **{key: value[key] for key in expected_scalar_keys},
            response_status_counts=dict(response_counts),
            retry_status_counts=dict(retry_counts),
        )

@dataclass(frozen=True)
class ProfileMetadata:
    """Validated profile identity shared by every report row."""

    account_id: str
    account_name: str
    subaccount_id: str | None
    subaccount_name: str | None

    def as_row(self) -> dict[str, str | None]:
        return {
            "account_id": self.account_id,
            "account_name": self.account_name,
            "subaccount_id": self.subaccount_id,
            "subaccount_name": self.subaccount_name,
        }

class Cm360ApiError(RuntimeError):
    """A sanitized CM360 transport or response error."""

class Cm360AuthenticationError(Cm360ApiError):
    """The source rejected the managed connection's supplied credential."""

class Cm360SnapshotTimeout(Cm360ApiError):
    """The cooperative snapshot execution deadline was reached."""

def _snapshot_timeout(deadline: float | None) -> float:
    if deadline is None:
        return _HTTP_TIMEOUT_SECONDS
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise Cm360SnapshotTimeout("CM360 snapshot execution deadline reached")
    return min(_HTTP_TIMEOUT_SECONDS, remaining)

class Cm360ConfigurationError(ValueError):
    """The configured CM360 profile cannot satisfy the connector contract."""

class Cm360DataError(ValueError):
    """A CM360 report export violates the fixed connector data contract."""

class Cm360ReportError(RuntimeError):
    """A CM360 asynchronous report did not become available."""

def _required_text(resource: dict, field_name: str, resource_name: str) -> str:
    value = resource.get(field_name)
    if not isinstance(value, str) or not value.strip():
        raise Cm360ConfigurationError(f"CM360 {resource_name} response is missing {field_name}")
    return value

def _required_numeric_id(resource: dict, field_name: str, resource_name: str) -> str:
    value = resource.get(field_name)
    if not isinstance(value, str) or _INTEGER_PATTERN.fullmatch(value) is None:
        raise Cm360ConfigurationError(f"CM360 {resource_name} response has invalid {field_name}")
    return value

def _build_profile_metadata(profile: dict) -> ProfileMetadata:
    account_id = _required_numeric_id(profile, "accountId", "profile")
    raw_subaccount_id = profile.get("subAccountId")
    raw_subaccount_name = profile.get("subAccountName")
    has_subaccount_id = raw_subaccount_id not in (None, "")
    has_subaccount_name = raw_subaccount_name not in (None, "")
    if has_subaccount_id != has_subaccount_name:
        raise Cm360ConfigurationError("CM360 profile has incomplete subaccount identity")
    if has_subaccount_id:
        subaccount_id = _required_numeric_id(profile, "subAccountId", "profile")
        subaccount_name = _required_text(profile, "subAccountName", "profile")
    else:
        subaccount_id = None
        subaccount_name = None

    return ProfileMetadata(
        account_id=account_id,
        account_name=_required_text(profile, "accountName", "profile"),
        subaccount_id=subaccount_id,
        subaccount_name=subaccount_name,
    )

def _retry_delay(response: requests.Response | None, attempt: int) -> float:
    """Return a Retry-After or exponential delay, always bounded to 30 seconds."""

    fallback = min(float(2**attempt), _MAX_RETRY_DELAY_SECONDS)
    header = response.headers.get("Retry-After") if response is not None else None
    if header is None:
        return fallback

    try:
        delay = float(header)
        if not math.isfinite(delay) or delay < 0:
            return fallback
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(header)
            if retry_at.tzinfo is None:
                retry_at = retry_at.replace(tzinfo=timezone.utc)
            delay = (retry_at - datetime.now(timezone.utc)).total_seconds()
            if delay < 0:
                return fallback
        except (TypeError, ValueError, OverflowError):
            return fallback
    return min(max(delay, 0.0), _MAX_RETRY_DELAY_SECONDS)

def _error_reason(response: requests.Response) -> str | None:
    """Return Google's error.errors[0].reason token, never any other body text."""
    try:
        errors = response.json().get("error", {}).get("errors") or []
        reason = errors[0].get("reason") if isinstance(errors[0], dict) else None
    except (ValueError, AttributeError, IndexError, TypeError):
        return None
    if isinstance(reason, str) and reason.isascii() and reason.isalnum() and len(reason) <= 64:
        return reason
    return None

class Cm360Client:
    """Minimal direct REST client for the CM360 Reporting API."""

    def __init__(self, access_token: str, profile_id: str) -> None:
        self._profile_id = profile_id
        self._snapshot_deadline: float | None = None
        self._session = requests.Session()
        self._session.headers.update(
            {
                "Authorization": f"Bearer {access_token}",
                "Accept": "application/json",
            }
        )

    @contextmanager
    def deadline(self, seconds: float):
        """Bound every request in the block to `seconds` from now, then restore the old bound."""
        saved = self._snapshot_deadline
        self._snapshot_deadline = time.monotonic() + seconds
        try:
            yield self._snapshot_deadline
        finally:
            self._snapshot_deadline = saved

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict | None = None,
        json_body: dict | None = None,
        expected_statuses: tuple[int, ...] = (200,),
        telemetry: RequestTelemetry | None = None,
    ) -> requests.Response:
        """Issue a bounded request without exposing response bodies or credentials."""

        url = f"{_API_BASE_URL}{path}"
        for attempt in range(_MAX_HTTP_ATTEMPTS):
            timeout = _snapshot_timeout(self._snapshot_deadline)
            started = time.monotonic() if self._snapshot_deadline is not None else None
            if started is not None:
                logger.info("CM360 request started method=%s attempt=%d", method, attempt + 1)
            if telemetry is not None:
                telemetry.increment("http_attempts")
            try:
                response = self._session.request(
                    method,
                    url,
                    params=params,
                    json=json_body,
                    timeout=timeout,
                )
            except (requests.ConnectionError, requests.Timeout,
                    requests.exceptions.ChunkedEncodingError) as error:
                if telemetry is not None:
                    telemetry.increment("transport_errors")
                # A POST may already have reached CM360; repeating it could create a
                # second report, so only idempotent methods are retried.
                if method in _IDEMPOTENT_METHODS and attempt < _MAX_HTTP_ATTEMPTS - 1:
                    logger.warning(
                        "CM360 transport error method=%s attempt=%d error=%s; retrying",
                        method, attempt + 1, type(error).__name__,
                    )
                    time.sleep(min(_retry_delay(None, attempt),
                                   _snapshot_timeout(self._snapshot_deadline)))
                    continue
                raise Cm360ApiError(
                    f"{method} CM360 API request failed on attempt {attempt + 1} "
                    f"({type(error).__name__})"
                ) from error
            except requests.RequestException as error:
                if telemetry is not None:
                    telemetry.increment("transport_errors")
                raise Cm360ApiError(
                    f"{method} CM360 API request failed on attempt {attempt + 1} "
                    f"({type(error).__name__})"
                ) from error

            if telemetry is not None:
                telemetry.record_response(response.status_code)
            if started is not None:
                logger.info(
                    "CM360 request completed method=%s status=%d elapsed_seconds=%.3f",
                    method, response.status_code, time.monotonic() - started,
                )
            _snapshot_timeout(self._snapshot_deadline)

            if response.status_code == 401:
                raise Cm360AuthenticationError(
                    f"{method} CM360 API returned HTTP 401 after {attempt + 1} attempt; "
                    "managed connection credential rejected"
                )

            if response.status_code in expected_statuses:
                return response
            reason = _error_reason(response) if response.status_code == 403 else None
            retriable = (response.status_code in _RETRIABLE_STATUS_CODES
                         or reason in _RATE_LIMIT_REASONS)
            if retriable and attempt < _MAX_HTTP_ATTEMPTS - 1:
                if telemetry is not None:
                    telemetry.record_retry(response.status_code)
                time.sleep(min(_retry_delay(response, attempt),
                               _snapshot_timeout(self._snapshot_deadline)))
                continue

            attempt_word = "attempt" if attempt == 0 else "attempts"
            if response.status_code == 403:
                hint = ("CM360 kept rate-limiting the request" if reason in _RATE_LIMIT_REASONS
                        else "check that the authorizing user still has access to profile_id")
                raise Cm360ApiError(
                    f"{method} CM360 API returned HTTP 403 reason={reason or 'unknown'} "
                    f"after {attempt + 1} {attempt_word}; {hint}"
                )
            raise Cm360ApiError(
                f"{method} CM360 API returned HTTP {response.status_code} "
                f"after {attempt + 1} {attempt_word}"
            )

        raise AssertionError("unreachable retry state")

    @staticmethod
    def _json_object(response: requests.Response, operation: str) -> dict:
        try:
            value = response.json()
        except (requests.JSONDecodeError, ValueError) as error:
            raise Cm360ApiError(f"CM360 {operation} returned invalid JSON") from error
        if not isinstance(value, dict):
            raise Cm360ApiError(f"CM360 {operation} returned invalid JSON object")
        return value

    def get_profile(self, *, telemetry: RequestTelemetry | None = None) -> dict:
        response = self._request("GET", f"/userprofiles/{self._profile_id}", telemetry=telemetry)
        profile = self._json_object(response, "profile check")
        profile_id = _required_numeric_id(profile, "profileId", "profile")
        if profile_id != self._profile_id:
            raise Cm360ConfigurationError(
                "CM360 profile response does not match the configured profile_id"
            )
        return profile

    def query_dimension_values(
        self,
        dimension_name: str,
        exact_value: str,
        start_date: date,
        end_date: date,
        *,
        telemetry: RequestTelemetry | None = None,
    ) -> dict:
        matches = []
        page_token = None
        seen_page_tokens = set()
        while True:
            params = {"maxResults": 100}
            if page_token is not None:
                params["pageToken"] = page_token
            response = self._request(
                "POST",
                f"/userprofiles/{self._profile_id}/dimensionvalues/query",
                params=params,
                json_body={
                    "dimensionName": dimension_name,
                    "filters": [{"dimensionName": dimension_name, "value": exact_value}],
                    "startDate": start_date.isoformat(),
                    "endDate": end_date.isoformat(),
                },
                telemetry=telemetry,
            )
            page = self._json_object(response, "dimension-values query")
            matches.extend(
                item
                for item in page.get("items", [])
                if isinstance(item, dict)
                and item.get("dimensionName") == dimension_name
                and item.get("value") == exact_value
                and item.get("matchType", "EXACT") == "EXACT"
            )
            if matches:
                return {"items": matches}
            next_page_token = page.get("nextPageToken")
            if next_page_token in (None, ""):
                return {"items": matches}
            if not isinstance(next_page_token, str) or next_page_token in seen_page_tokens:
                raise Cm360ApiError("CM360 dimension-values query returned invalid pagination")
            seen_page_tokens.add(next_page_token)
            page_token = next_page_token

    def query_compatible_fields(
        self, report: dict, *, telemetry: RequestTelemetry | None = None
    ) -> dict:
        response = self._request(
            "POST",
            f"/userprofiles/{self._profile_id}/reports/compatiblefields/query",
            json_body=report,
            telemetry=telemetry,
        )
        return self._json_object(response, "compatible-fields query")

    def insert_report(self, report: dict, *, telemetry: RequestTelemetry | None = None) -> str:
        response = self._request(
            "POST",
            f"/userprofiles/{self._profile_id}/reports",
            json_body=report,
            telemetry=telemetry,
        )
        report_id = self._json_object(response, "report insertion").get("id")
        if report_id is None or str(report_id) == "":
            raise Cm360ApiError("CM360 report insertion returned no report ID")
        return str(report_id)

    def run_report(self, report_id: str, *, telemetry: RequestTelemetry | None = None) -> str:
        response = self._request(
            "POST",
            f"/userprofiles/{self._profile_id}/reports/{report_id}/run",
            params={"synchronous": "false"},
            telemetry=telemetry,
        )
        file_id = self._json_object(response, "report run").get("id")
        if file_id is None or str(file_id) == "":
            raise Cm360ApiError("CM360 report run returned no file ID")
        return str(file_id)

    def get_file(
        self,
        report_id: str,
        file_id: str,
        *,
        telemetry: RequestTelemetry | None = None,
    ) -> dict:
        if telemetry is not None:
            telemetry.increment("file_poll_calls")
        response = self._request(
            "GET",
            f"/userprofiles/{self._profile_id}/reports/{report_id}/files/{file_id}",
            telemetry=telemetry,
        )
        return self._json_object(response, "file poll")

    def download_file(
        self,
        report_id: str,
        file_id: str,
        *,
        telemetry: RequestTelemetry | None = None,
    ) -> str:
        response = self._request(
            "GET",
            f"/userprofiles/{self._profile_id}/reports/{report_id}/files/{file_id}",
            params={"alt": "media"},
            telemetry=telemetry,
        )
        try:
            return response.content.decode("utf-8-sig")
        except UnicodeDecodeError as error:
            raise Cm360DataError(
                f"CM360 report file is not valid UTF-8 report_id={report_id} file_id={file_id}"
            ) from error

    def list_reports(self, *, telemetry: RequestTelemetry | None = None) -> list[dict]:
        """Return every report this profile owns, following all pages."""
        reports = []
        page_token = None
        seen_page_tokens = set()
        while True:
            params = {"scope": "MINE", "maxResults": 10}
            if page_token is not None:
                params["pageToken"] = page_token
            response = self._request(
                "GET", f"/userprofiles/{self._profile_id}/reports", params=params,
                telemetry=telemetry,
            )
            page = self._json_object(response, "report list")
            reports.extend(item for item in page.get("items") or [] if isinstance(item, dict))
            page_token = page.get("nextPageToken")
            if page_token in (None, ""):
                return reports
            if not isinstance(page_token, str) or page_token in seen_page_tokens:
                raise Cm360ApiError("CM360 report list returned invalid pagination")
            seen_page_tokens.add(page_token)

    def delete_report(self, report_id: str, *, telemetry: RequestTelemetry | None = None) -> None:
        self._request(
            "DELETE",
            f"/userprofiles/{self._profile_id}/reports/{report_id}",
            expected_statuses=(200, 204),
            telemetry=telemetry,
        )

def _parse_file_timestamp(value: str) -> str:
    if not isinstance(value, str) or _INTEGER_PATTERN.fullmatch(value) is None:
        raise Cm360DataError("File lastModifiedTime is not valid epoch milliseconds")
    try:
        parsed = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=int(value))
    except (OverflowError, ValueError) as error:
        raise Cm360DataError("File lastModifiedTime is not valid epoch milliseconds") from error
    return parsed.isoformat()

def _parse_csv_value(field, value: str):
    if field.kind == "native_string":
        return value
    if field.kind == "integer":
        if value == "":
            return None
        if _INTEGER_PATTERN.fullmatch(value) is None:
            raise Cm360DataError(f"Invalid {field.output_name} integer value")
        return int(value)

    if field.kind == "decimal":
        if value == "":
            return None
        if _DECIMAL_PATTERN.fullmatch(value) is None:
            raise Cm360DataError(f"Invalid {field.output_name} decimal value")
        try:
            return format(Decimal(value).quantize(_DECIMAL_QUANTUM), "f")
        except InvalidOperation as error:
            raise Cm360DataError(f"Invalid {field.output_name} decimal value") from error

    if field.kind == "date":
        if _ISO_DATE_PATTERN.fullmatch(value) is None:
            raise Cm360DataError(f"Invalid {field.output_name} date value")
        try:
            return date.fromisoformat(value).isoformat()
        except ValueError as error:
            raise Cm360DataError(f"Invalid {field.output_name} date value") from error

    if field.output_name == "delivery_country":
        value = value.strip()
    if field.output_name in {"advertiser_id", "campaign_id", "placement_id"} and (
        _INTEGER_PATTERN.fullmatch(value) is None
    ):
        raise Cm360DataError(f"{field.output_name} must be a numeric CM360 ID")
    if field.output_name in {"delivery_country", "advertiser_name"} and not value.strip():
        raise Cm360DataError(f"{field.output_name} must be non-empty")
    return value or None

def _report_csv_rows(csv_text: str, field_specs: tuple) -> tuple[list[str], list[list[str]]]:
    """Locate and validate the source header before parsing data rows."""
    csv_rows = list(csv.reader(io.StringIO(csv_text)))
    marker_index = next(
        (index for index, row in enumerate(csv_rows) if row == ["Report Fields"]),
        None,
    )
    if marker_index is None:
        raise Cm360DataError("CM360 CSV is missing the Report Fields marker")

    header_index = next(
        (
            index
            for index in range(marker_index + 1, len(csv_rows))
            if any(cell != "" for cell in csv_rows[index])
        ),
        None,
    )
    if header_index is None:
        raise Cm360DataError("CM360 CSV is missing its report header")

    expected_header = [field.csv_header for field in field_specs]
    header = csv_rows[header_index]
    if len(header) != len(set(header)):
        raise Cm360DataError("CM360 CSV header contains duplicate fields")
    missing_headers = sorted(set(expected_header) - set(header))
    unexpected_headers = sorted(set(header) - set(expected_header))
    if missing_headers or unexpected_headers:
        missing = ", ".join(missing_headers) or "none"
        unexpected = ", ".join(unexpected_headers) or "none"
        raise Cm360DataError(
            f"CM360 CSV header does not match the configured fields "
            f"(missing: {missing}; unexpected: {unexpected})"
        )
    return header, csv_rows[header_index + 1 :]

def _require_report_time_zone(
    csv_text: str, expected: ZoneInfo, *, allow_missing: bool = False
) -> None:
    """Fail when the CM360 export uses a different time zone than reporting_timezone.

    With allow_missing, an export without the row is logged and accepted; a row
    that names a different zone always fails.
    """
    zone = next(
        (values[0] for row in csv.reader(io.StringIO(csv_text))
         if row and row[0] == "Report Time Zone"
         and len(values := [cell for cell in row[1:] if cell]) == 1),
        None,
    )
    if zone is None and allow_missing:
        logger.warning(
            "CM360 export has no Report Time Zone row; cannot confirm reporting_timezone=%s",
            expected,
        )
        return
    if zone != str(expected):
        raise Cm360ConfigurationError(
            f"CM360 report time zone is {zone or 'missing'} but reporting_timezone is "
            f"{expected}; set reporting_timezone to the CM360 account's time zone"
        )

def _parse_report_csv(
    csv_text: str,
    *,
    profile_id: str,
    expected_report_date: date,
    profile_metadata: ProfileMetadata,
    file_last_modified_at: str,
    expected_delivery_country: str | None = None,
    field_specs: tuple = FIELD_SPECS,
    key_fields: tuple = ("delivery_country", "advertiser_id", "campaign_id"),
) -> list[dict]:
    """Parse a complete CM360 CSV without guessing headers or numeric formats."""

    parsed_file_timestamp = _parse_file_timestamp(file_last_modified_at)
    header, data_rows = _report_csv_rows(csv_text, field_specs)
    fields_by_header = {field.csv_header: field for field in field_specs}
    identifier_indexes = [header.index("Campaign ID")]

    output = []
    seen_primary_keys = set()
    footer_started = False
    native_footer_seen = False
    for row in data_rows:
        if not any(cell != "" for cell in row):
            continue
        first_cell = row[0].strip() if row else ""
        has_numeric_identifier = any(
            index < len(row) and _INTEGER_PATTERN.fullmatch(row[index].strip()) is not None
            for index in identifier_indexes
        )
        if (
            first_cell in _CSV_FOOTER_LABELS
            and len(row) <= len(header)
            and not has_numeric_identifier
        ):
            footer_started = True
            native_footer_seen = native_footer_seen or first_cell == "Grand Total:"
            continue
        if footer_started:
            if has_numeric_identifier:
                raise Cm360DataError("CM360 CSV contains data after its footer")
            continue
        if len(row) != len(header):
            raise Cm360DataError("CM360 CSV data row has an invalid column count")

        parsed_row = {
            fields_by_header[csv_header].output_name: _parse_csv_value(
                fields_by_header[csv_header], value
            )
            for csv_header, value in zip(header, row)
        }
        parsed_report_date = parsed_row.pop("report_date", expected_report_date.isoformat())
        if parsed_report_date != expected_report_date.isoformat():
            raise Cm360DataError("CM360 CSV Date does not match the requested report date")
        if (
            expected_delivery_country is not None
            and parsed_row["delivery_country"] != expected_delivery_country
        ):
            raise Cm360DataError("CM360 CSV row does not match configured delivery country")
        primary_key = (
            profile_id,
            expected_report_date.isoformat(),
            *(parsed_row[key] for key in key_fields),
        )
        if primary_key in seen_primary_keys:
            raise Cm360DataError("CM360 CSV contains a duplicate primary key")
        seen_primary_keys.add(primary_key)
        output.append(
            {
                "profile_id": profile_id,
                **profile_metadata.as_row(),
                "report_date": expected_report_date.isoformat(),
                **parsed_row,
                "report_file_last_modified_at": parsed_file_timestamp,
            }
        )
    if not native_footer_seen:
        raise Cm360DataError("CM360 CSV is incomplete: missing native footer")
    return output

def _telemetry_kwargs(telemetry: RequestTelemetry | None) -> dict:
    return {} if telemetry is None else {"telemetry": telemetry}

def _poll_until_available(
    client: Cm360Client,
    report_id: str,
    file_id: str,
    telemetry: RequestTelemetry | None = None,
    deadline: float | None = None,
) -> dict:
    """Poll a CM360 File resource with a separate bounded backoff budget."""

    for attempt in range(_MAX_FILE_POLLS):
        _snapshot_timeout(deadline)
        file_resource = client.get_file(report_id, file_id, **_telemetry_kwargs(telemetry))
        _snapshot_timeout(deadline)
        status = file_resource.get("status")
        if status == "REPORT_AVAILABLE":
            return file_resource
        if status in {"FAILED", "CANCELLED"}:
            raise Cm360ReportError(f"CM360 report file entered terminal state {status}")
        if attempt < _MAX_FILE_POLLS - 1:
            time.sleep(min(2 * 1.5**attempt, _MAX_RETRY_DELAY_SECONDS,
                           _snapshot_timeout(deadline)))
    raise Cm360ReportError(f"CM360 report file was unavailable after {_MAX_FILE_POLLS} polls")

def _parse_iso_date(value: object, name: str) -> date:
    if not isinstance(value, str) or _ISO_DATE_PATTERN.fullmatch(value) is None:
        raise ValueError(f"{name} must be a non-empty ISO date (YYYY-MM-DD)")
    try:
        return date.fromisoformat(value)
    except ValueError as error:
        raise ValueError(f"{name} must be an ISO date (YYYY-MM-DD)") from error

def _parse_positive_int(options: dict[str, str], name: str, default: int) -> int:
    raw_value = options.get(name, str(default))
    try:
        value = int(raw_value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"{name} must be a positive integer") from error
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value

def _parse_optional_days(options: dict[str, str], name: str) -> int | None:
    raw_value = options.get(name)
    if raw_value is None:
        return None
    if not isinstance(raw_value, str) or not _INTEGER_PATTERN.fullmatch(raw_value):
        raise ValueError(f"{name} must be a whole number of days from 0 to 3650")
    value = int(raw_value)
    if value > 3650:
        raise ValueError(f"{name} must be a whole number of days from 0 to 3650")
    return value

def _parse_strict_bool(options: dict[str, str], name: str, default: bool) -> bool:
    raw_value = options.get(name, "true" if default else "false")
    if raw_value not in {"true", "false"}:
        raise ValueError(f"{name} must be a strict boolean: true or false")
    return raw_value == "true"

def _parse_read_options(table_options: dict[str, str]) -> ReadOptions:
    """Validate the public string-encoded table options."""

    table_options = {
        key: value for key, value in table_options.items() if key in _TABLE_OPTION_NAMES
    }

    raw_start = table_options.get("sync_start_date")
    sync_start_date = (
        _parse_iso_date(raw_start, "sync_start_date") if raw_start is not None else None
    )
    raw_end = table_options.get("sync_end_date")
    sync_end_date = _parse_iso_date(raw_end, "sync_end_date") if raw_end is not None else None

    timezone_name = table_options.get("reporting_timezone", "UTC")
    try:
        reporting_timezone = ZoneInfo(timezone_name)
    except (TypeError, ZoneInfoNotFoundError) as error:
        raise ValueError(f"reporting_timezone is invalid: {timezone_name!r}") from error

    raw_advertiser_ids = table_options.get("advertiser_ids", "[]")
    try:
        parsed_advertiser_ids = json.loads(raw_advertiser_ids)
    except (TypeError, json.JSONDecodeError) as error:
        raise ValueError("advertiser_ids must be a JSON list of non-empty strings") from error
    if not isinstance(parsed_advertiser_ids, list) or any(
        not isinstance(item, str) or not item for item in parsed_advertiser_ids
    ):
        raise ValueError("advertiser_ids must be a JSON list of non-empty strings")

    return ReadOptions(
        sync_start_date=sync_start_date,
        sync_end_date=sync_end_date,
        initial_lookback_months=_parse_positive_int(table_options, "initial_lookback_months", 12),
        lookback_window_days=_parse_positive_int(table_options, "lookback_window_days", 30),
        reporting_timezone=reporting_timezone,
        advertiser_ids=tuple(parsed_advertiser_ids),
        delivery_country_codes=_parse_delivery_country_codes(
            table_options.get("delivery_country_codes")
        ),
        daily_row_warning_threshold=_parse_positive_int(
            table_options, "daily_row_warning_threshold", 100_000
        ),
        emit_request_telemetry=_parse_strict_bool(table_options, "emit_request_telemetry", False),
        refresh_ended_within_days=_parse_optional_days(table_options, "refresh_ended_within_days"),
        abandon_unfinished_cutoff=_parse_strict_bool(
            table_options, "abandon_unfinished_cutoff", False),
    )
