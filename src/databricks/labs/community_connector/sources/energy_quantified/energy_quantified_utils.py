"""Utility helpers for the Energy Quantified connector.

Encapsulates:

- HTTP request retry with exponential backoff + jitter for 429 / 5xx,
  dropped connections and read timeouts.
- Proactive client-side rate limiting (~15 req/s) matching the
  official SDK's ``RateLimiter`` to stay inside EQ's fair-use quota.
- URL-encoding for curve names — EQ accepts ``+`` in curve names
  (e.g. ``M+1``) and these MUST be encoded as ``%2B`` because ``+``
  decodes to a space in URL paths.  ``urllib.parse.quote`` with
  ``safe=''`` is the only encoding that does this correctly.
- Strict parsers for the integer / date table options shared across
  the readers.
"""

import json
import logging
import math
import random
import re
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any
from urllib.parse import quote

import requests

# pylint: disable-next=line-too-long
from databricks.labs.community_connector.sources.energy_quantified.energy_quantified_schemas import (
    INITIAL_BACKOFF,
    MAX_RETRIES,
    MAX_RETRY_AFTER_SECONDS,
    MIN_INTERVAL_BETWEEN_REQUESTS,
    REQUEST_CONNECT_TIMEOUT,
    REQUEST_READ_TIMEOUT,
    RETRIABLE_STATUS_CODES,
)


_LOG = logging.getLogger(__name__)

_TIMEOUT = (REQUEST_CONNECT_TIMEOUT, REQUEST_READ_TIMEOUT)

# Statuses that mean the API key is wrong or lacks access.
AUTH_ERROR_STATUS_CODES: frozenset[int] = frozenset({401, 403})


# --------------------------------------------------------------------------- #
# URL encoding
# --------------------------------------------------------------------------- #


def encode_curve_name(name: str) -> str:
    """URL-encode a curve name for use as a path segment.

    Energy Quantified accepts ``+`` in curve names (for example
    ``DE Power Base M+1 EUR/MWh EEX OHLC``).  In URL path segments
    ``+`` is *literal*, but most encoders (including ``requests``'
    default body-style encoder and ``urllib.parse.quote_plus``)
    convert ``+`` to ``%20`` or leave it bare and rely on the server
    to decode it as a space.  Either way the EQ server returns 404
    because the lookup is exact-match.

    The fix is ``quote(name, safe='')`` which percent-encodes
    every reserved character — including ``+`` → ``%2B``, ``/`` →
    ``%2F``, and spaces → ``%20``.  This is what the official SDK
    does in ``base.py``.
    """
    if name is None:
        raise ValueError("curve_name is required")
    return quote(name, safe="")


# --------------------------------------------------------------------------- #
# Rate limiter
# --------------------------------------------------------------------------- #


class RateLimiter:
    """Proactive minimum-interval rate limiter.

    Sleeps before each request so the average issue rate stays at or
    below ``1 / min_interval`` calls per second.  Matches the
    behaviour of the official EQ SDK's ``RateLimiter`` (constant
    inter-request delay, no token-bucket bursting).

    Thread-safety is not required: each Spark task constructs its own
    connector instance and therefore its own limiter, and within a
    single task requests are serial.
    """

    def __init__(self, min_interval: float = MIN_INTERVAL_BETWEEN_REQUESTS) -> None:
        self._min_interval = min_interval
        self._last_request_time: float = 0.0

    def wait(self) -> None:
        """Block until ``min_interval`` has elapsed since the last call."""
        now = time.monotonic()
        elapsed = now - self._last_request_time
        if elapsed < self._min_interval:
            time.sleep(self._min_interval - elapsed)
        self._last_request_time = time.monotonic()


# --------------------------------------------------------------------------- #
# HTTP wrappers
# --------------------------------------------------------------------------- #


def _sleep_with_retry_after(
    resp: requests.Response | None, attempt: int, backoff: float, reason: str, url: str
) -> float:
    """Sleep before retrying, honouring ``Retry-After`` when present.

    Falls back to exponential backoff with jitter.  Returns the
    doubled backoff value so the caller can keep doubling.  Logged at
    WARNING so a throttled run that later fails shows its retries.
    """
    retry_after = resp.headers.get("Retry-After") if resp is not None else None
    try:
        wait = float(retry_after) if retry_after else backoff
    except (TypeError, ValueError):
        wait = backoff
    if not math.isfinite(wait) or wait < 0:
        # ``nan``, ``inf`` or a negative value would make ``time.sleep``
        # raise (or never return); use the backoff instead.
        wait = backoff
    # Jitter to avoid the thundering-herd problem.
    wait += random.uniform(0, 1)
    # Hard cap so a misbehaving Retry-After header can't stall the run.
    wait = min(wait, MAX_RETRY_AFTER_SECONDS)
    _LOG.warning(
        # The API key is sent in a header, so the URL is safe to log.
        "Energy Quantified request to %s failed (%s); retry %d of %d in %.2fs",
        url,
        reason,
        attempt + 1,
        MAX_RETRIES - 1,
        wait,
    )
    time.sleep(wait)
    return backoff * 2


def request_with_retry(
    session: requests.Session,
    method: str,
    url: str,
    *,
    rate_limiter: RateLimiter,
    params: dict[str, Any] | None = None,
) -> requests.Response:
    """Issue an HTTP request with retries on 429 / 5xx and transport errors.

    A dropped connection or read timeout is retried with the same
    backoff as a retriable status; the last one is re-raised once the
    attempts run out.

    Args:
        session: A ``requests.Session`` configured with the
            ``X-API-Key`` header (and any defaults).
        method: ``"GET"`` only — EQ's public API is read-only.
        url: Fully qualified URL.
        rate_limiter: Shared rate limiter that paces every call.
        params: Query string parameters.
    """
    if method != "GET":
        raise ValueError(f"Unsupported HTTP method: {method}")

    backoff = INITIAL_BACKOFF
    resp: requests.Response | None = None
    for attempt in range(MAX_RETRIES):
        is_last_attempt = attempt == MAX_RETRIES - 1
        rate_limiter.wait()
        try:
            # No redirects: ``requests`` copies custom headers (the
            # ``X-API-Key``) onto a redirect, even to another host, and the
            # API does not redirect, so a 3xx is reported as an error.
            resp = session.get(url, params=params, timeout=_TIMEOUT, allow_redirects=False)
        except (
            requests.ConnectionError,
            requests.Timeout,
            # A connection that drops while the body is read.
            requests.exceptions.ChunkedEncodingError,
        ) as exc:
            if is_last_attempt:
                raise
            backoff = _sleep_with_retry_after(None, attempt, backoff, type(exc).__name__, url)
            continue
        if resp.status_code not in RETRIABLE_STATUS_CODES:
            return resp
        if not is_last_attempt:
            backoff = _sleep_with_retry_after(
                resp, attempt, backoff, f"HTTP {resp.status_code}", url
            )

    # Exhausted retries — return the last response so the caller can
    # surface the failure detail in its RuntimeError.
    return resp  # type: ignore[return-value]


def api_get(
    session: requests.Session,
    url: str,
    label: str,
    *,
    rate_limiter: RateLimiter,
    params: dict[str, Any] | None = None,
    return_headers: bool = False,
) -> Any:
    """Fetch JSON from ``url`` and return the decoded body.

    Raises ``RuntimeError`` on any non-2xx status with the response
    body included for debugging.  EQ returns errors as JSON objects
    ``{"http_status": 400, "message": "..."}`` — the raw text is the
    most useful form for diagnostics.

    When ``return_headers`` is True the call returns a ``(body, headers)``
    tuple instead of just the body — used by the curves catalog reader
    which depends on ``X-Last-Page`` (pagination metadata lives in
    response headers, not the envelope).  The headers keep ``requests``'
    case-insensitive lookup.
    """
    resp = request_with_retry(session, "GET", url, rate_limiter=rate_limiter, params=params)
    if resp.status_code in AUTH_ERROR_STATUS_CODES:
        raise RuntimeError(
            f"Energy Quantified rejected the credentials for {label} ({resp.status_code}). "
            "Check the 'api_key' connection option, and that the key's subscription "
            f"covers this curve. Response: {resp.text[:500]}"
        )
    if resp.status_code == 429:
        raise RuntimeError(
            f"Energy Quantified kept throttling {label} (429) after {MAX_RETRIES} attempts. "
            "Too many requests are running at once: run fewer pipelines or tables against "
            "this API key at the same time, or raise 'partition_days' so each read makes "
            f"fewer requests. Response: {resp.text[:500]}"
        )
    if resp.status_code >= 300:
        raise RuntimeError(
            f"Energy Quantified API error for {label}: {resp.status_code} {resp.text[:500]}"
        )
    try:
        body = resp.json()
    except ValueError as exc:
        raise RuntimeError(
            f"Energy Quantified API returned non-JSON for {label}: {resp.text[:200]!r}"
        ) from exc
    if return_headers:
        return body, resp.headers
    return body


# --------------------------------------------------------------------------- #
# Table option parsing
# --------------------------------------------------------------------------- #


def parse_int_option(table_options: dict[str, str], key: str, default: int) -> int:
    """Parse an integer table option, returning ``default`` when it is absent.

    A value that is present but not an integer (for example ``7d``)
    raises ``ValueError`` naming the option, rather than being ignored.
    """
    raw = table_options.get(key)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        return int(str(raw).strip())
    except ValueError:
        raise ValueError(
            f"Table option '{key}' must be a whole number, got {raw!r}"
        ) from None


def parse_bounded_int_option(
    table_options: dict[str, str],
    key: str,
    default: int,
    *,
    minimum: int,
    maximum: int | None = None,
) -> int:
    """Parse an integer option that must be at least ``minimum``.

    A value below ``minimum`` raises ``ValueError`` naming the option.
    A value above ``maximum`` (an API limit) is reduced to it, with a
    warning, so the change is never silent.
    """
    value = parse_int_option(table_options, key, default)
    if value < minimum:
        raise ValueError(f"Table option '{key}' must be at least {minimum}, got {value!r}")
    if maximum is not None and value > maximum:
        _LOG.warning(
            "Table option %s=%d is above the maximum of %d; using %d", key, value, maximum, maximum
        )
        return maximum
    return value


def parse_max_records(table_options: dict[str, str], default: int | None = None) -> int | None:
    """Parse the ``max_records_per_batch`` cap.

    Returns ``default`` when the option is absent and ``None`` (no cap)
    for ``0``.  A negative or non-integer value raises ``ValueError``.
    """
    raw = table_options.get("max_records_per_batch")
    if raw is None or str(raw).strip() == "":
        return default
    value = parse_int_option(table_options, "max_records_per_batch", 0)
    if value < 0:
        raise ValueError(
            "Table option 'max_records_per_batch' must be 0 (no cap) or a positive "
            f"whole number, got {raw!r}"
        )
    return value or None


def resolve_curve_names(table_options: dict[str, str], table_name: str) -> list[str]:
    """Return the curves a curve-scoped table reads, in order, without repeats.

    ``curve_name`` names one curve; ``curve_names`` is a JSON list of
    curves (e.g. ``["DE Wind Power Production MWh/h 15min Actual", ...]``).
    Exactly one of the two must be set.
    """
    single = (table_options.get("curve_name") or "").strip()
    many = (table_options.get("curve_names") or "").strip()
    if single and many:
        raise ValueError(
            f"Table '{table_name}' takes either table_options['curve_name'] or "
            "table_options['curve_names'], not both"
        )
    if single:
        return [single]
    if not many:
        raise ValueError(
            f"Table '{table_name}' requires table_options['curve_name'] "
            "(one curve) or table_options['curve_names'] (a JSON list of curves)"
        )
    try:
        decoded = json.loads(many)
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"Table option 'curve_names' must be a JSON list of curve names, got {many!r}"
        ) from exc
    if (
        not isinstance(decoded, list)
        or not decoded
        or not all(isinstance(name, str) and name.strip() for name in decoded)
    ):
        raise ValueError(
            f"Table option 'curve_names' must be a non-empty JSON list of curve names, "
            f"got {many!r}"
        )
    return list(dict.fromkeys(name.strip() for name in decoded))


def require_option(table_options: dict[str, str], key: str, table_name: str) -> str:
    """Return a required table option, raising ``ValueError`` if missing."""
    value = (table_options.get(key) or "").strip()
    if not value:
        raise ValueError(f"Table '{table_name}' requires table_options['{key}']")
    return value


# --------------------------------------------------------------------------- #
# Date helpers
# --------------------------------------------------------------------------- #


def parse_iso_date_or_datetime(value: str | None) -> datetime | None:
    """Best-effort ISO 8601 parser tolerating ``Z`` suffix and date-only.

    Always returns an aware datetime: date-only and naive values are
    taken as UTC, so results can be compared with each other safely.
    Returns ``None`` for missing / unparseable input rather than
    raising — callers decide whether the fallback is acceptable.
    """
    if not value:
        return None
    text = value.strip()
    # Date-only form: pad to midnight UTC.
    if len(text) == 10:
        try:
            d = date.fromisoformat(text)
            return datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
        except ValueError:
            return None
    # Tolerate trailing 'Z' (Python <3.11 cannot).
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


_DATE_ONLY = re.compile(r"\d{4}-\d{2}-\d{2}")


def is_date_only(value: str) -> bool:
    """Return whether ``value`` is a plain ``YYYY-MM-DD`` date.

    Matched by pattern first: on Python 3.11+ ``date.fromisoformat`` also
    accepts ISO week dates such as ``2026-W10-1`` (also 10 characters).
    """
    text = value.strip()
    if not _DATE_ONLY.fullmatch(text):
        return False
    try:
        date.fromisoformat(text)
    except ValueError:
        return False
    return True


def to_iso_date(value: datetime) -> str:
    """Return ``YYYY-MM-DD`` for a datetime (UTC interpretation)."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).date().isoformat()


def to_iso_datetime(value: datetime) -> str:
    """Return a normalised ISO 8601 datetime in UTC."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def to_eq_datetime(value: datetime) -> str:
    """Return an Energy-Quantified-compatible datetime string in UTC.

    EQ's query-parameter parser rejects the canonical ISO 8601 form
    (``YYYY-MM-DDTHH:MM:SS+TZ``) and instead requires a space separator
    between the date and time, e.g. ``2026-05-11 12:00:00+00:00``.
    The connector uses it on the wire (``issued-at-latest`` /
    ``issued-at-earliest``) and in the ``instances`` offset.  Offsets
    and response values are compared as parsed datetimes, never as
    text, because responses may carry a local offset.
    """
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(sep=" ", timespec="seconds")


def days_ago_iso_date(days: int, now: datetime | None = None) -> str:
    """Return ``YYYY-MM-DD`` for ``now() - days``."""
    base = now or datetime.now(timezone.utc)
    return to_iso_date(base - timedelta(days=days))


# --------------------------------------------------------------------------- #
# Aggregation buckets for ``frequency`` coarser than a day
# --------------------------------------------------------------------------- #

_ISO_FREQUENCY = re.compile(r"^P(\d+)([DWMY])$")
# Months per bucket for the coarse frequencies whose bucket starts are known:
# a week starts on Monday; a month, quarter or year on its first day.
_MONTH_BUCKETS = {("M", 1): 1, ("M", 3): 3, ("Y", 1): 12}


def frequency_bucket(frequency: str | None) -> tuple[str, int] | None:
    """The bucket of a ``frequency`` coarser than a day, or ``None``.

    ``("W", 1)`` for weeks, ``("M", n)`` for buckets of ``n`` months
    (1, 3 or 12).  ``None`` for no frequency, a day or finer (``P1D``,
    ``PT1H``, ...), or a value that is not an ISO 8601 duration, so
    those reads keep their plain windows.  Any other coarse frequency
    raises: its bucket starts are not known, so windows could still
    split a bucket.
    """
    match = _ISO_FREQUENCY.match((frequency or "").strip().upper())
    if not match:
        return None
    count, unit = int(match.group(1)), match.group(2)
    if unit == "D" and count == 1:
        return None
    if unit == "W" and count == 1:
        return ("W", 1)
    if (unit, count) in _MONTH_BUCKETS:
        return ("M", _MONTH_BUCKETS[(unit, count)])
    raise ValueError(
        f"timeseries frequency {frequency!r} is not supported: windows are aligned to "
        "P1W, P1M, P3M or P1Y buckets (or use P1D or finer and aggregate in Databricks)"
    )


def bucket_start(value: date, bucket: tuple[str, int]) -> date:
    """The first day of the bucket that holds ``value``."""
    unit, months = bucket
    if unit == "W":
        return value - timedelta(days=value.weekday())
    month = (value.month - 1) // months * months + 1
    return date(value.year, month, 1)


def next_bucket_start(value: date, bucket: tuple[str, int]) -> date:
    """The first day of the bucket after the one that holds ``value``."""
    start = bucket_start(value, bucket)
    unit, months = bucket
    if unit == "W":
        return start + timedelta(days=7)
    index = start.month - 1 + months
    return date(start.year + index // 12, index % 12 + 1, 1)


def bucket_windows(start: str, end: str, days: int, bucket: tuple[str, int]) -> list[dict]:
    """``[start, end)`` in windows of about ``days`` that never split a bucket.

    The first window starts at the start of ``start``'s bucket, and
    every later edge is a bucket start (at least one whole bucket per
    window), so each bucket is requested whole, by one window.  Only
    the last window ends at ``end`` itself.
    """
    start_dt = parse_iso_date_or_datetime(start)
    end_dt = parse_iso_date_or_datetime(end)
    if not start_dt or not end_dt or start_dt >= end_dt:
        return []
    cursor, stop = bucket_start(start_dt.date(), bucket), end_dt.date()
    windows: list[dict] = []
    while cursor < stop:
        edge = bucket_start(cursor + timedelta(days=days), bucket)
        if edge <= cursor:
            edge = next_bucket_start(cursor, bucket)
        window_end = min(edge, stop)
        windows.append({"begin": cursor.isoformat(), "end": window_end.isoformat()})
        cursor = window_end
    return windows
