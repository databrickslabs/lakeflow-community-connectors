"""Utility helpers for the Klaviyo connector.

This module centralises:

* HTTP retry/backoff (429 with ``Retry-After``; 500/502/503/504).
* Per-table rate-limit pacing (Klaviyo's S-tier 3/s, 60/m for ``flows``).
* Link-cursor pagination (parse ``links.next`` → opaque ``page[cursor]``).
* JSON:API record flattening (hoist ``id``/``type`` + unwrap
  ``attributes`` → flat top-level fields).
* Argument parsing (``max_records_per_batch``, ``page_size``,
  ``lookback_seconds``).
"""

import logging
import random
import threading
import time
from collections import deque
from typing import Any, Iterator
from urllib.parse import unquote, urlparse

import requests


_LOG = logging.getLogger(__name__)

# Retriable HTTP status codes — 429 (rate-limit) plus the usual 5xx
# transient errors.  We do not retry 4xx other than 429 because they
# represent programmer errors (bad filter, missing scope, etc.).
RETRIABLE_STATUS_CODES = {429, 500, 502, 503, 504}

MAX_RETRIES = 6
INITIAL_BACKOFF_SECONDS = 1.0  # doubled each retry; jittered ±20%.

# Per-request timeouts.  Tuple form: (connect, read).  Read timeout is
# larger because Klaviyo can be slow on large pages (events, templates).
REQUEST_TIMEOUT: tuple[float, float] = (5.0, 30.0)
# Upper bound on an honoured ``Retry-After`` (seconds).
MAX_RETRY_AFTER_SECONDS = 300.0
# Statuses that mean the API key is wrong or lacks the needed scope.
AUTH_ERROR_STATUS_CODES = frozenset({401, 403})


# --------------------------------------------------------------------------- #
# Argument parsing helpers
# --------------------------------------------------------------------------- #


def parse_int_option(
    table_options: dict[str, str],
    key: str,
    default: int | None = None,
    *,
    allow_zero: bool = False,
) -> int | None:
    """Read an integer option from ``table_options``.

    Returns ``default`` when the key is missing or empty.  A value that
    is present but not a whole number, or out of range (must be
    positive, or non-negative with ``allow_zero`` — e.g.
    ``lookback_seconds=0`` turns the lookback off), raises
    ``ValueError`` naming the option rather than being replaced.
    """
    raw = table_options.get(key)
    if raw is None or str(raw).strip() == "":
        return default
    minimum = 0 if allow_zero else 1
    try:
        value = int(str(raw).strip())
    except ValueError:
        value = minimum - 1
    if value < minimum:
        kind = "a non-negative" if allow_zero else "a positive"
        raise ValueError(f"Table option '{key}' must be {kind} whole number, got {raw!r}")
    return value


# --------------------------------------------------------------------------- #
# Rate-limit pacing
# --------------------------------------------------------------------------- #


class RatePacer:
    """Thread-safe rate-limit pacer using a sliding log of request times.

    Configured with two budgets (per second and per minute), it blocks
    the caller until one more request keeps every 1 s and every 60 s
    span within its budget.  Used for the ``flows`` table, which Klaviyo
    limits to 3/s and 60/m.  Counting every rolling span is at least as
    strict as a limit counted per fixed window, so it stays under quota.
    """

    def __init__(self, burst_per_sec: float, steady_per_min: float) -> None:
        self._burst_limit = burst_per_sec
        self._steady_limit = steady_per_min
        # Times of the requests in the last 60 s; older entries are
        # pruned on each acquire.
        self._timestamps: deque[float] = deque()
        self._lock = threading.Lock()

    def acquire(self) -> None:
        """Block until issuing one more request fits both budgets."""
        if self._burst_limit <= 0 and self._steady_limit <= 0:
            return
        while True:
            with self._lock:
                now = time.monotonic()
                # Drop everything older than 60 s — anything older
                # never constrains either budget.
                while self._timestamps and now - self._timestamps[0] > 60.0:
                    self._timestamps.popleft()

                # Count requests in the burst (1 s) window.
                burst_count = sum(1 for t in self._timestamps if now - t < 1.0)
                steady_count = len(self._timestamps)

                wait_burst = 0.0
                if self._burst_limit > 0 and burst_count >= self._burst_limit:
                    # Wait until the oldest in-burst entry rolls off.
                    oldest_in_burst = next(t for t in self._timestamps if now - t < 1.0)
                    wait_burst = max(0.0, 1.0 - (now - oldest_in_burst))

                wait_steady = 0.0
                if self._steady_limit > 0 and steady_count >= self._steady_limit:
                    wait_steady = max(0.0, 60.0 - (now - self._timestamps[0]))

                wait = max(wait_burst, wait_steady)
                if wait <= 0.0:
                    self._timestamps.append(now)
                    return

            # Drop the lock before sleeping so siblings can also wait
            # in parallel without serialising on the lock.
            time.sleep(wait + 0.01)


def make_pacer(table_name: str) -> RatePacer | None:
    """Return a per-table pacer for tables that need explicit pacing.

    Only ``flows`` (S-tier: 3/s, 60/m) gets an explicit pacer.  Higher
    tiers (L, XL) are unlikely to be hit by a single-driver connector
    and the cost of acquiring the pacer would dwarf the benefit.

    Returning ``None`` means "no pacing — issue requests as fast as the
    server allows; rely on 429 retry/backoff if we ever do hit limits."
    """
    if table_name == "flows":
        return RatePacer(burst_per_sec=3, steady_per_min=60)
    return None


# --------------------------------------------------------------------------- #
# HTTP request with retry / backoff
# --------------------------------------------------------------------------- #


def _retry_wait(response: requests.Response | None, backoff: float) -> float:
    """Seconds to wait before the next attempt.

    Honours ``Retry-After`` (seconds; Klaviyo sends it on 429), clamped
    to a sane bound, with *positive* jitter only so the retry never
    lands before the server's window ends.  Without the header, uses
    the exponential backoff with ±20% jitter to avoid herd retries.
    """
    raw = response.headers.get("Retry-After") if response is not None else None
    try:
        server_wait = float(raw) if raw is not None else None
    except (TypeError, ValueError):
        server_wait = None
    if server_wait is not None:
        return max(0.0, min(server_wait, MAX_RETRY_AFTER_SECONDS)) * (1.0 + random.uniform(0, 0.2))
    return backoff * (1.0 + random.uniform(-0.2, 0.2))


def request_with_retry(
    session: requests.Session,
    url: str,
    params: dict[str, str] | None = None,
    pacer: RatePacer | None = None,
) -> requests.Response:
    """Issue a GET request with exponential backoff on retriable errors.

    Retries ``RETRIABLE_STATUS_CODES`` and transient network failures
    (``requests.Timeout`` / ``requests.ConnectionError`` /
    ``ChunkedEncodingError``) up to
    ``MAX_RETRIES`` times, waiting per :func:`_retry_wait`.  Returns
    the final response (success or failure) for the caller to judge;
    raises ``RuntimeError`` if every attempt failed at the network
    level.  Every request uses ``REQUEST_TIMEOUT`` to bound socket waits.
    """
    backoff = INITIAL_BACKOFF_SECONDS
    failure = ""
    last_exc: Exception | None = None
    for attempt in range(1, MAX_RETRIES + 1):
        if pacer is not None:
            pacer.acquire()
        response: requests.Response | None = None
        try:
            response = session.get(url, params=params, timeout=REQUEST_TIMEOUT)
        except (
            requests.Timeout,
            requests.ConnectionError,
            # A connection that drops while the body is read.
            requests.exceptions.ChunkedEncodingError,
        ) as exc:
            failure = type(exc).__name__
            last_exc = exc
        else:
            if response.status_code not in RETRIABLE_STATUS_CODES:
                return response
            failure = f"HTTP {response.status_code}"
        if attempt == MAX_RETRIES:
            if response is not None:
                return response
            break
        wait = _retry_wait(response, backoff)
        _LOG.warning(
            "Klaviyo %s failed (%s); retrying in %.2fs (attempt %d/%d)",
            url,
            failure,
            wait,
            attempt,
            MAX_RETRIES,
        )
        time.sleep(max(0.0, wait))
        backoff *= 2.0
    raise RuntimeError(
        f"Klaviyo request to {url} failed after {MAX_RETRIES} attempts ({failure})"
    ) from last_exc


def api_get(
    session: requests.Session,
    url: str,
    params: dict[str, str] | None,
    label: str,
    pacer: RatePacer | None = None,
) -> dict[str, Any]:
    """GET a Klaviyo endpoint and return the JSON body.

    Raises ``RuntimeError`` with a descriptive label on non-200 status;
    the message names the ``revision`` header sent, since a retired or
    unknown revision is one cause of a 400.
    """
    response = request_with_retry(session, url, params=params, pacer=pacer)
    if response.status_code in AUTH_ERROR_STATUS_CODES:
        raise RuntimeError(
            f"Klaviyo rejected the request for {label} ({response.status_code}). "
            "Check the 'api_key' connection option (a private key, prefix pk_) and "
            f"that it has read access to {label}. Response: {response.text[:500]}"
        )
    if response.status_code != 200:
        revision = session.headers.get("revision")
        raise RuntimeError(
            f"Klaviyo API error for {label} (revision {revision}): "
            f"{response.status_code} {response.text[:500]}"
        )
    try:
        return response.json()
    except ValueError as exc:
        # A 200 that is not JSON (an HTML maintenance or proxy page) is
        # not retried: the retry policy covers 429 / 5xx and network
        # errors, and the sync's own retry re-runs the read from its
        # saved offset.
        revision = session.headers.get("revision")
        raise RuntimeError(
            f"Klaviyo returned a 200 response for {label} (revision {revision}) that is "
            f"not JSON: {response.text[:200]!r}"
        ) from exc


# --------------------------------------------------------------------------- #
# Link-cursor pagination
# --------------------------------------------------------------------------- #


def extract_next_cursor(payload: dict[str, Any]) -> str | None:
    """Extract the opaque ``page[cursor]`` value from a Klaviyo response.

    Klaviyo returns ``links.next`` as a full URL with a URL-encoded
    ``page[cursor]`` query parameter.  Returns ``None`` when no more
    pages remain.
    """
    links = payload.get("links")
    if not isinstance(links, dict):
        return None
    next_url = links.get("next")
    if not next_url:
        return None
    try:
        parsed = urlparse(next_url)
    except (TypeError, ValueError):
        return None
    # Percent-decode the raw query by hand: ``parse_qs`` turns a literal
    # ``+`` into a space, which would corrupt a base64 cursor.
    for part in parsed.query.split("&"):
        key, _, value = part.partition("=")
        if unquote(key) == "page[cursor]" and value:
            return unquote(value)
    return None


def paginate_get(
    session: requests.Session,
    url: str,
    initial_params: dict[str, str],
    label: str,
    pacer: RatePacer | None = None,
) -> Iterator[dict[str, Any]]:
    """Yield ``data[*]`` records by following ``links.next`` cursors.

    The first request uses ``initial_params``.  Each follow-up request
    keeps the same params + adds ``page[cursor]`` from the previous
    response.  Stops when ``links.next`` is null.

    A short read never passes silently: a 200 body without a ``data``
    list (or object) raises, since an empty read would replace a snapshot
    table (``metrics``) with no rows, and so does a ``links.next`` that
    carries no ``page[cursor]``, since the later pages would be skipped.
    """
    params = dict(initial_params)
    while True:
        body = api_get(session, url, params, label, pacer=pacer)
        data = body.get("data") if isinstance(body, dict) else None
        if isinstance(data, list):
            yield from data
        elif isinstance(data, dict):
            # Single-resource response — not expected for collection
            # endpoints, but be defensive.
            yield data
        else:
            raise RuntimeError(f"Klaviyo returned no data list for {label}")
        cursor = extract_next_cursor(body)
        if not cursor:
            links = body.get("links")
            if isinstance(links, dict) and links.get("next"):
                raise RuntimeError(
                    f"Klaviyo sent a next link without a page[cursor] for {label}; "
                    "stopping instead of skipping the later pages"
                )
            return
        params["page[cursor]"] = cursor


# --------------------------------------------------------------------------- #
# JSON:API record flattening
# --------------------------------------------------------------------------- #


def flatten_record(raw: dict[str, Any]) -> dict[str, Any]:
    """Flatten one JSON:API record to a flat dict.

    Klaviyo records look like::

        {
          "type": "profile",
          "id": "01H...",
          "attributes": {"email": "...", "updated": "..."},
          "relationships": {...},
          "links": {...}
        }

    This function hoists ``id`` and ``type`` to the top level and
    unwraps every key in ``attributes``.  Relationship FKs are NOT
    extracted by default — callers that need specific FKs (e.g. the
    ``events`` table's ``profile`` and ``metric`` relationships) should
    extract them via :func:`relationship_id` after calling this.

    ``relationships`` and ``links`` are dropped from the output to keep
    the row shape clean.  The original raw record is not mutated.

    Tolerant of records already in flat shape (no ``attributes`` key,
    e.g. when served by the source-simulator's corpus-from-schema
    bootstrapper) — those are returned as a shallow copy with only the
    ``relationships``/``links`` envelope keys stripped.
    """
    attrs = raw.get("attributes")
    if isinstance(attrs, dict):
        flat: dict[str, Any] = dict(attrs)
        # Wrapper fields override any same-named attribute (shouldn't
        # happen in practice, but be deterministic).
        flat["id"] = raw.get("id")
        flat["type"] = raw.get("type")
        return flat
    # Already-flat record (no ``attributes`` envelope).  Strip
    # ``relationships`` / ``links`` if present — anything else is a
    # legitimate top-level field.
    flat = {k: v for k, v in raw.items() if k not in ("relationships", "links")}
    return flat


def relationship_id(raw: dict[str, Any], rel_name: str) -> str | None:
    """Pull ``relationships[rel_name].data.id`` from a raw JSON:API record.

    Returns ``None`` when the relationship is absent, ``data`` is null
    (meaning "no related resource"), or any layer is missing.
    """
    rels = raw.get("relationships")
    if not isinstance(rels, dict):
        return None
    rel = rels.get(rel_name)
    if not isinstance(rel, dict):
        return None
    data = rel.get("data")
    if not isinstance(data, dict):
        return None
    rel_id = data.get("id")
    return str(rel_id) if rel_id is not None else None
