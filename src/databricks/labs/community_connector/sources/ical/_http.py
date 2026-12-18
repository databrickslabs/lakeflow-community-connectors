"""HTTP access for calendar documents: retries, bounded body, credential scoping.

Calendar URLs are often secret (a token sits in the path), so errors name only the
host and the calendar key, never the URL.
"""

import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from email.message import Message
from email.utils import parsedate_to_datetime
from typing import NamedTuple, Optional
from urllib.parse import urljoin, urlsplit

import requests

logger = logging.getLogger(__name__)

RETRIABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
REDIRECT_STATUS_CODES = frozenset({301, 302, 303, 307, 308})
MAX_REDIRECTS = 5
MAX_BACKOFF_SECONDS = 60.0
MAX_RETRY_AFTER_SECONDS = 120.0
_READ_CHUNK_BYTES = 64 * 1024


class CalendarFetchError(RuntimeError):
    """A calendar could not be downloaded after retries, or the response is unusable."""


class Download(NamedTuple):
    body: bytes
    # charset parameter of the final response's Content-Type, lower-cased; None if absent.
    charset: Optional[str]


@dataclass(frozen=True)
class HttpSettings:
    auth_type: str
    username: Optional[str]
    password: Optional[str]
    token: Optional[str]
    user_agent: str
    timeout_seconds: float
    max_retries: int
    extra_headers: tuple
    # (scheme, host, port) of base_url. Credentials go only to requests on this origin.
    credential_origin: Optional[tuple]


def origin_of(url: str) -> tuple:
    """(scheme, host, port) of a URL. Userinfo and path are left out of the comparison."""
    parts = urlsplit(url)
    return parts.scheme, parts.hostname, parts.port


def describe(url: str, calendar_key: str) -> str:
    """Host and calendar key only: the path may hold the secret."""
    return f"host {urlsplit(url).hostname} (calendar_key {calendar_key})"


class CalendarHttp:
    """Downloads one calendar document per call. One requests.Session per connector."""

    def __init__(self, settings: HttpSettings, session: Optional[requests.Session] = None):
        self._settings = settings
        self._session = session

    @property
    def session(self) -> requests.Session:
        if self._session is None:
            self._session = requests.Session()
        return self._session

    def _credentialed(self, url: str) -> bool:
        origin = self._settings.credential_origin
        return origin is not None and origin_of(url) == origin

    def get_bytes(self, url: str, calendar_key: str, max_bytes: int) -> Download:
        """GET the document, following redirects hop by hop.

        Credentials go only to hops on the credential origin (base_url). A redirect to
        another origin is followed without them.
        """
        current = url
        for _ in range(MAX_REDIRECTS + 1):
            response = self._send(
                current, calendar_key, send_credentials=self._credentialed(current)
            )
            try:
                if response.status_code in REDIRECT_STATUS_CODES:
                    location = response.headers.get("Location")
                    if not location:
                        raise CalendarFetchError(
                            f"calendar at {describe(current, calendar_key)} redirected "
                            f"without a Location header"
                        )
                    current = urljoin(current, location)
                    if urlsplit(current).scheme not in ("http", "https"):
                        raise CalendarFetchError(
                            f"calendar at {describe(url, calendar_key)} redirected to a "
                            f"non-http(s) location"
                        )
                    continue
                if response.status_code >= 400:
                    raise CalendarFetchError(
                        f"calendar at {describe(current, calendar_key)} returned "
                        f"HTTP {response.status_code}"
                    )
                try:
                    body = _read_bounded(response, max_bytes, calendar_key)
                except requests.RequestException as exc:
                    raise CalendarFetchError(
                        f"calendar at {describe(current, calendar_key)} failed while "
                        f"downloading: {type(exc).__name__}"
                    ) from None
                return Download(body, _declared_charset(response))
            finally:
                response.close()
        raise CalendarFetchError(
            f"calendar at {describe(url, calendar_key)} exceeded {MAX_REDIRECTS} redirects"
        )

    def _headers(self, send_credentials: bool) -> dict:
        headers = {
            "User-Agent": self._settings.user_agent,
            "Accept": "text/calendar, text/plain;q=0.9, */*;q=0.1",
        }
        if send_credentials:
            # Extra headers may carry credentials, so they follow the same origin rule.
            headers.update(dict(self._settings.extra_headers))
            if self._settings.auth_type == "bearer":
                headers["Authorization"] = f"Bearer {self._settings.token}"
        return headers

    def _send(self, url: str, calendar_key: str, send_credentials: bool) -> requests.Response:
        """One GET with bounded retries on 429/5xx and transport errors."""
        headers = self._headers(send_credentials)
        auth = None
        if send_credentials and self._settings.auth_type == "basic":
            auth = (self._settings.username, self._settings.password)
        where = describe(url, calendar_key)

        for attempt in range(self._settings.max_retries + 1):
            is_last = attempt >= self._settings.max_retries
            try:
                response = self.session.get(
                    url,
                    headers=headers,
                    auth=auth,
                    timeout=self._settings.timeout_seconds,
                    stream=True,
                    allow_redirects=False,
                )
            except (requests.ConnectionError, requests.Timeout) as exc:
                if is_last:
                    raise CalendarFetchError(
                        f"calendar at {where} failed after {attempt + 1} attempt(s): "
                        f"{type(exc).__name__}"
                    ) from None
                wait = _backoff_seconds(attempt)
                logger.warning("calendar at %s: %s (attempt %d); retrying in %.1fs",
                               where, type(exc).__name__, attempt + 1, wait)
                time.sleep(wait)
                continue
            except requests.RequestException as exc:
                # requests puts the full URL into some messages (InvalidSchema, InvalidURL),
                # and that URL can hold the secret, so only the exception type is kept.
                raise CalendarFetchError(
                    f"calendar at {where} could not be requested: {type(exc).__name__}"
                ) from None

            if response.status_code not in RETRIABLE_STATUS_CODES:
                return response
            if is_last:
                status = response.status_code
                response.close()
                raise CalendarFetchError(
                    f"calendar at {where} returned HTTP {status} after {attempt + 1} attempt(s)"
                )
            wait = _retry_wait_seconds(response, attempt)
            logger.warning("calendar at %s: HTTP %d (attempt %d); retrying in %.1fs",
                           where, response.status_code, attempt + 1, wait)
            response.close()
            time.sleep(wait)
        raise CalendarFetchError(f"calendar at {where} did not complete")  # pragma: no cover


def _declared_charset(response: requests.Response) -> Optional[str]:
    """The Content-Type charset. No default: RFC 6657 leaves text/calendar without one."""
    header = response.headers.get("Content-Type")
    if not header:
        return None
    message = Message()
    message["Content-Type"] = header
    return message.get_content_charset()


def _read_bounded(response: requests.Response, max_bytes: int, calendar_key: str) -> bytes:
    declared = response.headers.get("Content-Length", "")
    if declared.isdigit() and int(declared) > max_bytes:
        raise ValueError(
            f"calendar {calendar_key} is {declared} bytes, which exceeds "
            f"max_calendar_bytes ({max_bytes})"
        )
    buffer = bytearray()
    for chunk in response.iter_content(chunk_size=_READ_CHUNK_BYTES):
        buffer.extend(chunk)
        if len(buffer) > max_bytes:
            raise ValueError(
                f"calendar {calendar_key} exceeds max_calendar_bytes ({max_bytes}); "
                f"raise the table option to read it"
            )
    return bytes(buffer)


def _backoff_seconds(attempt: int) -> float:
    return float(min(2**attempt, MAX_BACKOFF_SECONDS))


def _retry_wait_seconds(response: requests.Response, attempt: int) -> float:
    header = (response.headers.get("Retry-After") or "").strip()
    if header.isdigit():
        return float(min(int(header), MAX_RETRY_AFTER_SECONDS))
    if header:
        try:
            when = parsedate_to_datetime(header)
        except (TypeError, ValueError, IndexError):
            when = None
        if when is not None:
            if when.tzinfo is None:
                when = when.replace(tzinfo=timezone.utc)
            delta = (when - datetime.now(timezone.utc)).total_seconds()
            return float(min(max(delta, 0.0), MAX_RETRY_AFTER_SECONDS))
    return _backoff_seconds(attempt)
