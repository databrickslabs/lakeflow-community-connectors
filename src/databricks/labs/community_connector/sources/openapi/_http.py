"""HTTP access to the source API and to the OpenAPI document.

Credentials go only to the API's own origin (scheme, host, port). Redirects
are followed only within that origin. Error messages and logs show the URL
without its query string, because an ``api_key`` sent as a query parameter
must not appear in them. Response-body excerpts in errors have the connection's
secrets replaced, because APIs sometimes echo the credential back.
"""

import base64
import logging
import re
import time
from datetime import datetime, timezone
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from typing import Any, Callable, Optional
from urllib.parse import quote, quote_plus, urljoin, urlsplit

import requests
from requests.auth import HTTPBasicAuth

from databricks.labs.community_connector.sources.openapi._refs import origin_of, parse_document

_LOG = logging.getLogger(__name__)

RETRIABLE_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})
REDIRECT_STATUS_CODES = frozenset({301, 302, 303, 307, 308})
# A load balancer can reset the connection while the body streams in; that
# failure is raised by requests after the send, so it must be retried here too.
RETRIABLE_EXCEPTIONS = (
    requests.ConnectionError,
    requests.Timeout,
    requests.exceptions.ChunkedEncodingError,
    requests.exceptions.ContentDecodingError,
)
MAX_REDIRECTS = 3
MAX_BACKOFF_SECONDS = 30.0
MAX_RETRY_AFTER_SECONDS = 60.0
MAX_ERROR_BODY_CHARS = 300
_HEADER_NAME = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")


@dataclass(frozen=True)
class AuthConfig:
    """Connection-level authentication. ``auth_type`` is none, bearer, basic or api_key."""

    auth_type: str = "none"
    token: str = ""
    username: str = ""
    password: str = ""
    api_key: str = ""
    api_key_name: str = "X-API-Key"
    api_key_in: str = "header"


def redacted_url(url: str) -> str:
    """The URL without userinfo or query string, safe for messages and logs."""
    parts = urlsplit(url)
    port = f":{parts.port}" if parts.port else ""
    return f"{parts.scheme}://{parts.hostname or ''}{port}{parts.path}"


def _error_excerpt(response: requests.Response, secrets: tuple[str, ...]) -> str:
    """A short, secret-free part of an error body, for the error message.

    Secrets are replaced in the whole body before it is cut: a secret that straddles
    the cut would otherwise survive as its leading part.
    """
    text = response.text or ""
    for secret in secrets:
        text = text.replace(secret, "***")
    text = text[:MAX_ERROR_BODY_CHARS].strip()
    return f": {text}" if text else ""


def _secret_forms(auth: AuthConfig, extra_headers: dict[str, str]) -> tuple[str, ...]:
    """Every spelling of the connection's secrets that an API might echo back.

    Longest first, so a secret is replaced before any secret that is its substring.
    """
    forms = {auth.token, auth.password, auth.api_key, *extra_headers.values()}
    if auth.api_key:
        # A query key is percent-encoded by requests, and a server may echo it either way.
        forms.add(quote(auth.api_key, safe=""))
        forms.add(quote_plus(auth.api_key))
    if auth.auth_type == "basic" and auth.username:
        # requests encodes basic credentials as Latin-1, so both encodings are covered.
        for encoding in ("utf-8", "latin-1"):
            try:
                pair = f"{auth.username}:{auth.password}".encode(encoding)
            except UnicodeEncodeError:
                continue
            forms.add(base64.b64encode(pair).decode())
    return tuple(sorted((f for f in forms if f), key=len, reverse=True))


def parse_retry_after(value: str) -> Optional[float]:
    """Seconds in a ``Retry-After`` header: integer seconds or an HTTP-date."""
    text = value.strip()
    try:
        return max(0.0, float(text))
    except ValueError:
        pass
    try:
        when = parsedate_to_datetime(text)
    except (TypeError, ValueError):
        return None
    if when is None:
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return max(0.0, (when - datetime.now(timezone.utc)).total_seconds())


def _backoff(attempt: int) -> float:
    return min(MAX_BACKOFF_SECONDS, float(2**attempt))


def _retry_delay(requested: Optional[float], attempt: int) -> float:
    if requested is not None:
        return min(requested, MAX_RETRY_AFTER_SECONDS)
    return _backoff(attempt)


def _retrying(
    send: Callable[[], requests.Response],
    label: str,
    max_retries: int,
    secrets: tuple[str, ...] = (),
) -> requests.Response:
    """Call ``send`` until it returns a non-transient response.

    Retries HTTP 408/429/500/502/503/504 and connection errors, timeouts and
    broken bodies, with exponential backoff capped at ``MAX_BACKOFF_SECONDS``.
    ``Retry-After`` is honoured up to ``MAX_RETRY_AFTER_SECONDS``; a longer wait
    fails at once, because retrying early only spends the server's quota.
    Exceptions are re-raised without their chained context, because requests
    puts the full URL, query string included, into its messages.
    """
    attempts = max_retries + 1
    for attempt in range(attempts):
        try:
            response = send()
        except requests.RequestException as exc:
            # Other requests errors, such as a malformed URL, carry the full URL with its
            # query string in their text, so only the type and the redacted label are kept.
            if not isinstance(exc, RETRIABLE_EXCEPTIONS):
                raise RuntimeError(f"GET {label} failed ({type(exc).__name__})") from None
            if attempt + 1 >= attempts:
                raise RuntimeError(
                    f"GET {label} failed after {attempts} attempts ({type(exc).__name__})"
                ) from None
            delay = _backoff(attempt)
            _LOG.warning(
                "GET %s failed (%s); retrying in %.1fs (attempt %d of %d)",
                label,
                type(exc).__name__,
                delay,
                attempt + 1,
                attempts,
            )
            time.sleep(delay)
            continue
        if response.status_code in RETRIABLE_STATUS_CODES:
            header = response.headers.get("Retry-After")
            requested = parse_retry_after(header) if header is not None else None
            if requested is not None and requested > MAX_RETRY_AFTER_SECONDS:
                raise RuntimeError(
                    f"GET {label} returned HTTP {response.status_code}; the server asked to "
                    f"wait {requested:.0f}s, longer than the {MAX_RETRY_AFTER_SECONDS:.0f}s "
                    "this connector waits. Rerun after that delay."
                )
            if attempt + 1 >= attempts:
                raise RuntimeError(
                    f"GET {label} returned HTTP {response.status_code} after {attempts} attempts"
                    + _error_excerpt(response, secrets)
                )
            delay = _retry_delay(requested, attempt)
            _LOG.warning(
                "GET %s returned HTTP %d; retrying in %.1fs (attempt %d of %d)",
                label,
                response.status_code,
                delay,
                attempt + 1,
                attempts,
            )
            time.sleep(delay)
            continue
        return response
    raise RuntimeError(f"GET {label} failed")  # pragma: no cover - the loop always returns


def fetch_document(url: str, timeout: float, max_retries: int) -> Any:
    """Download an OpenAPI document (JSON or YAML) without credentials."""
    if urlsplit(url).scheme not in ("http", "https"):
        raise ValueError(f"spec_url must be an http(s) URL, got {redacted_url(url)!r}")
    label = redacted_url(url)
    headers = {"Accept": "application/json, application/yaml;q=0.9, text/yaml;q=0.8, */*;q=0.1"}
    response = _retrying(
        lambda: requests.get(url, headers=headers, timeout=timeout), label, max_retries
    )
    if response.status_code != 200:
        raise RuntimeError(
            f"could not download the OpenAPI document from {label}: HTTP {response.status_code}"
            + _error_excerpt(response, ())
        )
    return parse_document(response.text, f"the document at {label}")


class HttpClient:
    """GET access to the source API for one connection."""

    def __init__(
        self,
        base_url: str,
        auth: AuthConfig,
        extra_headers: dict[str, str],
        timeout: float,
        max_retries: int,
    ) -> None:
        self.origin = origin_of(base_url)
        self._auth = auth
        self._extra_headers = dict(extra_headers)
        self._timeout = timeout
        self._max_retries = max_retries
        self._secrets = _secret_forms(auth, self._extra_headers)
        # An api_key sent as a query parameter is re-added to every request,
        # including requests made from server-supplied next links.
        self._query_auth = (
            {auth.api_key_name: auth.api_key}
            if auth.auth_type == "api_key" and auth.api_key_in == "query"
            else {}
        )
        self._session: Optional[requests.Session] = None

    def get(self, url: str, params: Optional[dict[str, str]] = None) -> requests.Response:
        label = redacted_url(url)
        response = _retrying(
            lambda: self._send(url, params), label, self._max_retries, self._secrets
        )
        if not 200 <= response.status_code < 300:
            raise RuntimeError(
                f"GET {label} returned HTTP {response.status_code}"
                + _error_excerpt(response, self._secrets)
            )
        return response

    def _send(self, url: str, params: Optional[dict[str, str]]) -> requests.Response:
        session = self._get_session()
        query = {**(params or {}), **self._query_auth}
        target = url
        for _ in range(MAX_REDIRECTS + 1):
            response = session.get(
                target, params=query or None, timeout=self._timeout, allow_redirects=False
            )
            if response.status_code not in REDIRECT_STATUS_CODES or not response.headers.get(
                "Location"
            ):
                return response
            next_url = urljoin(target, response.headers["Location"])
            if origin_of(next_url) != self.origin:
                raise RuntimeError(
                    f"GET {redacted_url(target)} redirected to another host; refusing to follow"
                )
            target = next_url
            # A redirect that carries its own query string replaces the parameters.
            query = {} if urlsplit(next_url).query else dict(self._query_auth)
        raise RuntimeError(f"GET {redacted_url(url)} followed too many redirects")

    def _get_session(self) -> requests.Session:
        if self._session is None:
            session = requests.Session()
            session.headers.update({"Accept": "application/json"})
            session.headers.update(self._extra_headers)
            auth = self._auth
            if auth.auth_type == "bearer":
                session.headers["Authorization"] = f"Bearer {auth.token}"
            elif auth.auth_type == "basic":
                session.auth = HTTPBasicAuth(auth.username, auth.password)
            elif auth.auth_type == "api_key" and auth.api_key_in == "header":
                session.headers[auth.api_key_name] = auth.api_key
            self._session = session
        return self._session


def validate_header_name(name: str) -> bool:
    return bool(_HEADER_NAME.fullmatch(name))
