"""HTTP access for the sitemap connector.

Retries, politeness, robots.txt, redirect handling, a destination check that refuses
non-public addresses, and size caps. Redirects are followed by hand so every hop is
checked before it is requested and secrets are attached only to the base origin.
"""

import ipaddress
import logging
import math
import socket
import time
import zlib
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Callable, Optional
from urllib.parse import urljoin, urlsplit

import requests
from urllib3.util import parse_url as parse_connect_target

from databricks.labs.community_connector.sources.sitemap._options import (
    HTTP_SCHEMES,
    ConnectionSettings,
    netloc_of,
    origin_of,
)
from databricks.labs.community_connector.sources.sitemap._robots import RobotsRules

logger = logging.getLogger(__name__)

RETRIABLE_STATUS = frozenset({408, 425, 429, 500, 502, 503, 504})
REDIRECT_STATUS = frozenset({301, 302, 303, 307, 308})
MAX_REDIRECTS = 5
MAX_BACKOFF_SECONDS = 30.0
MAX_RETRY_AFTER_SECONDS = 60.0
MAX_CRAWL_DELAY_SECONDS = 60.0
MAX_SITEMAP_BYTES = 50 * 1024 * 1024  # sitemaps.org limit for one uncompressed sitemap file
MAX_ROBOTS_BYTES = 512 * 1024
GZIP_MAGIC = b"\x1f\x8b"
# Statuses that say the page exists but this request was refused or throttled.
ACCESS_OR_THROTTLE_STATUS = frozenset({401, 403, 407, 408, 425, 429})
PAGE_ACCEPT = "text/html,application/xhtml+xml;q=0.9,*/*;q=0.1"


class FetchError(RuntimeError):
    """A request failed after retries, or the response cannot be used safely."""

    def __init__(self, message: str, status: Optional[int] = None):
        super().__init__(message)
        self.status = status


class BlockedUrlError(FetchError):
    """The URL uses a non-http(s) scheme or resolves to a non-public address."""


class RobotsDisallowedError(BlockedUrlError):
    """robots.txt disallows the URL, so it is not requested."""


class OversizedBodyError(FetchError):
    """A compressed body would expand past its size limit."""


@dataclass
class FetchResult:
    url: str
    status: int
    content_type: Optional[str]
    etag: Optional[str]
    last_modified: Optional[str]
    body: bytes
    too_large: bool


def resolve_host(host: str) -> list:
    """Every address the host resolves to. Kept as a module function so tests can stub DNS."""
    try:
        infos = socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)
    except (OSError, UnicodeError) as e:
        raise FetchError(f"cannot resolve {host}: {e}") from e
    return [info[4][0] for info in infos]


def parse_http_date(value: Optional[str]) -> Optional[datetime]:
    """An HTTP date as an aware UTC datetime, or None when absent or not a date."""
    if not value:
        return None
    try:
        parsed = parsedate_to_datetime(value)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except (TypeError, ValueError, OverflowError):
        return None


def gunzip_capped(data: bytes, limit: int) -> bytes:
    """Decompress gzip data, including concatenated members, refusing output over ``limit``."""
    out = []
    total = 0
    rest = data
    while rest:
        decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)
        try:
            chunk = decoder.decompress(rest, limit + 1 - total)
        except zlib.error as e:
            raise FetchError(f"corrupt gzip body: {e}") from e
        total += len(chunk)
        if total > limit or decoder.unconsumed_tail:
            raise OversizedBodyError(
                f"decompressed body exceeds {limit} bytes; refusing to expand it"
            )
        if not decoder.eof:
            raise FetchError("truncated gzip body")
        out.append(chunk)
        rest = decoder.unused_data.lstrip(b"\x00")  # gzip allows zero padding after a member
    return b"".join(out)


def _retry_after_seconds(value: Optional[str]) -> Optional[float]:
    if not value:
        return None
    try:
        seconds = float(value)
    except ValueError:
        seconds = None
    if seconds is not None:
        if not math.isfinite(seconds):
            return None
        return min(max(seconds, 0.0), MAX_RETRY_AFTER_SECONDS)
    when = parse_http_date(value)
    if when is None:
        return None
    delta = (when - datetime.now(timezone.utc)).total_seconds()
    return min(max(delta, 0.0), MAX_RETRY_AFTER_SECONDS)


class SitemapHttp:
    """Shared HTTP client for one connector instance.

    Caches robots.txt per origin (including a failed fetch, so one bad robots.txt is
    not retried for every URL) and paces requests per origin.
    """

    def __init__(self, settings: ConnectionSettings, session: Optional[requests.Session] = None):
        self._settings = settings
        self._session = session or requests.Session()
        self._session.headers.update({"User-Agent": settings.user_agent, "Accept-Encoding": "gzip"})
        self._robots: dict = {}
        self._last_request: dict = {}
        self._resolved: dict = {}
        self._warned_crawl_delay: set = set()

    # ------------------------------------------------------------------ robots

    def robots_for(self, url: str) -> RobotsRules:
        """Parsed robots.txt for the origin of ``url``.

        Only a confirmed absence (404 or 410) means no restrictions. Any other status,
        a network failure or an oversized file raises, because the crawl rules and the
        Sitemap lines are then unknown and the run must not guess.
        """
        origin = origin_of(url)
        cached = self._robots.get(origin)
        if isinstance(cached, FetchError):
            raise cached
        if cached is not None:
            return cached
        try:
            parser = self._fetch_robots(origin)
        except FetchError as e:
            self._robots[origin] = e
            raise
        self._robots[origin] = parser
        return parser

    def _fetch_robots(self, origin: str) -> RobotsRules:
        result = self.get(f"{origin}/robots.txt", max_bytes=MAX_ROBOTS_BYTES, with_secrets=False)
        if result.too_large:
            raise FetchError(f"robots.txt for {origin} is larger than {MAX_ROBOTS_BYTES} bytes")
        if result.status == 200:
            # A markup page (WAF challenge, login) has no rules and no Sitemap lines; treating it
            # as an empty robots.txt would narrow the listing. Plain-text robots never starts
            # with "<".
            if result.body.lstrip()[:1] == b"<":
                raise FetchError(
                    f"robots.txt for {origin} looks like an HTML page (challenge or login?); "
                    "cannot trust its Sitemap lines"
                )
            # utf-8-sig drops a byte-order mark; left in, it hides the first user-agent line.
            text = result.body.decode("utf-8-sig", errors="replace")
            return RobotsRules.parse(text)
        if result.status in (404, 410):
            logger.info("robots.txt for %s returned HTTP %d; no restrictions",
                        origin, result.status)
            return RobotsRules.parse("")
        raise FetchError(
            f"robots.txt for {origin} returned HTTP {result.status}; cannot crawl safely",
            status=result.status,
        )

    def sitemap_hints(self, origin_url: str) -> list:
        """The ``Sitemap:`` lines from an origin's robots.txt."""
        return list(self.robots_for(origin_url).sitemaps)

    def allowed(self, url: str) -> bool:
        if not self._settings.respect_robots_txt:
            return True
        return self.robots_for(url).can_fetch(self._user_agent_token(), url)

    def _user_agent_token(self) -> str:
        return self._settings.user_agent.split("/", 1)[0].strip()

    def _pace(self, origin: str) -> None:
        delay = self._settings.request_delay_seconds
        rules = self._robots.get(origin)
        if self._settings.respect_robots_txt and isinstance(rules, RobotsRules):
            crawl_delay = rules.crawl_delay(self._user_agent_token())
            if crawl_delay:
                if crawl_delay > MAX_CRAWL_DELAY_SECONDS and origin not in self._warned_crawl_delay:
                    self._warned_crawl_delay.add(origin)
                    logger.warning(
                        "robots.txt for %s asks for Crawl-delay %.0fs; capping the wait at %.0fs",
                        origin, crawl_delay, MAX_CRAWL_DELAY_SECONDS,
                    )
                delay = max(delay, min(crawl_delay, MAX_CRAWL_DELAY_SECONDS))
        last = self._last_request.get(origin)
        if last is not None and delay > 0:
            wait = delay - (time.monotonic() - last)
            if wait > 0:
                time.sleep(wait)
        self._last_request[origin] = time.monotonic()

    # ------------------------------------------------------------------ destinations

    def check_destination(self, url: str) -> None:
        """Refuse URLs that are not http(s) or whose host resolves to a non-public address.

        Blocks the cloud metadata service (169.254.169.254), loopback and private ranges.
        """
        try:
            parts = urlsplit(url)
            host = parts.hostname
            # requests connects to the host urllib3 parses, which can differ from urlsplit's
            # (a backslash before "@" moves the authority). Check the host that is connected to.
            connect_host = parse_connect_target(url).host
        except ValueError as e:
            raise BlockedUrlError(f"refusing malformed URL {url!r}: {e}") from e
        if parts.scheme not in HTTP_SCHEMES or not host:
            raise BlockedUrlError(f"refusing non-http(s) URL {url!r}")
        if not connect_host or connect_host.strip("[]").lower() != host.lower():
            raise BlockedUrlError(
                f"refusing {url!r}: the URL parsers disagree on its host ({host!r} vs {connect_host!r})"
            )
        host = connect_host.strip("[]")
        try:
            addresses = [str(ipaddress.ip_address(host))]
        except ValueError:
            addresses = self._resolved.get(host)
            if addresses is None:
                addresses = resolve_host(host)
                self._resolved[host] = addresses
        for address in addresses:
            if not ipaddress.ip_address(address).is_global:
                raise BlockedUrlError(
                    f"refusing {url!r}: host resolves to non-public address {address}"
                )

    # ------------------------------------------------------------------ fetch

    def get(
        self,
        url: str,
        max_bytes: int,
        with_secrets: bool = True,
        same_host: Optional[str] = None,
        allow: Optional[Callable[[str], bool]] = None,
    ) -> FetchResult:
        """GET with redirects checked hop by hop, retries on 429/5xx and network errors.

        Non-2xx responses are returned, not raised. The body is read up to ``max_bytes``;
        a longer body sets ``too_large``. Secrets are attached only to hops whose origin is
        ``base_url``'s origin. With ``same_host`` set, a redirect to another host is not
        followed: the 3xx response is returned with ``url`` set to the redirect target.
        ``allow`` is asked about each hop and a False answer raises RobotsDisallowedError.
        """
        current = url
        for _ in range(MAX_REDIRECTS + 1):
            self.check_destination(current)
            if allow is not None and not allow(current):
                raise RobotsDisallowedError(f"robots.txt disallows {current}")
            secrets = with_secrets and self._settings.secrets_configured and (
                origin_of(current) == origin_of(self._settings.base_url or "")
            )
            response = self._send(current, secrets)
            location = response.headers.get("Location")
            if response.status_code in REDIRECT_STATUS and location:
                try:
                    target = urljoin(current, location)
                except ValueError as e:
                    raise BlockedUrlError(f"refusing malformed redirect {location!r}: {e}") from e
                response.close()
                if same_host is not None and netloc_of(target) != same_host:
                    return FetchResult(url=target, status=response.status_code, content_type=None,
                                       etag=None, last_modified=None, body=b"", too_large=False)
                current = target
                continue
            response, body, too_large = self._read_body(response, current, secrets, max_bytes)
            return FetchResult(
                url=current,
                status=response.status_code,
                content_type=response.headers.get("Content-Type"),
                etag=response.headers.get("ETag"),
                last_modified=response.headers.get("Last-Modified"),
                body=body,
                too_large=too_large,
            )
        raise FetchError(f"more than {MAX_REDIRECTS} redirects starting at {url}")

    def _read_body(self, response, url: str, with_secrets: bool, max_bytes: int):
        """Read one response body. A read that fails mid-stream re-requests the hop.

        The returned response is the one whose body was read. A connection reset is as
        transient as a refused connection.
        """
        attempt = 0
        while True:
            try:
                body, too_large = _read_capped(response, max_bytes)
            except requests.RequestException as e:
                response.close()
                if attempt >= self._settings.max_retries:
                    raise FetchError(f"reading {url} failed: {e}") from e
                self._backoff(attempt, None, url, type(e).__name__)
                attempt += 1
                response = self._send(url, with_secrets)
                if response.status_code in REDIRECT_STATUS:
                    # Redirects are followed only on the first request; a redirect here would be
                    # recorded as a permanent status and blank the stored content.
                    response.close()
                    raise FetchError(
                        f"{url} answered with a redirect while its body was being re-read; "
                        "treating it as a transient failure"
                    )
                continue
            response.close()
            return response, body, too_large

    def _send(self, url: str, with_secrets: bool):
        headers = {"Accept": PAGE_ACCEPT}
        auth = None
        if with_secrets:
            headers.update(dict(self._settings.extra_headers))
            if self._settings.auth_type == "bearer":
                headers["Authorization"] = f"Bearer {self._settings.token}"
            elif self._settings.auth_type == "basic":
                auth = (self._settings.username, self._settings.password)

        attempt = 0
        max_retries = self._settings.max_retries
        while True:
            self._pace(origin_of(url))
            try:
                response = self._session.get(
                    url,
                    headers=headers,
                    auth=auth,
                    timeout=self._settings.timeout_seconds,
                    stream=True,
                    allow_redirects=False,
                )
            except requests.exceptions.InvalidURL as e:
                raise BlockedUrlError(f"malformed URL {url!r}: {e}") from e
            except ValueError as e:
                # requests parses Location headers even when it does not follow them.
                raise BlockedUrlError(f"malformed URL {url!r}: {e}") from e
            except requests.RequestException as e:
                if attempt >= max_retries:
                    raise FetchError(f"GET {url} failed: {e}") from e
                self._backoff(attempt, None, url, type(e).__name__)
                attempt += 1
                continue
            if response.status_code in RETRIABLE_STATUS and attempt < max_retries:
                retry_after = response.headers.get("Retry-After")
                response.close()
                self._backoff(attempt, retry_after, url, f"HTTP {response.status_code}")
                attempt += 1
                continue
            return response

    def get_sitemap_bytes(self, url: str) -> bytes:
        """Fetch one sitemap file, gunzipping it when it is gzip-compressed."""
        result = self.get(url, max_bytes=MAX_SITEMAP_BYTES)
        if result.too_large:
            raise FetchError(f"sitemap {url} exceeds {MAX_SITEMAP_BYTES} bytes")
        if result.status != 200:
            raise FetchError(f"sitemap {url} returned HTTP {result.status}", status=result.status)
        body = result.body
        if body[:2] == GZIP_MAGIC:
            body = gunzip_capped(body, MAX_SITEMAP_BYTES)
        return body

    def _backoff(self, attempt: int, retry_after: Optional[str], url: str, reason: str) -> None:
        wait = _retry_after_seconds(retry_after)
        if wait is None:
            wait = min(MAX_BACKOFF_SECONDS, float(2**attempt))
        logger.warning("sitemap connector: retrying %s in %.1fs after %s (attempt %d of %d)",
                       url, wait, reason, attempt + 1, self._settings.max_retries)
        time.sleep(wait)


def _read_capped(response: requests.Response, max_bytes: int) -> tuple:
    chunks = []
    total = 0
    for chunk in response.iter_content(chunk_size=65536):
        total += len(chunk)
        if total > max_bytes:
            return b"", True
        chunks.append(chunk)
    return b"".join(chunks), False
