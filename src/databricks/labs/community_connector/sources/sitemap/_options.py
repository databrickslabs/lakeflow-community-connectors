"""Connection and table option parsing for the sitemap connector.

Every option arrives as a string, so parsing and validation live here, once.
"""

import json
import math
import re
from dataclasses import dataclass, field
from typing import Optional
from urllib.parse import urldefrag, urlsplit

DEFAULT_USER_AGENT = (
    "lakeflow-sitemap-connector/0.1 "
    "(+https://github.com/databrickslabs/lakeflow-community-connectors)"
)
DEFAULT_REQUEST_DELAY_SECONDS = 0.5
DEFAULT_TIMEOUT_SECONDS = 30.0
DEFAULT_MAX_RETRIES = 3
DEFAULT_MAX_PAGE_BYTES = 5 * 1024 * 1024
DEFAULT_URLS_BATCH = 1000
DEFAULT_PAGES_BATCH = 100
# Any page that fails transiently, or is refused, fails the run: a snapshot cannot keep
# the stored content of a page it failed to fetch, so the default is to write nothing.
DEFAULT_MAX_FAILED_PAGE_RATIO = 0.0
# Permanent HTTP errors (404, 410, ...) across most of a run look like a broken deploy.
DEFAULT_MAX_UNFETCHED_PAGE_RATIO = 0.5
AUTH_TYPES = ("none", "basic", "bearer")
HTTP_SCHEMES = ("http", "https")
_TRUE = {"true", "1", "yes"}
_FALSE = {"false", "0", "no"}


def netloc_of(url: str) -> str:
    return urlsplit(url).netloc.lower()


def origin_of(url: str) -> str:
    # Lowercased like netloc_of, so the secrets check cannot disagree with the host filter.
    parts = urlsplit(url)
    return f"{parts.scheme.lower()}://{parts.netloc.lower()}"


def clean_http_url(url: str) -> Optional[str]:
    """``url`` without its fragment and with its host lowercased, when it is an absolute
    http(s) URL, else None.

    The host is case-insensitive, so ``WWW.Example.com`` and ``www.example.com`` must be one
    row. Untrusted sitemap entries can hold malformed hosts (such as an unclosed IPv6 bracket)
    that make urlsplit raise; those are not URLs the connector can use, so they are skipped.
    """
    if any(char in url for char in "\t\r\n"):
        # urlsplit strips these, so the spliced netloc would name a different host or port.
        return None
    try:
        cleaned, _ = urldefrag(url)
        parts = urlsplit(cleaned)
    except ValueError:
        return None
    if parts.scheme not in HTTP_SCHEMES or not parts.netloc:
        return None
    if "@" not in parts.netloc:
        # Userinfo is case-sensitive, so a URL that carries it keeps its netloc as written.
        start = cleaned.index("//") + 2
        cleaned = cleaned[:start] + parts.netloc.lower() + cleaned[start + len(parts.netloc):]
    return cleaned


@dataclass(frozen=True)
class ConnectionSettings:
    """Connection-level options shared by every table read.

    Secrets (password, token, extra_headers) are sent only to ``base_url``'s origin (scheme,
    host and port), so a table option cannot send them to a host the connection owner did not
    choose.
    """

    auth_type: str
    username: Optional[str] = field(repr=False)
    password: Optional[str] = field(repr=False)
    token: Optional[str] = field(repr=False)
    base_url: Optional[str]
    user_agent: str
    timeout_seconds: float
    max_retries: int
    extra_headers: tuple = field(repr=False)
    respect_robots_txt: bool
    request_delay_seconds: float

    @property
    def secrets_configured(self) -> bool:
        return self.auth_type != "none" or bool(self.extra_headers)

    @property
    def base_host(self) -> str:
        return netloc_of(self.base_url or "")


@dataclass(frozen=True)
class SiteOptions:
    """Table-level options describing which site and URLs a table covers."""

    sitemap_root: str
    sitemap_url: Optional[str]
    site_url: Optional[str]
    include_patterns: tuple
    exclude_patterns: tuple
    max_urls: int
    max_page_bytes: int
    same_host_only: bool
    max_records_per_batch: int
    max_failed_page_ratio: float
    max_unfetched_page_ratio: float
    skip_missing_child_sitemaps: bool
    allow_empty_snapshot: bool

    @property
    def root_host(self) -> str:
        return netloc_of(self.sitemap_url or self.site_url or "")

    @property
    def cache_key(self) -> tuple:
        return (
            self.sitemap_root,
            tuple(p.pattern for p in self.include_patterns),
            tuple(p.pattern for p in self.exclude_patterns),
            self.max_urls,
            self.same_host_only,
            self.skip_missing_child_sitemaps,
        )


def _bool(name: str, raw: Optional[str], default: bool) -> bool:
    if raw is None or str(raw).strip() == "":
        return default
    value = str(raw).strip().lower()
    if value in _TRUE:
        return True
    if value in _FALSE:
        return False
    raise ValueError(f"'{name}' must be true or false, got {raw!r}")


def _int(name: str, raw: Optional[str], default: int, minimum: int = 0) -> int:
    if raw is None or str(raw).strip() == "":
        return default
    try:
        value = int(str(raw).strip())
    except ValueError as e:
        raise ValueError(f"'{name}' must be an integer, got {raw!r}") from e
    if value < minimum:
        raise ValueError(f"'{name}' must be >= {minimum}, got {value}")
    return value


def _float(name: str, raw: Optional[str], default: float) -> float:
    if raw is None or str(raw).strip() == "":
        return default
    try:
        value = float(str(raw).strip())
    except ValueError as e:
        raise ValueError(f"'{name}' must be a number, got {raw!r}") from e
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"'{name}' must be a finite number >= 0, got {raw!r}")
    return value


def _positive(name: str, raw: Optional[str], default: float) -> float:
    # requests rejects a zero timeout with an error that reads as a bad URL, so refuse it here.
    value = _float(name, raw, default)
    if value <= 0:
        raise ValueError(f"'{name}' must be > 0, got {raw!r}")
    return value


def _ratio(name: str, raw: Optional[str], default: float) -> float:
    if raw is None or str(raw).strip() == "":
        return default
    try:
        value = float(str(raw).strip())
    except ValueError as e:
        raise ValueError(f"'{name}' must be a number from 0 to 1, got {raw!r}") from e
    if not math.isfinite(value) or not 0.0 <= value <= 1.0:
        raise ValueError(f"'{name}' must be a number from 0 to 1, got {raw!r}")
    return value


def _check_http_url(name: str, url: str) -> str:
    parts = urlsplit(url)
    if parts.scheme not in HTTP_SCHEMES or not parts.netloc:
        raise ValueError(f"'{name}' must be an absolute http(s) URL, got {url!r}")
    return url.strip()


def parse_connection_settings(options: dict) -> ConnectionSettings:
    auth_type = (options.get("auth_type") or "none").strip().lower()
    if auth_type not in AUTH_TYPES:
        raise ValueError(f"'auth_type' must be one of {AUTH_TYPES}, got {auth_type!r}")
    username = options.get("username")
    password = options.get("password")
    token = options.get("token")
    if auth_type == "basic" and not (username and password):
        raise ValueError("auth_type=basic requires 'username' and 'password'")
    if auth_type == "bearer" and not token:
        raise ValueError("auth_type=bearer requires 'token'")

    raw_headers = (options.get("extra_headers") or "").strip()
    headers: dict = {}
    if raw_headers:
        try:
            headers = json.loads(raw_headers)
        except json.JSONDecodeError as e:
            raise ValueError(
                "'extra_headers' must be a JSON object of header names to values"
            ) from e
        if not isinstance(headers, dict) or not all(
            isinstance(k, str) and isinstance(v, str) for k, v in headers.items()
        ):
            raise ValueError("'extra_headers' must be a JSON object of string to string")

    base_url = (options.get("base_url") or "").strip() or None
    if base_url:
        base_url = _check_http_url("base_url", base_url)
    settings = ConnectionSettings(
        auth_type=auth_type,
        username=username,
        password=password,
        token=token,
        base_url=base_url,
        user_agent=(options.get("user_agent") or DEFAULT_USER_AGENT).strip(),
        timeout_seconds=_positive(
            "timeout_seconds", options.get("timeout_seconds"), DEFAULT_TIMEOUT_SECONDS
        ),
        max_retries=_int("max_retries", options.get("max_retries"), DEFAULT_MAX_RETRIES),
        extra_headers=tuple(sorted(headers.items())),
        respect_robots_txt=_bool("respect_robots_txt", options.get("respect_robots_txt"), True),
        request_delay_seconds=_float(
            "request_delay_seconds",
            options.get("request_delay_seconds"),
            DEFAULT_REQUEST_DELAY_SECONDS,
        ),
    )
    if settings.secrets_configured:
        if not base_url:
            raise ValueError(
                "'base_url' is required when auth_type or extra_headers is set: it names the "
                "host that receives the credentials and headers"
            )
        if urlsplit(base_url).scheme != "https":
            raise ValueError("'base_url' must be https when credentials or extra_headers are set")
    return settings


def _patterns(name: str, raw: Optional[str]) -> tuple:
    """Accepts a JSON list of regexes or a single regex string.

    A value starting with '[' is a JSON list when it parses as one. Otherwise it is a
    single regex, such as ``[a-z]+/docs/``.
    """
    if raw is None or not raw.strip():
        return ()
    text = raw.strip()
    items = [text]
    if text.startswith("["):
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            parsed = None
        if isinstance(parsed, list):
            if not all(isinstance(p, str) for p in parsed):
                raise ValueError(f"'{name}' must be a JSON list of strings")
            items = parsed
    compiled = []
    for pattern in items:
        try:
            compiled.append(re.compile(pattern))
        except re.error as e:
            raise ValueError(f"'{name}' contains an invalid regex {pattern!r}: {e}") from e
    return tuple(compiled)


def parse_site_options(table_options: dict, default_batch: int) -> SiteOptions:
    sitemap_url = (table_options.get("sitemap_url") or "").strip() or None
    site_url = (table_options.get("site_url") or "").strip() or None
    if bool(sitemap_url) == bool(site_url):
        raise ValueError("Exactly one of 'sitemap_url' or 'site_url' must be set")
    if sitemap_url:
        sitemap_url = _check_http_url("sitemap_url", sitemap_url)
    if site_url:
        site_url = _check_http_url("site_url", site_url)

    return SiteOptions(
        sitemap_root=sitemap_url or site_url,
        sitemap_url=sitemap_url,
        site_url=site_url,
        include_patterns=_patterns("include_patterns", table_options.get("include_patterns")),
        exclude_patterns=_patterns("exclude_patterns", table_options.get("exclude_patterns")),
        max_urls=_int("max_urls", table_options.get("max_urls"), 0),
        max_page_bytes=_int(
            "max_page_bytes", table_options.get("max_page_bytes"), DEFAULT_MAX_PAGE_BYTES, minimum=1
        ),
        same_host_only=_bool("same_host_only", table_options.get("same_host_only"), True),
        max_records_per_batch=_int(
            "max_records_per_batch",
            table_options.get("max_records_per_batch"),
            default_batch,
            minimum=1,
        ),
        max_failed_page_ratio=_ratio(
            "max_failed_page_ratio",
            table_options.get("max_failed_page_ratio"),
            DEFAULT_MAX_FAILED_PAGE_RATIO,
        ),
        max_unfetched_page_ratio=_ratio(
            "max_unfetched_page_ratio",
            table_options.get("max_unfetched_page_ratio"),
            DEFAULT_MAX_UNFETCHED_PAGE_RATIO,
        ),
        skip_missing_child_sitemaps=_bool(
            "skip_missing_child_sitemaps", table_options.get("skip_missing_child_sitemaps"), False
        ),
        allow_empty_snapshot=_bool(
            "allow_empty_snapshot", table_options.get("allow_empty_snapshot"), False
        ),
    )
