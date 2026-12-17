"""RSS / Atom feed connector.

Two tables:

* ``items``: one row per feed entry, incremental (cdc) keyed on (feed_url, item_id).
* ``feeds``: one row describing the feed itself (snapshot).

Feeds cannot be filtered on the server, so every read fetches the whole document.
The items offset carries the watermark plus HTTP validators, so an unchanged feed
costs one conditional GET and an empty batch.
"""

import hashlib
import json
import logging
import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Iterator, Optional
from urllib.parse import urljoin, urlsplit, urlunsplit

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.rss._parser import (
    ParsedFeed,
    charset_from_content_type,
    decode_document,
    parse_feed,
)
from databricks.labs.community_connector.sources.rss._schemas import (
    FEEDS_SCHEMA,
    ITEMS_SCHEMA,
)

logger = logging.getLogger(__name__)

TABLE_ITEMS = "items"
TABLE_FEEDS = "feeds"
SUPPORTED_TABLES = [TABLE_ITEMS, TABLE_FEEDS]

DEFAULT_TIMEOUT_SECONDS = 30.0
DEFAULT_MAX_RETRIES = 3
DEFAULT_MAX_FEED_BYTES = 20 * 1024 * 1024
DEFAULT_MAX_RECORDS_PER_BATCH = 1000
DEFAULT_USER_AGENT = "lakeflow-rss-connector/0.1"
ACCEPT_HEADER = (
    "application/rss+xml, application/atom+xml, application/rdf+xml;q=0.9, "
    "application/xml;q=0.8, text/xml;q=0.7, */*;q=0.1"
)
RETRIABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
REDIRECT_STATUS_CODES = frozenset({301, 302, 303, 307, 308})
MAX_REDIRECTS = 5
MAX_BACKOFF_SECONDS = 60
MAX_RETRY_AFTER_SECONDS = 120
AUTH_TYPES = frozenset({"none", "basic", "bearer"})

_READ_CHUNK_BYTES = 64 * 1024
# Allows for clock skew between the feed server and this host.
_FUTURE_DATE_TOLERANCE = timedelta(days=1)


class _FetchResult:
    """Outcome of one conditional GET. ``body`` is None on 304."""

    def __init__(
        self,
        status: int,
        body: Optional[bytes],
        etag: Optional[str],
        last_modified: Optional[str],
        final_url: str,
        charset: Optional[str],
    ) -> None:
        self.status = status
        self.body = body
        self.etag = etag
        self.last_modified = last_modified
        self.final_url = final_url
        self.charset = charset


class RssLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for RSS 2.0, RSS 1.0 (RDF) and Atom 1.0 feeds."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self._auth_type = _enum_option(options, "auth_type", AUTH_TYPES, "none")
        self._username = options.get("username")
        self._password = options.get("password")
        self._token = options.get("token")
        if self._auth_type == "basic" and (not self._username or self._password is None):
            raise ValueError("auth_type 'basic' requires the 'username' and 'password' options.")
        if self._auth_type == "bearer" and not self._token:
            raise ValueError("auth_type 'bearer' requires the 'token' option.")

        self._user_agent = options.get("user_agent") or DEFAULT_USER_AGENT
        self._timeout = _positive_float_option(options, "timeout_seconds", DEFAULT_TIMEOUT_SECONDS)
        self._max_retries = _int_option(options, "max_retries", DEFAULT_MAX_RETRIES, minimum=0)
        self._extra_headers = _extra_headers_option(options.get("extra_headers"))
        # Credentials and extra_headers are attached only to requests for this origin.
        self._base_origin = _base_origin_option(
            options, self._auth_type, bool(self._extra_headers)
        )
        self._session: Optional[requests.Session] = None

    def __getstate__(self) -> dict:
        # Spark pickles the reader; a live Session is not worth shipping.
        state = self.__dict__.copy()
        state["_session"] = None
        return state

    # ------------------------------------------------------------------
    # LakeflowConnect interface
    # ------------------------------------------------------------------

    def list_tables(self) -> list[str]:
        return list(SUPPORTED_TABLES)

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        self._validate_table(table_name)
        self._feed_url(table_options)
        return ITEMS_SCHEMA if table_name == TABLE_ITEMS else FEEDS_SCHEMA

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        self._validate_table(table_name)
        self._feed_url(table_options)
        if table_name == TABLE_ITEMS:
            return {
                "primary_keys": ["feed_url", "item_id"],
                "cursor_field": "effective_at",
                "ingestion_type": "cdc",
            }
        return {"primary_keys": ["feed_url"], "ingestion_type": "snapshot"}

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        self._validate_table(table_name)
        feed_url = self._feed_url(table_options)
        max_feed_bytes = _int_option(
            table_options, "max_feed_bytes", DEFAULT_MAX_FEED_BYTES, minimum=1
        )
        if table_name == TABLE_FEEDS:
            return self._read_feed_snapshot(feed_url, max_feed_bytes)
        max_records = _int_option(
            table_options, "max_records_per_batch", DEFAULT_MAX_RECORDS_PER_BATCH, minimum=1
        )
        return self._read_items(feed_url, start_offset, max_records, max_feed_bytes)

    # ------------------------------------------------------------------
    # Tables
    # ------------------------------------------------------------------

    def _read_feed_snapshot(
        self, feed_url: str, max_feed_bytes: int
    ) -> tuple[Iterator[dict], dict]:
        fetched_at = datetime.now(timezone.utc)
        result = self._fetch(feed_url, max_feed_bytes)
        parsed = self._parse(result, max_feed_bytes)
        feed = parsed.feed
        row = {
            "feed_url": feed_url,
            "title": feed["title"],
            "link": feed["link"],
            "description": feed["description"],
            "language": feed["language"],
            "updated_at": _iso(feed["updated_at"]),
            "generator": feed["generator"],
            "image": feed["image"],
            "ttl": feed["ttl"],
            "feed_format": parsed.feed_format,
            "fetched_at": _iso(fetched_at),
        }
        return iter([row]), {}

    def _read_items(
        self,
        feed_url: str,
        start_offset: Optional[dict],
        max_records: int,
        max_feed_bytes: int,
    ) -> tuple[Iterator[dict], dict]:
        state = _ItemsState.from_offset(start_offset, _feed_key(feed_url))

        conditional = None
        if not state.partial and (state.etag or state.last_modified):
            conditional = {"etag": state.etag, "last_modified": state.last_modified}
        result = self._fetch(feed_url, max_feed_bytes, conditional)
        if result.status == 304:
            return iter([]), start_offset or {}

        parsed = self._parse(result, max_feed_bytes)
        fetched_at = datetime.now(timezone.utc)
        _drop_future_dates(parsed.items, fetched_at)

        batch, has_more = _select_batch(parsed.items, state, max_records)
        if not batch and not has_more and not state.partial:
            # Nothing new. Returning the offset unchanged lets the framework see
            # convergence even when ETag or Last-Modified change on every response.
            return iter([]), start_offset or {}
        new_state = state.advance(batch, parsed.items, result, has_more)

        records = [_item_record(item, feed_url, fetched_at) for item in batch]
        return iter(records), new_state.to_offset()

    # ------------------------------------------------------------------
    # HTTP
    # ------------------------------------------------------------------

    @property
    def _http(self) -> requests.Session:
        if self._session is None:
            self._session = requests.Session()
        return self._session

    def _feed_url(self, table_options: Optional[dict[str, str]]) -> str:
        feed_url = _feed_url_option(table_options)
        if self._base_origin is not None and _origin(feed_url) != self._base_origin:
            raise ValueError(
                "Table option 'feed_url' must have the same origin as base_url when auth_type "
                "or extra_headers is set, because credentials are sent only to base_url. "
                f"This feed is on host {urlsplit(feed_url).hostname!r}, and base_url is "
                f"{_describe_origin(self._base_origin)}."
            )
        return feed_url

    def _request_headers(self, credentialed: bool) -> dict[str, str]:
        headers = {"User-Agent": self._user_agent, "Accept": ACCEPT_HEADER}
        if credentialed:
            headers.update(self._extra_headers)
            if self._auth_type == "bearer":
                headers["Authorization"] = f"Bearer {self._token}"
        return headers

    def _get(
        self, feed_url: str, conditional: Optional[dict[str, Optional[str]]]
    ) -> tuple[requests.Response, str]:
        """One GET, following redirects hop by hop. Returns the final response and its URL.

        Credentials and extra_headers go only to hops on base_url's origin. A redirect to
        another origin is followed without them, so the target never receives them.
        """
        current = feed_url
        for _ in range(MAX_REDIRECTS + 1):
            credentialed = self._base_origin is not None and _origin(current) == self._base_origin
            headers = self._request_headers(credentialed)
            if conditional:
                if conditional.get("etag"):
                    headers["If-None-Match"] = conditional["etag"]
                if conditional.get("last_modified"):
                    headers["If-Modified-Since"] = conditional["last_modified"]
            auth = None
            if credentialed and self._auth_type == "basic":
                auth = (self._username, self._password)
            response = self._http.get(
                current,
                headers=headers,
                auth=auth,
                timeout=self._timeout,
                stream=True,
                allow_redirects=False,
            )
            location = response.headers.get("Location")
            if response.status_code in REDIRECT_STATUS_CODES and location:
                response.close()
                current = urljoin(current, location)
                if urlsplit(current).scheme not in ("http", "https"):
                    raise RuntimeError(
                        f"Feed {_redact_url(feed_url)} redirected to a non-http(s) location"
                    )
                continue
            return response, current
        raise RuntimeError(
            f"Feed {_redact_url(feed_url)} exceeded {MAX_REDIRECTS} redirects"
        )

    def _fetch(
        self,
        feed_url: str,
        max_feed_bytes: int,
        conditional: Optional[dict[str, Optional[str]]] = None,
    ) -> _FetchResult:
        """GET the feed with bounded retries on transient failures.

        Retries 429, 500, 502, 503 and 504, plus connection errors and timeouts. Other
        4xx and 5xx raise immediately. Every error message names the redacted URL
        (no query string), so tokens placed in query parameters do not leak.
        """
        redacted = _redact_url(feed_url)

        for attempt in range(self._max_retries + 1):
            is_last_attempt = attempt >= self._max_retries
            try:
                response, final_url = self._get(feed_url, conditional)
            except (requests.ConnectionError, requests.Timeout) as exc:
                if is_last_attempt:
                    raise RuntimeError(
                        f"Feed request to {redacted} failed after {attempt + 1} attempt(s): "
                        f"{type(exc).__name__}"
                    ) from None
                wait = _backoff_seconds(attempt)
                logger.warning(
                    "Feed request to %s hit %s (attempt %d); retrying in %.1fs",
                    redacted, type(exc).__name__, attempt + 1, wait,
                )
                time.sleep(wait)
                continue

            try:
                status = response.status_code
                if status in RETRIABLE_STATUS_CODES:
                    if is_last_attempt:
                        raise RuntimeError(
                            f"Feed {redacted} returned HTTP {status} after "
                            f"{attempt + 1} attempt(s)"
                        )
                    wait = _retry_wait_seconds(response, attempt)
                    logger.warning(
                        "Feed %s returned HTTP %d (attempt %d); retrying in %.1fs",
                        redacted, status, attempt + 1, wait,
                    )
                    time.sleep(wait)
                    continue
                if status == 304:
                    return _FetchResult(304, None, None, None, final_url, None)
                if status >= 400:
                    raise RuntimeError(f"Feed {redacted} returned HTTP {status}")

                body = _read_bounded(response, max_feed_bytes)
                return _FetchResult(
                    status=status,
                    body=body,
                    etag=response.headers.get("ETag"),
                    last_modified=response.headers.get("Last-Modified"),
                    final_url=final_url,
                    charset=charset_from_content_type(response.headers.get("Content-Type")),
                )
            finally:
                response.close()

        raise RuntimeError(f"Feed request to {redacted} did not complete")  # pragma: no cover

    def _parse(self, result: _FetchResult, max_feed_bytes: int) -> ParsedFeed:
        document = decode_document(result.body or b"", result.charset, max_feed_bytes)
        return parse_feed(document, base_url=result.final_url)

    # ------------------------------------------------------------------
    # Validation
    # ------------------------------------------------------------------

    def _validate_table(self, table_name: str) -> None:
        if table_name not in SUPPORTED_TABLES:
            raise ValueError(
                f"Table '{table_name}' is not supported. Supported tables: {SUPPORTED_TABLES}"
            )


# ----------------------------------------------------------------------
# Items offset state
# ----------------------------------------------------------------------


class _ItemsState:
    """The items offset, decoded.

    * ``watermark``/``tie_ids``: the newest dated item emitted, and the ids already
      emitted at exactly that timestamp. Items older than the watermark are not
      re-emitted.
    * ``undated``: for each undated item emitted, a digest of its content. An
      undated item is emitted again only when its own content changes, so unrelated
      feed-level churn (a rebuild timestamp, say) does not re-emit it.
    * ``etag``/``last_modified``: validators from the last read that emitted rows.
      Reads that emit nothing return the offset unchanged, so they are not stored.
    * ``partial``: the last batch stopped before the document was drained. While
      partial, no validators are sent and the document is treated as unfinished, so
      the next call continues where this one stopped.
    """

    def __init__(
        self,
        feed_key: str,
        watermark: Optional[datetime],
        tie_ids: list[str],
        etag: Optional[str],
        last_modified: Optional[str],
        undated: dict[str, str],
        partial: bool,
    ) -> None:
        self.feed_key = feed_key
        self.watermark = watermark
        self.tie_ids = tie_ids
        self.etag = etag
        self.last_modified = last_modified
        self.undated = undated
        self.partial = partial

    @classmethod
    def from_offset(cls, offset: Optional[dict], feed_key: str) -> "_ItemsState":
        # An offset recorded for a different feed_url belongs to another table config.
        if not offset or offset.get("feed_key") != feed_key:
            return cls(feed_key, None, [], None, None, {}, False)
        watermark = offset.get("watermark")
        return cls(
            feed_key=feed_key,
            watermark=datetime.fromisoformat(watermark) if watermark else None,
            tie_ids=list(offset.get("tie_ids") or []),
            etag=offset.get("etag"),
            last_modified=offset.get("last_modified"),
            undated=dict(offset.get("undated") or {}),
            partial=bool(offset.get("partial")),
        )

    def advance(
        self,
        batch: list[dict[str, Any]],
        document_items: list[dict[str, Any]],
        result: _FetchResult,
        has_more: bool,
    ) -> "_ItemsState":
        watermark, tie_ids = self.watermark, list(self.tie_ids)
        dated = [item for item in batch if _dated_at(item) is not None]
        if dated:
            newest = max(_dated_at(item) for item in dated)
            at_newest = sorted(item["item_id"] for item in dated if _dated_at(item) == newest)
            if watermark is None or newest > watermark:
                watermark, tie_ids = newest, at_newest
            elif newest == watermark:
                tie_ids = sorted(set(tie_ids) | set(at_newest))

        # Keep a digest for every undated item that is already emitted and still in
        # the document; items no longer present drop out of the map.
        emitted_ids = {item["item_id"] for item in batch}
        undated = {}
        for item in document_items:
            if _dated_at(item) is not None:
                continue
            digest = _item_digest(item)
            if item["item_id"] in emitted_ids or self.undated.get(item["item_id"]) == digest:
                undated[item["item_id"]] = digest

        if has_more:
            return _ItemsState(
                feed_key=self.feed_key,
                watermark=watermark,
                tie_ids=tie_ids,
                etag=None,
                last_modified=None,
                undated=undated,
                partial=True,
            )
        return _ItemsState(
            feed_key=self.feed_key,
            watermark=watermark,
            tie_ids=tie_ids,
            etag=result.etag,
            last_modified=result.last_modified,
            undated=undated,
            partial=False,
        )

    def to_offset(self) -> dict:
        return {
            "feed_key": self.feed_key,
            "watermark": _iso(self.watermark),
            "tie_ids": self.tie_ids,
            "etag": self.etag,
            "last_modified": self.last_modified,
            "undated": self.undated,
            "partial": self.partial,
        }


def _select_batch(
    items: list[dict[str, Any]],
    state: _ItemsState,
    max_records: int,
) -> tuple[list[dict[str, Any]], bool]:
    """Pick the next batch of items to emit, oldest dated first, then undated.

    Dated items qualify when newer than the watermark, or at the watermark but not
    yet emitted. Undated items qualify when their content digest differs from the
    one recorded when they were last emitted.
    """
    dated_candidates = []
    undated_candidates = []
    for item in items:
        dated = _dated_at(item)
        if dated is None:
            if state.undated.get(item["item_id"]) != _item_digest(item):
                undated_candidates.append(item)
            continue
        if state.watermark is None or dated > state.watermark:
            dated_candidates.append(item)
        elif dated == state.watermark and item["item_id"] not in state.tie_ids:
            dated_candidates.append(item)

    dated_candidates.sort(key=lambda item: (_dated_at(item), item["item_id"]))
    ordered = dated_candidates + undated_candidates
    batch = ordered[:max_records]
    return batch, len(ordered) > max_records


def _dated_at(item: dict[str, Any]) -> Optional[datetime]:
    return item.get("updated_at") or item.get("published_at")


def _drop_future_dates(items: list[dict[str, Any]], now: datetime) -> None:
    """Clear dates well ahead of the fetch time.

    The watermark only moves forward, so one mistyped future date would hide every
    real item dated before it. Such entries fall back to the undated path instead.
    """
    horizon = now + _FUTURE_DATE_TOLERANCE
    cleared = 0
    for item in items:
        for key in ("updated_at", "published_at"):
            if item.get(key) is not None and item[key] > horizon:
                item[key] = None
                cleared += 1
    if cleared:
        logger.warning("Ignoring %d feed date(s) more than a day in the future.", cleared)


def _item_digest(item: dict[str, Any]) -> str:
    # default=str keeps datetimes stable across runs; sort_keys makes the digest
    # independent of dict construction order.
    material = json.dumps(item, sort_keys=True, default=str)
    return hashlib.sha256(material.encode("utf-8")).hexdigest()[:32]


def _item_record(item: dict[str, Any], feed_url: str, fetched_at: datetime) -> dict[str, Any]:
    dated = _dated_at(item)
    return {
        "feed_url": feed_url,
        "item_id": item["item_id"],
        "raw_guid": item["raw_guid"],
        "title": item["title"],
        "link": item["link"],
        "links": item["links"],
        "summary": item["summary"],
        "content": item["content"],
        "authors": item["authors"],
        "categories": item["categories"],
        "published_at": _iso(item["published_at"]),
        "updated_at": _iso(item["updated_at"]),
        # Cursor for CDC sequencing. Dated items use their own date, so a re-seen item
        # keeps its cursor. Undated items fall back to fetched_at, which is non-null.
        "effective_at": _iso(dated or fetched_at),
        "comments_url": item["comments_url"],
        "enclosures": item["enclosures"],
        "source": item["source"],
        "fetched_at": _iso(fetched_at),
    }


# ----------------------------------------------------------------------
# Option and HTTP helpers
# ----------------------------------------------------------------------


def _feed_key(feed_url: str) -> str:
    # A digest keeps the checkpointed offset free of the URL, which can carry tokens.
    return hashlib.sha256(feed_url.encode("utf-8")).hexdigest()[:32]


def _feed_url_option(table_options: Optional[dict[str, str]]) -> str:
    value = (table_options or {}).get("feed_url", "")
    value = value.strip() if isinstance(value, str) else ""
    if not value:
        raise ValueError("Table option 'feed_url' is required: set it to the feed's http(s) URL.")
    parts = urlsplit(value)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError(
            f"Table option 'feed_url' must be an absolute http(s) URL, got {_redact_url(value)!r}."
        )
    return value


def _base_origin_option(options: dict, auth_type: str, has_extra_headers: bool) -> Optional[tuple]:
    """Origin that receives the credentials and extra_headers, or None when there are none.

    Without credentials any feed URL is allowed, so base_url is optional.
    """
    secrets = auth_type != "none" or has_extra_headers
    raw = (options.get("base_url") or "").strip()
    if not raw:
        if secrets:
            raise ValueError(
                "Option 'base_url' is required when auth_type or extra_headers is set: it names "
                "the host that receives the credentials and extra_headers."
            )
        return None
    parts = urlsplit(raw)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError(
            "Option 'base_url' must be an absolute URL, for example https://feeds.example.com."
        )
    if secrets and parts.scheme != "https":
        raise ValueError("Option 'base_url' must be https when auth_type or extra_headers is set.")
    return _origin(raw) if secrets else None


def _origin(url: str) -> tuple:
    """(scheme, host, port) of a URL. Userinfo and path are left out of the comparison."""
    parts = urlsplit(url)
    return parts.scheme, parts.hostname, parts.port


def _describe_origin(origin: tuple) -> str:
    scheme, host, port = origin
    return f"{scheme}://{host}" + (f":{port}" if port else "")


def _enum_option(options: dict[str, str], name: str, allowed: frozenset, default: str) -> str:
    value = (options.get(name) or default).strip().lower()
    if value not in allowed:
        raise ValueError(f"Option '{name}' must be one of {sorted(allowed)}, got {value!r}.")
    return value


def _int_option(options: dict, name: str, default: int, minimum: int) -> int:
    raw = options.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        value = int(str(raw).strip())
    except ValueError:
        raise ValueError(f"Option '{name}' must be an integer, got {raw!r}.") from None
    if value < minimum:
        raise ValueError(f"Option '{name}' must be at least {minimum}, got {value}.")
    return value


def _positive_float_option(options: dict, name: str, default: float) -> float:
    raw = options.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        value = float(str(raw).strip())
    except ValueError:
        raise ValueError(f"Option '{name}' must be a number, got {raw!r}.") from None
    if value <= 0:
        raise ValueError(f"Option '{name}' must be greater than 0, got {value}.")
    return value


def _extra_headers_option(raw: Optional[str]) -> dict[str, str]:
    if raw is None or not raw.strip():
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        # The value may hold a credential, so it is not echoed in the message.
        raise ValueError("Option 'extra_headers' must be a JSON object of string values.") from None
    if not isinstance(parsed, dict) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in parsed.items()
    ):
        raise ValueError("Option 'extra_headers' must be a JSON object of string values.")
    return parsed


def _read_bounded(response: requests.Response, max_feed_bytes: int) -> bytes:
    declared = response.headers.get("Content-Length")
    if declared and declared.isdigit() and int(declared) > max_feed_bytes:
        raise ValueError(
            f"Feed is {declared} bytes, which exceeds max_feed_bytes ({max_feed_bytes})."
        )
    buffer = bytearray()
    for chunk in response.iter_content(chunk_size=_READ_CHUNK_BYTES):
        buffer.extend(chunk)
        if len(buffer) > max_feed_bytes:
            raise ValueError(
                f"Feed exceeds max_feed_bytes ({max_feed_bytes}); raise the option to read it."
            )
    return bytes(buffer)


def _backoff_seconds(attempt: int) -> float:
    return float(min(2**attempt, MAX_BACKOFF_SECONDS))


def _retry_wait_seconds(response: requests.Response, attempt: int) -> float:
    header = response.headers.get("Retry-After")
    if header:
        stripped = header.strip()
        if stripped.isdigit():
            return float(min(int(stripped), MAX_RETRY_AFTER_SECONDS))
        try:
            when = parsedate_to_datetime(stripped)
        except (TypeError, ValueError, IndexError):
            when = None
        if when is not None:
            if when.tzinfo is None:
                when = when.replace(tzinfo=timezone.utc)
            delta = (when - datetime.now(timezone.utc)).total_seconds()
            return float(min(max(delta, 0.0), MAX_RETRY_AFTER_SECONDS))
    return _backoff_seconds(attempt)


def _redact_url(url: str) -> str:
    """Scheme, host, port and path only. Userinfo and query strings are dropped."""
    parts = urlsplit(url)
    host = parts.hostname or ""
    if parts.port:
        host = f"{host}:{parts.port}"
    return urlunsplit((parts.scheme, host, parts.path, "", ""))


def _iso(value: Optional[datetime]) -> Optional[str]:
    return value.isoformat() if value is not None else None
