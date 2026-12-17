"""Sitemap connector: lists a website's URLs from its sitemaps and fetches the pages.

Tables
------
``urls``   snapshot of the URLs listed in the sitemaps (PK sitemap_root + url).
``pages``  snapshot of the fetched pages: HTML metadata, visible text, links
           (PK sitemap_root + url).

Snapshot model
--------------
Each run reads the complete sitemap listing, and ``pages`` fetches every listed URL.
A snapshot apply deletes the rows a read does not return, so a read must never return a
partial listing: an unreadable sitemap fails the run rather than being skipped. A page
that cannot be fetched is recorded with ``skipped_reason`` set and is retried by the next
run. The connector keeps no state between runs.

Offsets
-------
A read is paged over the run's URL list, sorted by URL. The offset ``{"url": <last URL>}``
only moves through the current run; the snapshot framework reads batches until it stops
moving. The list is built on the first call of a read (no offset) and reused by the
later calls of that read.
"""

import bisect
import hashlib
import logging
from collections import Counter, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Iterator, Optional
from urllib.parse import urldefrag

from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.sitemap._http import (
    BlockedUrlError,
    FetchError,
    RobotsDisallowedError,
    SitemapHttp,
    parse_http_date,
)
from databricks.labs.community_connector.sources.sitemap._options import (
    DEFAULT_PAGES_BATCH,
    DEFAULT_URLS_BATCH,
    ConnectionSettings,
    SiteOptions,
    clean_http_url,
    netloc_of,
    origin_of,
    parse_connection_settings,
    parse_site_options,
)
from databricks.labs.community_connector.sources.sitemap._parsing import (
    SitemapDocument,
    SitemapParseError,
    decode_html,
    extract_page,
    format_timestamp,
    parse_sitemap,
)
from databricks.labs.community_connector.sources.sitemap._schemas import PAGES_SCHEMA, URLS_SCHEMA

logger = logging.getLogger(__name__)

TABLES = ("urls", "pages")
MAX_INDEX_DEPTH = 5
MAX_SITEMAP_FILES = 1000
HTML_TYPES = ("text/html", "application/xhtml+xml")
PRIMARY_KEYS = ["sitemap_root", "url"]
GONE_STATUS = (404, 410)
# A snapshot that loses this share of its pages to transient failures would blank the table.
MAX_FAILED_PAGE_RATIO = 0.25
MIN_PAGES_FOR_FAILURE_RATIO = 20


@dataclass
class _UrlRow:
    sitemap_root: str
    url: str
    loc: str
    lastmod: Optional[datetime]
    changefreq: Optional[str]
    priority: Optional[float]
    source_sitemap: str
    images: Optional[list]
    news: Optional[dict]
    videos: Optional[list]
    alternates: Optional[list]


@dataclass
class _Catalog:
    """One run's URLs, sorted by URL. ``keys`` mirrors ``rows`` for bisect."""

    rows: list = field(default_factory=list)
    keys: list = field(default_factory=list)
    pages_processed: int = 0
    pages_failed: int = 0


def _is_transient(reason: Optional[str]) -> bool:
    """A failure that a later run may not see: network error, throttling or a server error."""
    if reason == "fetch_error":
        return True
    if reason and reason.startswith("http_"):
        status = reason[len("http_"):]
        return status == "429" or (status.isdigit() and int(status) >= 500)
    return False


def _slice(catalog: _Catalog, start_offset: Optional[dict], size: int) -> list:
    first = 0
    if start_offset:
        after = start_offset.get("url")
        if not after:
            raise ValueError(f"Invalid sitemap offset: {start_offset!r}")
        first = bisect.bisect_right(catalog.keys, after)
    return catalog.rows[first:first + size]


class SitemapLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation that reads a site's sitemaps and pages."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self._settings: ConnectionSettings = parse_connection_settings(options)
        self._http: Optional[SitemapHttp] = None
        self._catalogs: dict = {}

    # The connector may be pickled to executors. Drop live HTTP sessions and the
    # run's URL list; both are rebuilt lazily on the receiving side.
    def __getstate__(self):
        state = self.__dict__.copy()
        state["_http"] = None
        state["_catalogs"] = {}
        return state

    @property
    def _client(self) -> SitemapHttp:
        if self._http is None:
            self._http = SitemapHttp(self._settings)
        return self._http

    # ------------------------------------------------------------------ metadata

    def list_tables(self) -> list[str]:
        return list(TABLES)

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        self._validate_table(table_name)
        return URLS_SCHEMA if table_name == "urls" else PAGES_SCHEMA

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        self._validate_table(table_name)
        return {
            "primary_keys": list(PRIMARY_KEYS),
            "cursor_field": None,
            "ingestion_type": "snapshot",
        }

    def batch_read_follows_offsets(self, table_name: str, table_options: dict[str, str]) -> bool:
        # A snapshot batch read pages through the run's URL list; without this it reads one batch.
        self._validate_table(table_name)
        return True

    def _validate_table(self, table_name: str) -> None:
        if table_name not in TABLES:
            raise ValueError(
                f"Table '{table_name}' is not supported. Supported tables: {list(TABLES)}"
            )

    # ------------------------------------------------------------------ reads

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        self._validate_table(table_name)
        start = start_offset or None
        default_batch = DEFAULT_URLS_BATCH if table_name == "urls" else DEFAULT_PAGES_BATCH
        opts = parse_site_options(table_options, default_batch)
        self._check_credential_scope(opts)
        catalog = self._catalog(table_name, opts, start)
        batch = _slice(catalog, start, opts.max_records_per_batch)
        if not batch:
            return iter([]), start or {}
        if table_name == "urls":
            records = [self._url_record(row) for row in batch]
        else:
            records = self._page_records(batch, opts, catalog)
        return iter(records), {"url": batch[-1].url}

    def _check_credential_scope(self, opts: SiteOptions) -> None:
        if self._settings.secrets_configured and opts.root_host != self._settings.base_host:
            raise ValueError(
                f"The sitemap host {opts.root_host!r} is not the connection's base_url host "
                f"{self._settings.base_host!r}. Credentials and extra_headers are sent only to "
                "base_url's host, so point the table at that host."
            )

    def _catalog(self, table_name: str, opts: SiteOptions, start: Optional[dict]) -> _Catalog:
        """The run's URL list. A read with no offset starts a new run and rebuilds it."""
        key = (table_name, opts.cache_key)
        if start is None:
            self._catalogs[key] = self._build_catalog(opts)
        elif key not in self._catalogs:
            # Rebuilding here could list the site differently from the batches already read,
            # and the keyset would then skip rows. Fail the run instead.
            raise RuntimeError(
                f"The URL list for table '{table_name}' was lost mid-run; the read cannot resume "
                "consistently. Rerun the pipeline."
            )
        return self._catalogs[key]

    def _build_catalog(self, opts: SiteOptions) -> _Catalog:
        rows = sorted(self._enumerate(opts).values(), key=lambda row: row.url)
        return _Catalog(rows=rows, keys=[row.url for row in rows])

    # ------------------------------------------------------------------ enumeration

    def _discover_roots(self, opts: SiteOptions) -> list:
        if opts.sitemap_url:
            return [urldefrag(opts.sitemap_url)[0]]
        try:
            hints = [clean_http_url(h) for h in self._client.sitemap_hints(opts.site_url)]
        except FetchError:
            if self._settings.respect_robots_txt:
                raise
            # robots.txt only supplies sitemap hints; with robots handling off, use /sitemap.xml.
            hints = []
        roots = [h for h in hints if h] or [f"{origin_of(opts.site_url)}/sitemap.xml"]
        return list(dict.fromkeys(roots))

    def _enumerate(self, opts: SiteOptions) -> dict:
        """Walk the sitemap indexes breadth-first; collect the URLs that pass the table's filters.

        Raises when a sitemap cannot be read (other than 404/410 or a blocked address), so
        a partial listing never reaches the snapshot.
        """
        queue = deque((root, 0) for root in self._discover_roots(opts))
        seen_sitemaps: set = set()
        collected: dict = {}
        fetched = 0
        leaf_readable = 0

        while queue and not (opts.max_urls and len(collected) >= opts.max_urls):
            sitemap_url, depth = queue.popleft()
            if sitemap_url in seen_sitemaps:
                continue
            seen_sitemaps.add(sitemap_url)
            if depth > MAX_INDEX_DEPTH:
                raise ValueError(
                    f"sitemap index nested deeper than {MAX_INDEX_DEPTH} levels at {sitemap_url}"
                )
            if opts.same_host_only and netloc_of(sitemap_url) != opts.root_host:
                logger.warning("skipping sitemap on another host: %s", sitemap_url)
                continue
            if fetched >= MAX_SITEMAP_FILES:
                raise ValueError(
                    f"the site has more than {MAX_SITEMAP_FILES} sitemap files; "
                    "narrow it with max_urls"
                )
            fetched += 1

            document = self._load_sitemap(sitemap_url)
            if document is None:
                continue

            if document.kind == "index":
                for entry in document.index_entries:
                    child = clean_http_url(entry.loc)
                    if child is None:
                        logger.warning("skipping sitemap entry that is not an http(s) URL: %s",
                                       entry.loc)
                    else:
                        queue.append((child, depth + 1))
                continue
            leaf_readable += 1

            for entry in document.url_entries:
                url = clean_http_url(entry.loc)
                if url is None:
                    continue
                if opts.same_host_only and netloc_of(url) != opts.root_host:
                    continue
                if not self._matches(url, opts) or url in collected:
                    continue
                collected[url] = _UrlRow(
                    sitemap_root=opts.sitemap_root,
                    url=url,
                    loc=entry.loc,
                    lastmod=entry.lastmod,
                    changefreq=entry.changefreq,
                    priority=entry.priority,
                    source_sitemap=sitemap_url,
                    images=entry.images or None,
                    news=entry.news,
                    videos=entry.videos or None,
                    alternates=entry.alternates or None,
                )
                if opts.max_urls and len(collected) >= opts.max_urls:
                    break

        if leaf_readable == 0:
            # An index whose children are all gone would otherwise produce an empty snapshot.
            raise FetchError(
                f"no readable sitemap for {opts.sitemap_root}; refusing to write an empty snapshot"
            )
        logger.info("sitemap enumeration: %d URLs from %d sitemap files",
                    len(collected), leaf_readable)
        return collected

    def _load_sitemap(self, url: str) -> Optional[SitemapDocument]:
        """One sitemap file. None when the file is gone (404/410) or its address is blocked."""
        try:
            body = self._client.get_sitemap_bytes(url)
        except FetchError as e:
            if e.status in GONE_STATUS:
                logger.warning(
                    "sitemap %s returned HTTP %d; its URLs are not in this run", url, e.status
                )
                return None
            raise
        return parse_sitemap(body)

    @staticmethod
    def _matches(url: str, opts: SiteOptions) -> bool:
        if opts.include_patterns and not any(p.search(url) for p in opts.include_patterns):
            return False
        return not any(p.search(url) for p in opts.exclude_patterns)

    @staticmethod
    def _url_record(row: _UrlRow) -> dict:
        return {
            "sitemap_root": row.sitemap_root,
            "url": row.url,
            "loc": row.loc,
            "lastmod": format_timestamp(row.lastmod) if row.lastmod else None,
            "changefreq": row.changefreq,
            "priority": row.priority,
            "source_sitemap": row.source_sitemap,
            "images": row.images,
            "news": row.news,
            "videos": row.videos,
            "alternates": row.alternates,
        }

    # ------------------------------------------------------------------ pages

    def _page_records(self, batch: list, opts: SiteOptions, catalog: _Catalog) -> list:
        records = []
        reasons: Counter = Counter()
        for row in batch:
            record = self._fetch_page(row, opts)
            if record is None:
                reasons["robots_disallowed"] += 1
                continue
            records.append(record)
            reason = record["skipped_reason"]
            if reason:
                reasons[reason] += 1
            catalog.pages_processed += 1
            if _is_transient(reason):
                catalog.pages_failed += 1
        logger.info("sitemap pages: %d URLs, %d records, not fetched: %s",
                    len(batch), len(records), dict(reasons))
        if (catalog.pages_processed >= MIN_PAGES_FOR_FAILURE_RATIO
                and catalog.pages_failed > MAX_FAILED_PAGE_RATIO * catalog.pages_processed):
            raise FetchError(
                f"{catalog.pages_failed} of {catalog.pages_processed} pages failed transiently "
                "in this run; refusing to write a snapshot that would replace good content "
                "with failures. "
                "Retry later."
            )
        return records

    def _fetch_page(self, row: _UrlRow, opts: SiteOptions) -> Optional[dict]:
        """Fetch one page. None when robots.txt disallows it (the page is left out of the snapshot).

        Every other failure returns a record with ``skipped_reason`` set, so the row stays in the
        snapshot and is retried by the next run.
        """
        fetched_at = format_timestamp(datetime.now(timezone.utc))
        if self._settings.respect_robots_txt:
            # Outside the per-page handling: an unavailable robots.txt fails the run, not each page.
            try:
                self._client.robots_for(row.url)
            except BlockedUrlError as e:
                logger.warning("not fetching page %s: %s", row.url, e)
                return self._failed_page(row, fetched_at, "blocked_url")
        try:
            result = self._client.get(
                row.url,
                max_bytes=opts.max_page_bytes,
                with_secrets=True,
                same_host=opts.root_host if opts.same_host_only else None,
                allow=self._client.allowed,
            )
        except RobotsDisallowedError:
            logger.debug("robots.txt disallows %s; left out", row.url)
            return None
        except BlockedUrlError as e:
            logger.warning("not fetching page %s: %s", row.url, e)
            return self._failed_page(row, fetched_at, "blocked_url")
        except FetchError as e:
            logger.warning("page %s not fetched: %s", row.url, e)
            return self._failed_page(row, fetched_at, "fetch_error")

        base = self._page_base(row, result.url, result.status, fetched_at)
        if opts.same_host_only and netloc_of(result.url) != opts.root_host:
            base["skipped_reason"] = "redirected_off_host"
            return base
        if not 200 <= result.status < 300:
            base["skipped_reason"] = f"http_{result.status}"
            return base
        return self._finish_success(base, result)

    @staticmethod
    def _failed_page(row: _UrlRow, fetched_at: str, reason: str) -> dict:
        base = SitemapLakeflowConnect._page_base(row, row.url, None, fetched_at)
        base["skipped_reason"] = reason
        return base

    @staticmethod
    def _page_base(row: _UrlRow, final_url: str, status: Optional[int], fetched_at: str) -> dict:
        return {
            "sitemap_root": row.sitemap_root,
            "url": row.url,
            "final_url": final_url,
            "http_status": status,
            "content_type": None,
            "title": None,
            "meta_description": None,
            "canonical_url": None,
            "lang": None,
            "headings": None,
            "text": None,
            "links": None,
            "content_sha256": None,
            "content_length": None,
            "last_modified": None,
            "etag": None,
            "fetched_at": fetched_at,
            "sitemap_lastmod": format_timestamp(row.lastmod) if row.lastmod else None,
            "skipped_reason": None,
        }

    @staticmethod
    def _finish_success(base: dict, result) -> dict:
        content_type = (result.content_type or "").split(";", 1)[0].strip().lower()
        base["content_type"] = result.content_type
        base["etag"] = result.etag
        last_modified = parse_http_date(result.last_modified)
        base["last_modified"] = format_timestamp(last_modified) if last_modified else None

        if result.too_large:
            base["skipped_reason"] = "too_large"
            return base
        if content_type not in HTML_TYPES:
            base["skipped_reason"] = "non_html"
            return base

        html_text = decode_html(result.body, result.content_type)
        base.update(extract_page(html_text, result.url))
        base["content_sha256"] = hashlib.sha256(result.body).hexdigest()
        base["content_length"] = len(result.body)
        return base
