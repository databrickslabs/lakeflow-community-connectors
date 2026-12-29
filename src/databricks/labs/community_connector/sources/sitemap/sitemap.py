"""Sitemap connector: lists a website's URLs from its sitemaps and fetches the pages.

Tables
------
``urls``   snapshot of the URLs listed in the sitemaps (PK sitemap_root + url).
``pages``  snapshot of the fetched pages: HTML metadata, visible text, links
           (PK sitemap_root + url).

Snapshot model
--------------
Each run reads the complete sitemap listing, and ``pages`` fetches every listed URL. A
snapshot apply deletes the rows a read does not return and replaces the stored values of
the rows it does return, so the connector must never write a read that is incomplete or
blanked by a transient or ambiguous condition. Those conditions fail the run:

- a sitemap that cannot be read, including a 404/410 on a sitemap an index or robots.txt
  lists (unless ``skip_missing_child_sitemaps``);
- a page that fails transiently or is refused (5xx, 429, 408, network error, 401/403/407,
  a redirect off the host, a blocked address), above ``max_failed_page_ratio``;
- robots.txt that cannot be read (anything but 200, 404 or 410);
- an empty listing or a ``pages`` run that robots.txt disallows entirely, unless
  ``allow_empty_snapshot``.

Permanent page conditions are kept as rows with ``skipped_reason`` set: 404/410, other
non-2xx responses, non-HTML bodies and bodies over ``max_page_bytes``. Most of a run's pages
answering with a permanent HTTP error fails the run, as a broken deploy would. A page that
robots.txt disallows is left out. The connector keeps no state between runs, so it cannot
tell that a listing has shrunk; a shrink is not guarded.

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
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Iterator, Optional
from urllib.parse import urldefrag, urljoin

from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.sitemap._http import (
    ACCESS_OR_THROTTLE_STATUS,
    GZIP_MAGIC,
    BlockedUrlError,
    FetchError,
    OversizedBodyError,
    RobotsDisallowedError,
    SitemapHttp,
    gunzip_capped,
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
# Page outcomes that say nothing about the page's content, so a run must not write them
# over stored content: the fetch failed, or the page was refused in a way that may pass later.
FAILURE_REASONS = frozenset({
    "fetch_error", "blocked_url", "redirected_off_host", "redirected_robots_disallowed",
})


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
    """One run's URLs, sorted by URL. ``keys`` mirrors ``rows`` for bisect.

    ``attempted`` is the number of URLs a page read tries to fetch (the listing less the
    robots-disallowed ones). It is the denominator of the failure ratio, so the ratio is
    judged over the whole run and not over the batches read so far.
    """

    rows: list = field(default_factory=list)
    keys: list = field(default_factory=list)
    attempted: int = 0
    pages_failed: int = 0
    pages_unfetched: int = 0
    failure_reasons: Counter = field(default_factory=Counter)
    first_failures: list = field(default_factory=list)


def _note_failure(catalog: _Catalog, record: dict) -> None:
    """Keep the run-wide reasons, so a failure message says what to look at."""
    reason = record.get("skipped_reason") or "unknown"
    catalog.failure_reasons[reason] += 1
    if len(catalog.first_failures) < 5:
        catalog.first_failures.append(f"{record['url']} ({reason})")


def _failure_detail(catalog: _Catalog) -> str:
    return (f" Reasons so far: {dict(catalog.failure_reasons)}. "
            f"First: {', '.join(catalog.first_failures)}.")


def _is_unfetched(record: dict) -> bool:
    """A page that answered with a permanent non-2xx status (404, 410 and similar)."""
    reason = record["skipped_reason"]
    return reason is not None and reason.startswith("http_") and not _is_failure(record)


def _resolve_hint(robots_url: str, hint: str) -> Optional[str]:
    """A robots.txt Sitemap line as an absolute http(s) URL, or None when it is not one."""
    try:
        return clean_http_url(urljoin(robots_url, hint))
    except ValueError:
        return None


def _is_failure(record: dict) -> bool:
    """True when a page failed in a way that must not replace its stored content."""
    reason = record["skipped_reason"]
    if reason is None:
        return False
    if reason in FAILURE_REASONS:
        return True
    status = record["http_status"]
    return status is not None and (status >= 500 or status in ACCESS_OR_THROTTLE_STATUS)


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
            self._catalogs[key] = self._build_catalog(table_name, opts)
        elif key not in self._catalogs:
            # Rebuilding here could list the site differently from the batches already read,
            # and the keyset would then skip rows. Fail the run instead.
            raise RuntimeError(
                f"The URL list for table '{table_name}' was lost mid-run; the read cannot resume "
                "consistently. Rerun the pipeline."
            )
        return self._catalogs[key]

    def _build_catalog(self, table_name: str, opts: SiteOptions) -> _Catalog:
        """The run's URLs, sorted by URL and cut to ``max_urls``.

        Sorting before the cut keeps the same URLs whatever order the sitemaps list them in.
        Refuses an empty snapshot before any row is read, unless the table allows one.
        """
        rows = sorted(self._enumerate(opts).values(), key=lambda row: row.url)
        if opts.max_urls:
            rows = rows[:opts.max_urls]
        attempted = len(rows)
        if table_name == "pages":
            disallowed = sum(1 for row in rows if self._robots_disallows(row.url))
            if disallowed:
                logger.warning("robots.txt disallows %d of %d listed URLs; they are left out "
                               "of pages", disallowed, len(rows))
            attempted -= disallowed
        if not opts.allow_empty_snapshot:
            if not rows:
                raise FetchError(
                    f"the sitemaps for {opts.sitemap_root} list no URL that this table reads "
                    "(an empty sitemap, or include and exclude patterns that match nothing); "
                    "refusing to write an empty snapshot, which would delete every row. Set "
                    "allow_empty_snapshot=true to write an empty table."
                )
            if attempted == 0:
                raise FetchError(
                    f"robots.txt disallows every one of the {len(rows)} listed URLs, so pages "
                    "would be empty; refusing to write an empty snapshot, which would delete "
                    "every row. Set allow_empty_snapshot=true to write an empty table."
                )
        return _Catalog(rows=rows, keys=[row.url for row in rows], attempted=attempted)

    # ------------------------------------------------------------------ enumeration

    def _discover_roots(self, opts: SiteOptions) -> list:
        """(sitemap URL, listed) pairs. Listed means an index or robots.txt names the sitemap.

        An unreadable robots.txt raises even when robots rules are not enforced, because its
        Sitemap lines are the shard list; it never falls back to a guessed /sitemap.xml.
        """
        if opts.sitemap_url:
            return [(urldefrag(opts.sitemap_url)[0], False)]
        robots_url = f"{origin_of(opts.site_url)}/robots.txt"
        listed = []
        for hint in self._client.sitemap_hints(opts.site_url):
            sitemap = _resolve_hint(robots_url, hint)
            if sitemap is None:
                # Dropping a listed shard would delete its URLs, so the run fails instead.
                raise FetchError(
                    f"robots.txt for {opts.site_url} names a sitemap that is not an http(s) URL "
                    f"({hint!r}); failing the run rather than skip a listed sitemap."
                )
            listed.append((sitemap, True))
        return listed or [(f"{origin_of(opts.site_url)}/sitemap.xml", False)]

    def _robots_disallows(self, url: str) -> bool:
        """Whether robots.txt disallows ``url``. An address that is refused is not counted as
        disallowed: its page fails with ``blocked_url`` when it is fetched."""
        try:
            return not self._client.allowed(url)
        except BlockedUrlError:
            return False

    def _enumerate(self, opts: SiteOptions) -> dict:
        """Walk the sitemap indexes breadth-first; collect the URLs that pass the table's filters.

        Raises when a sitemap cannot be read. A 404/410 is the one exception, and only for a
        sitemap that is not listed by an index or robots.txt, or with
        ``skip_missing_child_sitemaps``. When one URL is listed twice, the row kept is the
        one from the sitemap whose URL sorts first, so the result does not depend on order.
        """
        queue = deque((url, 0, listed) for url, listed in self._discover_roots(opts))
        seen_sitemaps: set = set()
        collected: dict = {}
        off_host: list = []
        fetched = 0
        leaf_readable = 0
        skipped_listed = 0

        while queue:
            sitemap_url, depth, listed = queue.popleft()
            if sitemap_url in seen_sitemaps:
                continue
            seen_sitemaps.add(sitemap_url)
            if depth > MAX_INDEX_DEPTH:
                raise ValueError(
                    f"sitemap index nested deeper than {MAX_INDEX_DEPTH} levels at {sitemap_url}"
                )
            if opts.same_host_only and netloc_of(sitemap_url) != opts.root_host:
                logger.warning("skipping sitemap on another host: %s", sitemap_url)
                off_host.append(sitemap_url)
                continue
            if fetched >= MAX_SITEMAP_FILES:
                raise ValueError(
                    f"the site has more than {MAX_SITEMAP_FILES} sitemap files; "
                    "narrow it with include_patterns"
                )
            fetched += 1

            document = self._load_sitemap(sitemap_url, listed, opts)
            if document is None:
                if listed:
                    skipped_listed += 1
                continue

            if document.kind == "index":
                for entry in document.index_entries:
                    child = _resolve_hint(sitemap_url, entry.loc)
                    if child is None:
                        # Dropping a listed shard would delete its URLs, so the run fails instead.
                        raise FetchError(
                            f"sitemap index {sitemap_url} lists a child that is not an http(s) "
                            f"URL ({entry.loc!r}); failing the run rather than skip a listed sitemap."
                        )
                    queue.append((child, depth + 1, True))
                continue
            if listed and not document.url_entries and not opts.allow_empty_snapshot:
                # Same failure as a 404 shard: its rows would be deleted with no error.
                raise FetchError(
                    f"sitemap {sitemap_url} is listed by an index or robots.txt but has no URLs; "
                    "failing the run rather than delete its rows. Set allow_empty_snapshot=true "
                    "if the sitemap is meant to be empty."
                )
            leaf_readable += 1
            self._collect(document, sitemap_url, opts, collected)

        if skipped_listed:
            logger.warning("%d sitemap(s) listed by an index or robots.txt returned 404/410 and "
                           "were treated as removed (skip_missing_child_sitemaps)", skipped_listed)
        if leaf_readable == 0:
            detail = ""
            if off_host:
                detail = (
                    f" The only sitemaps named are on other hosts ({', '.join(off_host[:3])}); "
                    "set same_host_only=false, or name the sitemap with sitemap_url."
                )
            raise FetchError(
                f"no readable sitemap for {opts.sitemap_root}; refusing to write an empty "
                "snapshot. allow_empty_snapshot does not apply here: the root sitemap, or every "
                f"sitemap it lists, could not be read.{detail}"
            )
        logger.info("sitemap enumeration: %d URLs from %d sitemap files",
                    len(collected), leaf_readable)
        return collected

    def _collect(self, document: SitemapDocument, sitemap_url: str, opts: SiteOptions,
                 collected: dict) -> None:
        """Add the URLs of one urlset that pass the table's filters to ``collected``."""
        for entry in document.url_entries:
            url = clean_http_url(entry.loc)
            if url is None:
                continue
            if opts.same_host_only and netloc_of(url) != opts.root_host:
                continue
            if not self._matches(url, opts):
                continue
            row = _UrlRow(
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
            existing = collected.get(url)
            if existing is None or (row.source_sitemap, row.loc) < (
                existing.source_sitemap, existing.loc
            ):
                collected[url] = row

    def _load_sitemap(self, url: str, listed: bool, opts: SiteOptions) -> Optional[SitemapDocument]:
        """One sitemap file. None when a 404/410 is allowed to drop it from the run.

        A blocked address or any other failure raises, so the run cannot drop the URLs of a
        sitemap it could not read.
        """
        try:
            body = self._client.get_sitemap_bytes(url)
        except FetchError as e:
            if e.status not in GONE_STATUS:
                raise
            if not listed:
                return None  # The only root is gone; the caller reports "no readable sitemap".
            if not opts.skip_missing_child_sitemaps:
                raise FetchError(
                    f"sitemap {url} returned HTTP {e.status}, but an index or robots.txt lists it. "
                    "Failing the run rather than deleting its URLs. Set "
                    "skip_missing_child_sitemaps=true to treat it as removed.",
                    status=e.status,
                ) from e
            logger.warning("sitemap %s returned HTTP %d; treating it as removed", url, e.status)
            return None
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
            if record["skipped_reason"]:
                reasons[record["skipped_reason"]] += 1
            if _is_failure(record):
                catalog.pages_failed += 1
                _note_failure(catalog, record)
            elif _is_unfetched(record):
                catalog.pages_unfetched += 1
                _note_failure(catalog, record)
        logger.info("sitemap pages: %d URLs, %d records, not fetched: %s",
                    len(batch), len(records), dict(reasons))
        if catalog.pages_unfetched > opts.max_unfetched_page_ratio * catalog.attempted:
            raise FetchError(
                f"{catalog.pages_unfetched} of {catalog.attempted} pages answered with a permanent "
                "HTTP error (404, 410 or another non-2xx status). That is the pattern of a broken "
                "deploy, so the run fails rather than write rows that blank the stored content. "
                "Retry later, or raise max_unfetched_page_ratio if the site really removed them."
                + _failure_detail(catalog)
            )
        if catalog.pages_failed > opts.max_failed_page_ratio * catalog.attempted:
            raise FetchError(
                f"{catalog.pages_failed} of {catalog.attempted} pages failed transiently or were "
                "refused (network or server errors, 401/403/407/408/425/429, a redirect off the "
                "host, or a blocked address). The run fails rather than write rows that blank "
                "their stored content. Retry later, or raise max_failed_page_ratio to accept some "
                "failed pages." + _failure_detail(catalog)
            )
        return records

    def _fetch_page(self, row: _UrlRow, opts: SiteOptions) -> Optional[dict]:
        """Fetch one page. None when robots.txt disallows it (the page is left out of the snapshot).

        A permanent outcome (404/410, another non-2xx status, non-HTML, too large) returns a
        record with ``skipped_reason`` set. A transient or refused outcome also returns a
        record, so the caller can count it against ``max_failed_page_ratio``.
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
            if self._robots_disallows(row.url):
                logger.debug("robots.txt disallows %s; left out", row.url)
                return None
            # Only a redirect hop is disallowed. The site moved the page somewhere robots.txt
            # forbids, often a login page, so the row must not be deleted without a failure.
            logger.warning("redirect from %s leads to a URL robots.txt disallows", row.url)
            return self._failed_page(row, fetched_at, "redirected_robots_disallowed")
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
        if not result.too_large and result.body[:2] == GZIP_MAGIC:
            # Some servers send gzip without Content-Encoding; undecoded, the text is garbage.
            try:
                result = replace(result, body=gunzip_capped(result.body, opts.max_page_bytes))
            except OversizedBodyError:
                result = replace(result, body=b"", too_large=True)
            except FetchError as e:
                logger.warning("page %s is not valid gzip: %s", row.url, e)
                return self._failed_page(row, fetched_at, "fetch_error")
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
