"""Stdlib parsing for sitemap XML, W3C datetimes and HTML pages."""

import codecs
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from typing import Optional
from urllib.parse import urldefrag, urljoin, urlsplit

from databricks.labs.community_connector.sources.sitemap._options import HTTP_SCHEMES

MAX_LINKS_PER_PAGE = 1000
_XHTML_NS = "{http://www.w3.org/1999/xhtml}"
_VALID_CHANGEFREQ = {"always", "hourly", "daily", "weekly", "monthly", "yearly", "never"}
_DOCTYPE_OR_ENTITY = re.compile(rb"<!\s*(DOCTYPE|ENTITY)", re.IGNORECASE)
_W3C_RE = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})"
    r"(?:[Tt ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?)?"
    r"\s*(Z|z|[+-]\d{2}:?\d{2})?$"
)


class SitemapParseError(ValueError):
    """Raised for XML that is malformed, unsafe or not a sitemap."""


@dataclass
class IndexEntry:
    loc: str
    lastmod: Optional[datetime]


@dataclass
class UrlEntry:
    loc: str
    lastmod: Optional[datetime] = None
    changefreq: Optional[str] = None
    priority: Optional[float] = None
    images: list = field(default_factory=list)
    news: Optional[dict] = None
    videos: list = field(default_factory=list)
    alternates: list = field(default_factory=list)


@dataclass
class SitemapDocument:
    kind: str  # "index" or "urlset"
    index_entries: list
    url_entries: list


def parse_w3c_datetime(text: Optional[str]) -> Optional[datetime]:
    """Parse a W3C datetime (sitemap lastmod form) into an aware UTC datetime.

    Naive values are taken as UTC. Returns None when the value is absent or
    not a recognised W3C datetime, so one bad date does not fail a sitemap.
    """
    if not text:
        return None
    match = _W3C_RE.match(text.strip())
    if not match:
        return None
    year, month, day, hour, minute, second, fraction, tz = match.groups()
    micro = int((fraction or "0")[:6].ljust(6, "0"))
    try:
        tzinfo = timezone.utc
        if tz and tz not in ("Z", "z"):
            sign = 1 if tz[0] == "+" else -1
            digits = tz[1:].replace(":", "")
            offset_minutes = int(digits[:2]) * 60 + int(digits[2:])
            tzinfo = timezone(sign * timedelta(minutes=offset_minutes))
        value = datetime(
            int(year), int(month), int(day),
            int(hour or 0), int(minute or 0), int(second or 0), micro,
            tzinfo=tzinfo,
        )
        return value.astimezone(timezone.utc)
    except (ValueError, OverflowError):
        # Out-of-range fields or an extreme offset make this value unusable, not the sitemap.
        return None


def format_timestamp(value: datetime) -> str:
    """UTC ISO-8601 with microseconds and a Z suffix; sortable and round-trippable."""
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def parse_xml(body: bytes) -> ET.Element:
    # Sitemaps never need a DTD. Refusing DOCTYPE and ENTITY declarations
    # blocks XXE and billion-laughs entity expansion before expat sees them.
    # Dropping NUL bytes lets UTF-16 and UTF-32 declarations match the ASCII pattern too.
    if _DOCTYPE_OR_ENTITY.search(body.replace(b"\x00", b"")):
        raise SitemapParseError(
            "sitemap contains a DOCTYPE or ENTITY declaration; refusing to parse"
        )
    try:
        return ET.fromstring(body)  # pylint: disable=s314
    except ET.ParseError as e:
        raise SitemapParseError(f"sitemap is not well-formed XML: {e}") from e


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _children(element: ET.Element, name: str) -> list:
    return [child for child in element if _local(child.tag) == name]


def _child_text(element: ET.Element, name: str) -> Optional[str]:
    for child in element:
        if _local(child.tag) == name and child.text and child.text.strip():
            return child.text.strip()
    return None


def _to_float(text: Optional[str]) -> Optional[float]:
    if text is None:
        return None
    try:
        value = float(text)
    except ValueError:
        return None
    return value if 0.0 <= value <= 1.0 else None


_LONG_MAX = 2**63 - 1


def _to_int(text: Optional[str]) -> Optional[int]:
    if text is None or not text.isdecimal():
        return None
    try:
        value = int(text)
    except ValueError:
        return None
    return value if value <= _LONG_MAX else None


def _parse_url_entry(url: ET.Element) -> Optional[UrlEntry]:
    loc = _child_text(url, "loc")
    if not loc:
        return None
    entry = UrlEntry(
        loc=loc,
        lastmod=parse_w3c_datetime(_child_text(url, "lastmod")),
        changefreq=(_child_text(url, "changefreq") or "").lower() or None,
        priority=_to_float(_child_text(url, "priority")),
    )
    if entry.changefreq not in _VALID_CHANGEFREQ:
        entry.changefreq = None

    for image in _children(url, "image"):
        image_loc = _child_text(image, "loc")
        if image_loc:
            entry.images.append({
                "loc": image_loc,
                "caption": _child_text(image, "caption"),
                "title": _child_text(image, "title"),
            })

    news_items = _children(url, "news")
    if news_items:
        news = news_items[0]
        publication = _children(news, "publication")
        name = _child_text(publication[0], "name") if publication else None
        language = _child_text(publication[0], "language") if publication else None
        published = parse_w3c_datetime(_child_text(news, "publication_date"))
        entry.news = {
            "publication_name": name,
            "publication_language": language,
            "title": _child_text(news, "title"),
            "publication_date": format_timestamp(published) if published else None,
        }

    for video in _children(url, "video"):
        published = parse_w3c_datetime(_child_text(video, "publication_date"))
        entry.videos.append({
            "thumbnail_loc": _child_text(video, "thumbnail_loc"),
            "title": _child_text(video, "title"),
            "description": _child_text(video, "description"),
            "content_loc": _child_text(video, "content_loc"),
            "player_loc": _child_text(video, "player_loc"),
            "duration": _to_int(_child_text(video, "duration")),
            "publication_date": format_timestamp(published) if published else None,
        })

    for link in url:
        if link.tag != _XHTML_NS + "link":
            continue
        if (link.get("rel") or "").lower() == "alternate" and link.get("href"):
            entry.alternates.append({"href": link.get("href"), "hreflang": link.get("hreflang")})

    return entry


def parse_sitemap(body: bytes) -> SitemapDocument:
    """Parse a urlset or sitemapindex document (plain XML, already decompressed)."""
    root = parse_xml(body)
    kind = _local(root.tag)
    if kind == "sitemapindex":
        entries = []
        for sitemap in _children(root, "sitemap"):
            loc = _child_text(sitemap, "loc")
            if loc:
                lastmod = parse_w3c_datetime(_child_text(sitemap, "lastmod"))
                entries.append(IndexEntry(loc=loc, lastmod=lastmod))
        return SitemapDocument(kind="index", index_entries=entries, url_entries=[])
    if kind == "urlset":
        urls = [e for e in (_parse_url_entry(u) for u in _children(root, "url")) if e is not None]
        return SitemapDocument(kind="urlset", index_entries=[], url_entries=urls)
    raise SitemapParseError(f"root element <{kind}> is neither <urlset> nor <sitemapindex>")


_CHARSET_HEADER = re.compile(r"charset=[\"']?([\w.:-]+)", re.IGNORECASE)
_CHARSET_META = re.compile(rb"<meta[^>]+charset=[\"']?([\w.:-]+)", re.IGNORECASE)


def decode_html(body: bytes, content_type: Optional[str]) -> str:
    """Decode with the charset from the Content-Type header, then <meta charset>, then UTF-8.

    A byte-order mark is authoritative and wins over a header that names another charset.
    """
    if body.startswith(codecs.BOM_UTF8):
        return body.decode("utf-8-sig", errors="replace")
    if body.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)):
        return body.decode("utf-16", errors="replace")
    candidates = []
    if content_type:
        header_match = _CHARSET_HEADER.search(content_type)
        if header_match:
            candidates.append(header_match.group(1))
    meta_match = _CHARSET_META.search(body[:4096])
    if meta_match:
        candidates.append(meta_match.group(1).decode("ascii", "ignore"))
    candidates.append("utf-8")
    for charset in candidates:
        try:
            return body.decode(charset, errors="replace")
        except (LookupError, UnicodeError):
            continue
    return body.decode("utf-8", errors="replace")


_HEADING_TAGS = {"h1", "h2", "h3", "h4", "h5", "h6"}
_SKIP_TAGS = {"script", "style", "noscript", "template", "svg", "head"}
_BLOCK_TAGS = {
    "p", "div", "br", "li", "tr", "section", "article", "header", "footer", "nav", "main",
    "h1", "h2", "h3", "h4", "h5", "h6",
}


class _PageExtractor(HTMLParser):
    """Collects the fields the pages table needs in one pass over the document."""

    def __init__(self, base_url: str):
        super().__init__(convert_charrefs=True)
        self._base_url = base_url
        self.title: Optional[str] = None
        self.meta_description: Optional[str] = None
        self.canonical_url: Optional[str] = None
        self.lang: Optional[str] = None
        self.headings: list = []
        self.links: list = []
        self._text: list = []
        self._title_parts: list = []
        self._heading_parts: Optional[list] = None
        self._skip_depth = 0
        self._in_title = False
        self._seen_links: set = set()

    def handle_starttag(self, tag, attrs):
        attributes = {k: (v or "") for k, v in attrs}
        if tag == "html" and not self.lang and attributes.get("lang"):
            self.lang = attributes["lang"].strip() or None
        if tag == "body":
            # A missing </head> would otherwise leave the skip depth raised for the whole body.
            self._skip_depth = 0
        if tag == "title":
            self._in_title = True
        if tag == "meta":
            name = (attributes.get("name") or attributes.get("property") or "").lower()
            content = attributes.get("content", "").strip()
            if name in ("description", "og:description") and content and not self.meta_description:
                self.meta_description = content
        if tag == "link" and self.canonical_url is None:
            rels = attributes.get("rel", "").lower().split()
            if "canonical" in rels and attributes.get("href"):
                try:
                    href = attributes["href"].strip()
                    self.canonical_url = urldefrag(urljoin(self._base_url, href))[0]
                except ValueError:
                    pass  # a malformed canonical link is not worth failing the page
        if tag == "a" and attributes.get("href"):
            self._add_link(attributes["href"])
        if tag in _HEADING_TAGS:
            self._heading_parts = []
        if tag in _SKIP_TAGS:
            self._skip_depth += 1
        if tag in _BLOCK_TAGS:
            self._text.append(" ")

    def handle_endtag(self, tag):
        if tag in _SKIP_TAGS and self._skip_depth:
            self._skip_depth -= 1
        if tag == "title":
            self._in_title = False
            if self.title is None:
                joined = _collapse("".join(self._title_parts))
                self.title = joined or None
        if tag in _HEADING_TAGS and self._heading_parts is not None:
            heading = _collapse("".join(self._heading_parts))
            if heading:
                self.headings.append(heading)
            self._heading_parts = None
        if tag in _BLOCK_TAGS:
            self._text.append(" ")

    def handle_data(self, data):
        if self._in_title:
            self._title_parts.append(data)
        if self._heading_parts is not None and self._skip_depth == 0:
            self._heading_parts.append(data)
        if self._skip_depth == 0 and not self._in_title:
            self._text.append(data)

    def _add_link(self, href: str) -> None:
        if len(self.links) >= MAX_LINKS_PER_PAGE:
            return
        try:
            absolute, _ = urldefrag(urljoin(self._base_url, href.strip()))
            scheme = urlsplit(absolute).scheme
        except ValueError:
            return  # malformed link: skip it, keep the page
        if scheme not in HTTP_SCHEMES:
            return
        if absolute not in self._seen_links:
            self._seen_links.add(absolute)
            self.links.append(absolute)

    @property
    def visible_text(self) -> str:
        return _collapse("".join(self._text))


def _collapse(text: str) -> str:
    return " ".join(text.split())


def extract_page(html_text: str, base_url: str) -> dict:
    """Extract the page fields. ``base_url`` resolves relative links and canonical URLs."""
    extractor = _PageExtractor(base_url)
    extractor.feed(html_text)
    extractor.close()
    return {
        "title": extractor.title,
        "meta_description": extractor.meta_description,
        "canonical_url": extractor.canonical_url,
        "lang": extractor.lang,
        "headings": extractor.headings,
        "text": extractor.visible_text,
        "links": extractor.links,
    }
