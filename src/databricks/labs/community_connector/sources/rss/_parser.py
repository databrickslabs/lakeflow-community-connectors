"""Parsing of RSS 2.0, RSS 1.0 (RDF) and Atom 1.0 feed documents.

Uses only the standard library. Output rows are plain dicts whose timestamps are
timezone-aware UTC ``datetime`` objects; the connector converts them to ISO strings.
"""

import codecs
import hashlib
import json
import logging
import re
import xml.etree.ElementTree as ET
import zlib
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Optional, Union
from urllib.parse import urljoin
from xml.parsers import expat
from xml.sax.saxutils import escape as xml_escape

logger = logging.getLogger(__name__)

RSS1_NS = "http://purl.org/rss/1.0/"
RDF_NS = "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
DC_NS = "http://purl.org/dc/elements/1.1/"
CONTENT_NS = "http://purl.org/rss/1.0/modules/content/"
MEDIA_NS = "http://search.yahoo.com/mrss/"
ATOM_NS = "http://www.w3.org/2005/Atom"
XML_NS = "http://www.w3.org/XML/1998/namespace"
XML_BASE = f"{{{XML_NS}}}base"
XML_LANG = f"{{{XML_NS}}}lang"

FEED_FORMAT_RSS2 = "rss2"
FEED_FORMAT_RSS1 = "rss1"
FEED_FORMAT_ATOM = "atom"

# UTF-32 marks come first: the UTF-32 LE mark starts with the UTF-16 LE mark.
_BYTE_ORDER_MARKS = (
    (codecs.BOM_UTF32_LE, "utf-32"),
    (codecs.BOM_UTF32_BE, "utf-32"),
    (codecs.BOM_UTF8, "utf-8-sig"),
    (codecs.BOM_UTF16_LE, "utf-16"),
    (codecs.BOM_UTF16_BE, "utf-16"),
)
_XML_DECLARATION_ENCODING = re.compile(
    rb"^\s*(?:\xef\xbb\xbf)?<\?xml[^>]*encoding\s*=", re.IGNORECASE
)
_PROLOG_ENCODING = re.compile(
    rb"^\s*<\?xml[^>]*encoding\s*=\s*[\"']([A-Za-z0-9._-]+)[\"']", re.IGNORECASE
)
# Encodings expat decodes itself. Any other declared encoding is decoded here first.
_EXPAT_ENCODINGS = frozenset({"utf-8", "utf-16", "ascii", "iso8859-1"})
_CHARSET_PARAM = re.compile(r"charset\s*=\s*\"?([^\";\s]+)", re.IGNORECASE)
_NUMERIC_OFFSET = re.compile(r"([+-]\d{2})(\d{2})$")
_ISO_FRACTION = re.compile(r"(\d{2}:\d{2}:\d{2})\.(\d+)")
_TRAILING_COMMENT = re.compile(r"\s*\([^()]*\)\s*$")
_TRAILING_ZONE = re.compile(r"\s+([A-Za-z]+)$")

# Zones that RFC 822 defines, which email.utils maps itself.
_RFC822_ZONES = frozenset(
    {"UT", "UTC", "GMT", "Z", "EST", "EDT", "CST", "CDT", "MST", "MDT", "PST", "PDT"}
)
# Abbreviations with one meaning in feeds, as minutes east of UTC. Abbreviations that
# name different zones in different countries (IST, BST, AST) are left out on purpose:
# a date carrying one of them is refused rather than guessed.
_ZONE_OFFSETS_MINUTES = {
    "WET": 0, "WEST": 60, "CET": 60, "CEST": 120, "WAT": 60, "EET": 120, "EEST": 180,
    "CAT": 120, "SAST": 120, "EAT": 180, "MSK": 180, "IDT": 180, "PKT": 300,
    "HKT": 480, "SGT": 480, "AWST": 480, "KST": 540, "JST": 540, "ACST": 570,
    "ACDT": 630, "AEST": 600, "AEDT": 660, "NZST": 720, "NZDT": 780,
    "HST": -600, "AKST": -540, "AKDT": -480, "ADT": -180,
}
_KNOWN_ZONES = _RFC822_ZONES | frozenset(_ZONE_OFFSETS_MINUTES)


@dataclass
class ParsedFeed:
    """Feed-level fields, the detected format, and one dict per item."""

    feed_format: str
    feed: dict[str, Any]
    items: list[dict[str, Any]] = field(default_factory=list)


def charset_from_content_type(content_type: Optional[str]) -> Optional[str]:
    """Return the ``charset`` parameter of a Content-Type header, if any."""
    if not content_type:
        return None
    match = _CHARSET_PARAM.search(content_type)
    return match.group(1) if match else None


def decode_document(
    raw: bytes, http_charset: Optional[str], max_bytes: int
) -> Union[bytes, str]:
    """Undo transport encodings so the XML parser sees the document's own text.

    * A body that is gzip-compressed without a Content-Encoding header is inflated,
      with the output capped at ``max_bytes`` to stop decompression bombs.
    * A byte order mark picks the encoding and beats the HTTP charset, which often
      labels a body the wrong way.
    * A prolog encoding that expat cannot decode itself (for example gb2312 or
      shift_jis) is decoded here.
    * Without a mark, when the XML prolog has no encoding and HTTP declares a charset,
      the bytes are decoded with that charset. Otherwise ElementTree reads the prolog.
    """
    if raw[:2] == b"\x1f\x8b":
        raw = _gunzip_bounded(raw, max_bytes)

    for mark, codec in _BYTE_ORDER_MARKS:
        if raw.startswith(mark):
            try:
                return raw.decode(codec)
            except UnicodeDecodeError as exc:
                raise ValueError(f"Feed bytes are not valid {codec} text.") from exc

    declared = _PROLOG_ENCODING.search(raw)
    if declared:
        name = declared.group(1).decode("ascii")
        try:
            codec = codecs.lookup(name).name
        except LookupError:
            codec = None  # Unknown names are left to expat, which reports them.
        if codec is not None and codec not in _EXPAT_ENCODINGS:
            try:
                return raw.decode(name)
            except UnicodeDecodeError as exc:
                raise ValueError(f"Feed bytes are not valid {name} text.") from exc

    if http_charset and not _XML_DECLARATION_ENCODING.search(raw):
        try:
            return raw.decode(http_charset)
        except (LookupError, UnicodeDecodeError) as exc:
            raise ValueError(
                f"Feed bytes are not valid for the declared charset {http_charset!r}."
            ) from exc
    return raw


def _gunzip_bounded(raw: bytes, max_bytes: int) -> bytes:
    decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
    try:
        output = decompressor.decompress(raw, max_bytes + 1)
    except zlib.error as exc:
        raise ValueError(f"Feed looks gzip-compressed but cannot be inflated: {exc}") from exc
    if len(output) > max_bytes:
        raise ValueError(
            f"Decompressed feed exceeds max_feed_bytes ({max_bytes}); refusing to parse it."
        )
    return output


def parse_datetime(text: Optional[str]) -> Optional[datetime]:
    """Parse an RFC 822 or ISO 8601 date into an aware UTC datetime.

    A date with no zone at all is read as UTC. A zone abbreviation is mapped when it is
    an RFC 822 zone or in ``_ZONE_OFFSETS_MINUTES``. Any other abbreviation makes the
    date unparseable, because a guessed offset would move the entry by hours.
    Unparseable values return None and log a warning, so one bad date does not fail
    the whole feed.
    """
    if text is None:
        return None
    value = _TRAILING_COMMENT.sub("", text.strip())
    if not value:
        return None

    zone_match = _TRAILING_ZONE.search(value)
    zone = zone_match.group(1).upper() if zone_match else None
    if zone in _ZONE_OFFSETS_MINUTES:
        value = value[: zone_match.start()] + " " + _format_offset(_ZONE_OFFSETS_MINUTES[zone])

    parsed = _parse_rfc822(value) or _parse_iso(value)
    if parsed is None or (zone is not None and zone not in _KNOWN_ZONES):
        logger.warning("Ignoring unparseable feed date %r", text.strip()[:64])
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _parse_rfc822(value: str) -> Optional[datetime]:
    try:
        return parsedate_to_datetime(value)
    except (TypeError, ValueError, IndexError):
        return None


def _parse_iso(value: str) -> Optional[datetime]:
    iso = value
    if iso[-1:] in ("Z", "z"):
        iso = iso[:-1] + "+00:00"
    iso = _NUMERIC_OFFSET.sub(r"\1:\2", iso)
    # Python 3.10 accepts only 3 or 6 fraction digits. Extra digits are truncated.
    iso = _ISO_FRACTION.sub(lambda m: f"{m.group(1)}.{(m.group(2) + '000000')[:6]}", iso)
    try:
        return datetime.fromisoformat(iso)
    except ValueError:
        return None


def _format_offset(minutes: int) -> str:
    sign = "+" if minutes >= 0 else "-"
    hours, rest = divmod(abs(minutes), 60)
    return f"{sign}{hours:02d}{rest:02d}"


def parse_feed(document: Union[bytes, str], base_url: str) -> ParsedFeed:
    """Parse an RSS 2.0, RSS 1.0 (RDF) or Atom 1.0 document.

    ``base_url`` is the final URL of the fetch (after redirects). Relative links
    resolve against it, or against an ``xml:base`` in scope.
    """
    root = _parse_xml(document)
    parents = {child: parent for parent in root.iter() for child in parent}

    if root.tag == "rss":
        return _parse_rss2(root, parents, base_url)
    if root.tag == f"{{{RDF_NS}}}RDF":
        return _parse_rss1(root, parents, base_url)
    if root.tag == f"{{{ATOM_NS}}}feed":
        return _parse_atom(root, parents, base_url)
    raise ValueError(
        f"Unsupported feed root element <{_local_name(root.tag)}>; expected RSS 2.0, "
        "RSS 1.0 (RDF) or Atom 1.0."
    )


def _parse_xml(document: Union[bytes, str]) -> ET.Element:
    _refuse_entity_declarations(document)
    try:
        return ET.fromstring(document)
    except ET.ParseError as exc:
        raise ValueError(f"Feed is not well-formed XML: {exc}") from None


def _refuse_entity_declarations(document: Union[bytes, str]) -> None:
    """Refuse a document whose DTD declares entities.

    Expanding entities is the attack path, and no supported feed format needs them.
    Expat reports declarations only from the DTD, so the text ``<!ENTITY`` inside CDATA,
    a comment or element content is accepted. Syntax errors are left to the
    ElementTree parse, which reports them.
    """
    parser = expat.ParserCreate()

    def refuse(*_declaration: Any) -> None:
        raise ValueError(
            "Feed declares XML entities (<!ENTITY>), which are refused to prevent "
            "entity-expansion attacks."
        )

    parser.EntityDeclHandler = refuse
    try:
        parser.Parse(document, True)
    except expat.ExpatError:
        pass  # Left to the ElementTree parse, which reports the syntax error.


# --------------------------------------------------------------------------
# RSS 2.0
# --------------------------------------------------------------------------


def _parse_rss2(root: ET.Element, parents: dict, base_url: str) -> ParsedFeed:
    channel = root.find("channel")
    if channel is None:
        raise ValueError("RSS 2.0 document has no <channel> element.")
    channel_base = _base_of(channel, parents, base_url)

    feed = {
        "title": _text(channel.find("title")),
        "link": _resolve(channel_base, _text(channel.find("link"))),
        "description": _text(channel.find("description")),
        "language": _text(channel.find("language")),
        "updated_at": parse_datetime(_text(channel.find("lastBuildDate")))
        or parse_datetime(_text(channel.find(_q(DC_NS, "date")))),
        "generator": _text(channel.find("generator")),
        "image": _rss_image(channel.find("image"), channel_base),
        "ttl": _int_or_none(_text(channel.find("ttl")), "channel ttl"),
    }

    items = []
    for element in channel.findall("item"):
        base = _base_of(element, parents, base_url)
        guid = _text(element.find("guid"))
        link = _resolve(base, _text(element.find("link")))
        title = _text(element.find("title"))
        published, published_raw = _rss2_published(element)
        authors = []
        author_email = _text(element.find("author"))
        if author_email:
            authors.append({"name": None, "email": author_email, "uri": None})
        creator = _text(element.find(_q(DC_NS, "creator")))
        if creator:
            authors.append({"name": creator, "email": None, "uri": None})

        encoded = element.find(_q(CONTENT_NS, "encoded"))
        content = None
        if encoded is not None:
            content = {"type": "text/html", "value": "".join(encoded.itertext())}

        source_el = element.find("source")
        source = None
        if source_el is not None:
            source = {
                "title": _text(source_el),
                "url": _resolve(base, source_el.get("url")),
            }

        enclosures = []
        for enc in element.findall("enclosure"):
            url = _resolve(base, enc.get("url"))
            if url:
                enclosures.append(
                    {
                        "url": url,
                        "type": enc.get("type"),
                        "length": _int_or_none(enc.get("length"), "enclosure length"),
                    }
                )
        for media in element.findall(_q(MEDIA_NS, "content")):
            url = _resolve(base, media.get("url"))
            if url:
                enclosures.append(
                    {
                        "url": url,
                        "type": media.get("type"),
                        "length": _int_or_none(media.get("fileSize"), "media:content fileSize"),
                    }
                )

        items.append(
            _item_row(
                item_id_source=guid,
                raw_guid=guid,
                link=link,
                title=title,
                summary=_text(element.find("description")),
                content=content,
                authors=authors,
                categories=[c for c in (_text(x) for x in element.findall("category")) if c],
                published_at=published,
                updated_at=parse_datetime(_text(element.find(_q(DC_NS, "modified")))),
                comments_url=_resolve(base, _text(element.find("comments"))),
                enclosures=enclosures,
                source=source,
                links=[{"href": link, "rel": "alternate", "type": None, "title": None}]
                if link
                else [],
                published_raw=published_raw,
            )
        )

    return ParsedFeed(FEED_FORMAT_RSS2, feed, _resolve_identities(items))


def _rss2_published(element: ET.Element) -> tuple[Optional[datetime], Optional[str]]:
    """An RSS 2.0 item's date: ``pubDate``, else ``dc:date``. Returns the value and its raw text."""
    pub_raw = _text(element.find("pubDate"))
    dc_raw = _text(element.find(_q(DC_NS, "date")))
    return parse_datetime(pub_raw) or parse_datetime(dc_raw), pub_raw or dc_raw


def _rss_image(image: Optional[ET.Element], base: str) -> Optional[dict]:
    if image is None:
        return None
    return {
        "url": _resolve(base, _text(image.find("url"))),
        "title": _text(image.find("title")),
        "link": _resolve(base, _text(image.find("link"))),
    }


# --------------------------------------------------------------------------
# RSS 1.0 (RDF)
# --------------------------------------------------------------------------


def _parse_rss1(root: ET.Element, parents: dict, base_url: str) -> ParsedFeed:
    channel = root.find(_q(RSS1_NS, "channel"))
    if channel is None:
        raise ValueError("RSS 1.0 document has no <channel> element.")
    channel_base = _base_of(channel, parents, base_url)

    image_el = root.find(_q(RSS1_NS, "image"))
    feed = {
        "title": _text(channel.find(_q(RSS1_NS, "title"))),
        "link": _resolve(channel_base, _text(channel.find(_q(RSS1_NS, "link")))),
        "description": _text(channel.find(_q(RSS1_NS, "description"))),
        "language": _text(channel.find(_q(DC_NS, "language"))),
        "updated_at": parse_datetime(_text(channel.find(_q(DC_NS, "date")))),
        "generator": None,
        "image": _rss_image_ns(image_el, channel_base),
        "ttl": None,
    }

    items = []
    for element in root.findall(_q(RSS1_NS, "item")):
        base = _base_of(element, parents, base_url)
        about = element.get(_q(RDF_NS, "about"))
        link = _resolve(base, _text(element.find(_q(RSS1_NS, "link"))))
        published = parse_datetime(_text(element.find(_q(DC_NS, "date"))))
        creator = _text(element.find(_q(DC_NS, "creator")))
        encoded = element.find(_q(CONTENT_NS, "encoded"))
        content = None
        if encoded is not None:
            content = {"type": "text/html", "value": "".join(encoded.itertext())}

        items.append(
            _item_row(
                item_id_source=about,
                raw_guid=about,
                link=link,
                title=_text(element.find(_q(RSS1_NS, "title"))),
                summary=_text(element.find(_q(RSS1_NS, "description"))),
                content=content,
                authors=[{"name": creator, "email": None, "uri": None}] if creator else [],
                categories=[
                    c for c in (_text(x) for x in element.findall(_q(DC_NS, "subject"))) if c
                ],
                published_at=published,
                updated_at=None,
                comments_url=None,
                enclosures=[],
                source=None,
                links=[{"href": link, "rel": "alternate", "type": None, "title": None}]
                if link
                else [],
                published_raw=_text(element.find(_q(DC_NS, "date"))),
            )
        )

    return ParsedFeed(FEED_FORMAT_RSS1, feed, _resolve_identities(items))


def _rss_image_ns(image: Optional[ET.Element], base: str) -> Optional[dict]:
    if image is None:
        return None
    return {
        "url": _resolve(base, _text(image.find(_q(RSS1_NS, "url")))),
        "title": _text(image.find(_q(RSS1_NS, "title"))),
        "link": _resolve(base, _text(image.find(_q(RSS1_NS, "link")))),
    }


# --------------------------------------------------------------------------
# Atom 1.0
# --------------------------------------------------------------------------


def _parse_atom(root: ET.Element, parents: dict, base_url: str) -> ParsedFeed:
    feed_base = _base_of(root, parents, base_url)
    alternate = _atom_link(root, "alternate")
    # ElementTree elements without children are falsy, so compare with None instead.
    logo = root.find(_q(ATOM_NS, "logo"))
    if logo is None:
        logo = root.find(_q(ATOM_NS, "icon"))

    feed = {
        "title": _text(root.find(_q(ATOM_NS, "title"))),
        "link": _resolve(feed_base, alternate.get("href") if alternate is not None else None),
        "description": _text(root.find(_q(ATOM_NS, "subtitle"))),
        "language": root.get(XML_LANG),
        "updated_at": parse_datetime(_text(root.find(_q(ATOM_NS, "updated")))),
        "generator": _text(root.find(_q(ATOM_NS, "generator"))),
        "image": {
            "url": _resolve(feed_base, _text(logo)),
            "title": None,
            "link": None,
        }
        if logo is not None
        else None,
        "ttl": None,
    }

    items = []
    for entry in root.findall(_q(ATOM_NS, "entry")):
        base = _base_of(entry, parents, base_url)
        entry_id = _text(entry.find(_q(ATOM_NS, "id")))
        links = []
        for link_el in entry.findall(_q(ATOM_NS, "link")):
            href = _resolve(base, link_el.get("href"))
            if href:
                links.append(
                    {
                        "href": href,
                        "rel": link_el.get("rel") or "alternate",
                        "type": link_el.get("type"),
                        "title": link_el.get("title"),
                    }
                )
        link = next((l["href"] for l in links if l["rel"] == "alternate"), None)

        published_raw = _text(entry.find(_q(ATOM_NS, "published")))
        authors = []
        for author in entry.findall(_q(ATOM_NS, "author")):
            authors.append(
                {
                    "name": _text(author.find(_q(ATOM_NS, "name"))),
                    "email": _text(author.find(_q(ATOM_NS, "email"))),
                    "uri": _resolve(base, _text(author.find(_q(ATOM_NS, "uri")))),
                }
            )

        enclosures = []
        for link_el in entry.findall(_q(ATOM_NS, "link")):
            if (link_el.get("rel") or "alternate") != "enclosure":
                continue
            url = _resolve(base, link_el.get("href"))
            if url:
                enclosures.append(
                    {
                        "url": url,
                        "type": link_el.get("type"),
                        "length": _int_or_none(link_el.get("length"), "enclosure length"),
                    }
                )

        comments_link = next((l for l in links if l["rel"] == "replies"), None)

        source_el = entry.find(_q(ATOM_NS, "source"))
        source = None
        if source_el is not None:
            source_alt = _atom_link(source_el, "alternate")
            source = {
                "title": _text(source_el.find(_q(ATOM_NS, "title"))),
                "url": _resolve(
                    base, source_alt.get("href") if source_alt is not None else None
                ),
            }

        content = _atom_content(entry.find(_q(ATOM_NS, "content")), base)

        items.append(
            _item_row(
                item_id_source=entry_id,
                raw_guid=entry_id,
                link=link,
                title=_text(entry.find(_q(ATOM_NS, "title"))),
                summary=_text(entry.find(_q(ATOM_NS, "summary"))),
                content=content,
                authors=authors,
                categories=[
                    c.get("term") for c in entry.findall(_q(ATOM_NS, "category")) if c.get("term")
                ],
                published_at=parse_datetime(published_raw),
                updated_at=parse_datetime(_text(entry.find(_q(ATOM_NS, "updated")))),
                comments_url=comments_link["href"] if comments_link else None,
                enclosures=enclosures,
                source=source,
                links=links,
                published_raw=published_raw,
            )
        )

    return ParsedFeed(FEED_FORMAT_ATOM, feed, _resolve_identities(items))


def _atom_content(element: Optional[ET.Element], base: str) -> Optional[dict]:
    if element is None:
        return None
    content_type = element.get("type") or "text"
    children = list(element)
    if content_type == "xhtml" or children:
        value = _mixed_content_markup(element)
        if not value:
            value = "".join(element.itertext())
    else:
        value = "".join(element.itertext())
    return {"type": content_type, "value": value}


def _mixed_content_markup(element: ET.Element) -> str:
    """Serialize an element's content as markup, with plain tag names.

    ElementTree's tostring adds ns0 prefixes to Atom-namespace children and drops the
    text that precedes the first child. Feeds that mark content type="html" but
    send real tags hit both, so this walks the tree itself.
    """
    parts = [xml_escape(element.text or "")]
    for child in element:
        name = _local_name(child.tag)
        attrs = "".join(
            f' {_local_name(key)}="{xml_escape(val, {chr(34): "&quot;"})}"'
            for key, val in child.attrib.items()
        )
        parts.append(f"<{name}{attrs}>{_mixed_content_markup(child)}</{name}>")
        parts.append(xml_escape(child.tail or ""))
    return "".join(parts)


def _atom_link(element: ET.Element, rel: str) -> Optional[ET.Element]:
    for link in element.findall(_q(ATOM_NS, "link")):
        if (link.get("rel") or "alternate") == rel:
            return link
    return None


# --------------------------------------------------------------------------
# Shared helpers
# --------------------------------------------------------------------------


def _item_row(
    *,
    item_id_source: Optional[str],
    raw_guid: Optional[str],
    link: Optional[str],
    title: Optional[str],
    summary: Optional[str],
    content: Optional[dict],
    authors: list,
    categories: list,
    published_at: Optional[datetime],
    updated_at: Optional[datetime],
    comments_url: Optional[str],
    enclosures: list,
    source: Optional[dict],
    links: list,
    published_raw: Optional[str] = None,
) -> dict[str, Any]:
    item_id = item_id_source or _fallback_id(link, title, published_at, published_raw)
    return {
        "item_id": item_id,
        "raw_guid": raw_guid,
        "title": title,
        "link": link,
        "links": links,
        "summary": summary,
        "content": content,
        "authors": authors,
        "categories": categories,
        "published_at": published_at,
        "updated_at": updated_at,
        "comments_url": comments_url,
        "enclosures": enclosures,
        "source": source,
    }


def _fallback_id(
    link: Optional[str],
    title: Optional[str],
    published_at: Optional[datetime],
    published_raw: Optional[str],
) -> str:
    """Stable identity for an entry that has no guid, rdf:about or id.

    The identity is the entry's link and published date. The title is used only when
    the entry has no link: an edited title would otherwise create a second row for the
    same entry. A date is compared as its normalised instant, so re-serialising the same
    date does not change the id, and a date that cannot be parsed is compared as text.
    """
    if published_at is not None:
        published = published_at.isoformat()
    else:
        published = published_raw or ""
    anchor = ("link", link) if link else ("title", title or "")
    material = "\x1f".join([*anchor, published])
    return "sha256:" + hashlib.sha256(material.encode("utf-8")).hexdigest()


def _resolve_identities(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Make item ids unique within one document, keeping document order.

    An explicit id that repeats keeps its first entry. The later copy cannot be told
    apart from the first, and dates are not compared because a mistyped date would win.

    A derived id that repeats is made unique by a digest of the entry's own content, so
    the id follows the entry and not its position: a new entry above it does not move
    the key onto another entry's row. Entries whose content is identical as well get an
    ordinal (``#2``, ``#3``) in document order, so none is dropped.
    """
    seen_explicit: set[str] = set()
    derived = [item for item in items if item["raw_guid"] is None]
    shared = Counter(item["item_id"] for item in derived)
    for item in derived:
        if shared[item["item_id"]] > 1:
            item["item_id"] = f"{item['item_id']}#{_content_digest(item)}"
    repeats: Counter = Counter()
    final_counts = Counter(item["item_id"] for item in derived)
    for item in derived:
        if final_counts[item["item_id"]] > 1:
            repeats[item["item_id"]] += 1
            if repeats[item["item_id"]] > 1:
                item["item_id"] = f"{item['item_id']}#{repeats[item['item_id']]}"

    kept = []
    for item in items:
        if item["raw_guid"] is not None:
            if item["item_id"] in seen_explicit:
                logger.warning("Feed repeats an item id; keeping the first entry for it.")
                continue
            seen_explicit.add(item["item_id"])
        kept.append(item)
    return kept


def _content_digest(item: dict[str, Any]) -> str:
    material = {key: value for key, value in item.items() if key != "item_id"}
    return hashlib.sha256(
        json.dumps(material, sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()[:12]


def _base_of(element: ET.Element, parents: dict, feed_base: str) -> str:
    """Resolve the base URL in scope for an element, honouring xml:base on ancestors."""
    chain = []
    node: Optional[ET.Element] = element
    while node is not None:
        chain.append(node)
        node = parents.get(node)
    base = feed_base
    for node in reversed(chain):
        declared = node.get(XML_BASE)
        if declared:
            base = urljoin(base, declared.strip())
    return base


def _resolve(base: str, href: Optional[str]) -> Optional[str]:
    if href is None:
        return None
    value = href.strip()
    if not value:
        return None
    return urljoin(base, value)


def _text(element: Optional[ET.Element]) -> Optional[str]:
    if element is None:
        return None
    value = "".join(element.itertext()).strip()
    return value or None


def _int_or_none(value: Optional[str], label: str) -> Optional[int]:
    if value is None:
        return None
    stripped = value.strip()
    if not stripped:
        return None
    try:
        return int(stripped)
    except ValueError:
        logger.warning("Ignoring non-integer %s %r", label, stripped[:32])
        return None


def _q(namespace: str, name: str) -> str:
    return f"{{{namespace}}}{name}"


def _local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]
