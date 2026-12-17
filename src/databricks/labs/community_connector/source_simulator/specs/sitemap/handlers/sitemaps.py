"""Handlers for robots.txt, the sitemap index and the child sitemaps of the sitemap spec.

The listing comes from ``corpus/urls.json``. Each record names the child sitemap that lists
it in ``sitemap``: the index lists the distinct child paths, and a child lists its records.
"""

from typing import Iterable
from urllib.parse import urlsplit
from xml.sax.saxutils import escape, quoteattr

from requests.models import PreparedRequest, Response

from .responses import build_response

SITE = "https://www.example.com"
INDEX_PATH = "/sitemap_index.xml"
XML_TYPE = "application/xml; charset=utf-8"
TEXT_TYPE = "text/plain; charset=utf-8"
SITEMAP_NS = "http://www.sitemaps.org/schemas/sitemap/0.9"
IMAGE_NS = "http://www.google.com/schemas/sitemap-image/1.1"
NEWS_NS = "http://www.google.com/schemas/sitemap-news/0.9"
VIDEO_NS = "http://www.google.com/schemas/sitemap-video/1.1"
XHTML_NS = "http://www.w3.org/1999/xhtml"
VIDEO_FIELDS = (
    "thumbnail_loc", "title", "description", "content_loc", "player_loc", "duration",
    "publication_date",
)
ROBOTS_TXT = (
    "User-agent: *\n"
    "Disallow: /admin\n"
    f"Sitemap: {SITE}{INDEX_PATH}\n"
)


def serve_robots(prep: PreparedRequest, spec, corpus) -> Response:
    return build_response(prep, 200, ROBOTS_TXT.encode("utf-8"), TEXT_TYPE)


def serve_sitemap(prep: PreparedRequest, spec, corpus) -> Response:
    """The sitemap index, or one child sitemap listing the corpus records that name it."""
    path = urlsplit(prep.url or "").path
    records = corpus.get(spec.corpus) or []
    if path == INDEX_PATH:
        children = sorted({record["sitemap"] for record in records})
        return build_response(prep, 200, _sitemapindex(children), XML_TYPE)
    listed = [record for record in records if record["sitemap"] == path]
    if not listed:
        return build_response(prep, 404, b"Not found", TEXT_TYPE)
    return build_response(prep, 200, _urlset(listed), XML_TYPE)


def _sitemapindex(child_paths: Iterable[str]) -> bytes:
    entries = "".join(
        f"<sitemap><loc>{escape(SITE + path)}</loc></sitemap>" for path in child_paths
    )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        f'<sitemapindex xmlns="{SITEMAP_NS}">{entries}</sitemapindex>\n'
    ).encode("utf-8")


def _urlset(records: list) -> bytes:
    header = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        f'<urlset xmlns="{SITEMAP_NS}" xmlns:image="{IMAGE_NS}" xmlns:news="{NEWS_NS}" '
        f'xmlns:video="{VIDEO_NS}" xmlns:xhtml="{XHTML_NS}">'
    )
    body = "".join(_url_entry(record) for record in records)
    return f"{header}{body}</urlset>\n".encode("utf-8")


def _url_entry(record: dict) -> str:
    parts = [_tags("", {
        "loc": record["loc"],
        "lastmod": record.get("lastmod"),
        "changefreq": record.get("changefreq"),
        "priority": record.get("priority"),
    })]
    for image in record.get("images") or []:
        parts.append(f"<image:image>{_tags('image:', image)}</image:image>")
    if record.get("news"):
        parts.append(_news(record["news"]))
    for video in record.get("videos") or []:
        fields = {key: video.get(key) for key in VIDEO_FIELDS}
        parts.append(f"<video:video>{_tags('video:', fields)}</video:video>")
    for alternate in record.get("alternates") or []:
        parts.append(
            f"<xhtml:link rel=\"alternate\" hreflang={quoteattr(alternate['hreflang'])} "
            f"href={quoteattr(alternate['href'])}/>"
        )
    return f"<url>{''.join(parts)}</url>"


def _news(news: dict) -> str:
    publication = _tags("news:", {
        "name": news.get("publication_name"),
        "language": news.get("publication_language"),
    })
    details = _tags("news:", {
        "title": news.get("title"),
        "publication_date": news.get("publication_date"),
    })
    return f"<news:news><news:publication>{publication}</news:publication>{details}</news:news>"


def _tags(prefix: str, fields: dict) -> str:
    """One element per field that has a value; None fields are left out."""
    return "".join(
        f"<{prefix}{name}>{escape(str(value))}</{prefix}{name}>"
        for name, value in fields.items()
        if value is not None
    )
