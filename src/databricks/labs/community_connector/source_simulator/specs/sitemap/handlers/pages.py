"""Handler for the sitemap spec's page endpoint: serves the corpus page at the request path.

A path with no corpus record answers 404, as a removed page does on a real site.
"""

from urllib.parse import urlsplit

from requests.models import PreparedRequest, Response

from .responses import build_response

NOT_FOUND_HTML = (
    b"<!doctype html><html><head><title>Not found</title></head>"
    b"<body>Not found</body></html>"
)


def serve_page(prep: PreparedRequest, spec, corpus) -> Response:
    path = urlsplit(prep.url or "").path
    page = next((p for p in corpus.get(spec.corpus) or [] if p["path"] == path), None)
    if page is None:
        return build_response(prep, 404, NOT_FOUND_HTML, "text/html; charset=utf-8")
    headers = dict(page.get("headers") or {})
    if page.get("location"):
        headers["Location"] = page["location"]
    return build_response(
        prep,
        page["status"],
        page["body"].encode("utf-8"),
        page["content_type"],
        headers,
    )
