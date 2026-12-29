"""Pagination: how the next page is requested and how the last page is recognised.

A table's pagination style comes from its ``pagination`` option, or is detected
from the operation's query parameters, response headers and response body
properties. Detection only accepts an unambiguous match. When the spec could
mean two styles, or a cursor is present but its next-page location is unknown,
the connector raises instead of guessing, because guessing would return only
the first page without any error.
"""

import re
from dataclasses import dataclass
from typing import Any, Optional
from urllib.parse import urljoin

PAGINATION_STYLES = ("none", "page", "offset", "cursor", "link_header", "next_url")

_PAGE_NAMES = frozenset({"page", "pagenumber", "pageno"})
_OFFSET_NAMES = frozenset({"offset", "skip", "startindex"})
_SIZE_NAMES = frozenset({"limit", "perpage", "pagesize", "size", "count", "maxresults"})
_CURSOR_REQUEST_NAMES = frozenset(
    {
        "cursor",
        "pagetoken",
        "nexttoken",
        "startingafter",
        "continuationtoken",
        "pagecursor",
        "after",
    }
)
_NEXT_CURSOR_BODY_NAMES = frozenset(
    {"nextcursor", "nextpagetoken", "nexttoken", "nextpagecursor", "continuationtoken"}
)
_NEXT_URL_BODY_NAMES = frozenset(
    {"next", "nexturl", "nextlink", "nextpage", "nextpageurl", "@odata.nextlink"}
)
_LINK_PART = re.compile(r"<[^>]*>[^<]*")


@dataclass(frozen=True)
class PagePlan:
    """How to request pages of one table.

    ``request_param`` is the page, offset or cursor parameter. ``size_param``
    is the page-size or limit parameter. ``next_path`` is the body property that
    holds the next cursor or next URL.
    """

    style: str
    request_param: str = ""
    size_param: str = ""
    page_size: Optional[int] = None
    start_page: int = 1
    next_path: str = ""


@dataclass(frozen=True)
class PaginationOverrides:
    """Table options that name pagination details explicitly. Empty means unset."""

    style: str = ""
    page_param: str = ""
    page_size_param: str = ""
    page_size: Optional[int] = None
    start_page: Optional[int] = None
    offset_param: str = ""
    limit_param: str = ""
    cursor_param: str = ""
    next_cursor_path: str = ""
    next_url_path: str = ""


def _norm(name: str) -> str:
    return name.lower().replace("_", "").replace("-", "")


def _find(names: frozenset, query_names: list[str]) -> str:
    for name in query_names:
        if _norm(name) in names:
            return name
    return ""


def _body_find(names: frozenset, body_types: dict[str, Optional[str]], allowed: set) -> str:
    for name, declared in body_types.items():
        if _norm(name) in names and (declared is None or declared in allowed):
            return name
    return ""


def detect_style(
    query_names: list[str],
    response_headers: frozenset,
    body_types: dict[str, Optional[str]],
) -> str:
    """Pick the one pagination style the spec implies, or raise if it is ambiguous."""
    matches = []
    if _find(_OFFSET_NAMES, query_names):
        matches.append("offset")
    if _find(_PAGE_NAMES, query_names):
        matches.append("page")
    if len(matches) > 1:
        raise ValueError(
            f"the operation has both offset and page parameters ({query_names}); "
            "set the pagination option explicitly"
        )
    if matches:
        return matches[0]
    cursor_request = _find(_CURSOR_REQUEST_NAMES, query_names)
    cursor_body = _body_find(_NEXT_CURSOR_BODY_NAMES, body_types, {"string", "integer"})
    if cursor_request and cursor_body:
        return "cursor"
    if "link" in response_headers:
        return "link_header"
    if _body_find(_NEXT_URL_BODY_NAMES, body_types, {"string"}):
        return "next_url"
    if cursor_request or cursor_body:
        raise ValueError(
            "the operation looks cursor-paginated but its next-page location is not clear; "
            "set the pagination option and, for cursor pagination, next_cursor_path"
        )
    return "none"


def resolve_plan(
    overrides: PaginationOverrides,
    query_defaults: dict[str, Any],
    response_headers: frozenset,
    body_types: dict[str, Optional[str]],
) -> PagePlan:
    """The pagination plan for one operation, with explicit options taking precedence."""
    query_names = list(query_defaults)
    style = overrides.style or detect_style(query_names, response_headers, body_types)
    if style not in PAGINATION_STYLES:
        raise ValueError(
            f"pagination {style!r} is not supported; use one of {', '.join(PAGINATION_STYLES)}"
        )
    if style == "none":
        _reject_unused_size(overrides, style)
        return PagePlan(style="none")

    if style == "page":
        param = overrides.page_param or _find(_PAGE_NAMES, query_names) or "page"
        size_param = overrides.page_size_param or _find(_SIZE_NAMES, query_names)
        start = overrides.start_page
        if start is None:
            default = query_defaults.get(param)
            start = default if isinstance(default, int) and default >= 0 else 1
        return PagePlan(
            style="page",
            request_param=param,
            size_param=_checked_size_param(size_param, overrides),
            page_size=overrides.page_size,
            start_page=start,
        )

    if style == "offset":
        param = overrides.offset_param or _find(_OFFSET_NAMES, query_names) or "offset"
        size_param = overrides.limit_param or _find(_SIZE_NAMES, query_names)
        return PagePlan(
            style="offset",
            request_param=param,
            size_param=_checked_size_param(size_param, overrides),
            page_size=overrides.page_size,
        )

    if style == "cursor":
        param = overrides.cursor_param or _find(_CURSOR_REQUEST_NAMES, query_names) or "cursor"
        next_path = overrides.next_cursor_path or _body_find(
            _NEXT_CURSOR_BODY_NAMES, body_types, {"string", "integer"}
        )
        if not next_path:
            raise ValueError("cursor pagination needs the next_cursor_path option")
        _reject_unused_size(overrides, style)
        return PagePlan(style="cursor", request_param=param, next_path=next_path)

    if style == "next_url":
        next_path = overrides.next_url_path or _body_find(
            _NEXT_URL_BODY_NAMES, body_types, {"string"}
        )
        if not next_path:
            raise ValueError("next_url pagination needs the next_url_path option")
        _reject_unused_size(overrides, style)
        return PagePlan(style="next_url", next_path=next_path)

    _reject_unused_size(overrides, style)
    return PagePlan(style="link_header")


def _checked_size_param(size_param: str, overrides: PaginationOverrides) -> str:
    if overrides.page_size is not None and not size_param:
        raise ValueError(
            "page_size is set but this operation has no page-size parameter; "
            "set page_size_param (page) or limit_param (offset)"
        )
    return size_param


def _reject_unused_size(overrides: PaginationOverrides, style: str) -> None:
    if overrides.page_size is not None:
        raise ValueError(f"page_size does not apply to {style} pagination")


def link_next(header: str, base_url: str) -> Optional[str]:
    """The ``rel="next"`` URL in an RFC 5988 ``Link`` header, resolved against ``base_url``."""
    for part in _LINK_PART.findall(header):
        match = re.match(r"<([^>]*)>(.*)", part, re.DOTALL)
        if not match:
            continue
        # RFC 8288 allows rel as a quoted string or a bare token; a bare token ends at
        # a separator, so "rel=next, <...>" must not capture the comma.
        rel = re.search(r'rel\s*=\s*(?:"([^"]*)"|([^\s;,]+))', match.group(2), re.IGNORECASE)
        if rel and "next" in (rel.group(1) or rel.group(2) or "").lower().split():
            return urljoin(base_url, match.group(1).strip())
    return None


def dig(body: Any, dotted: str) -> Any:
    """Value at a dotted property path.

    A key that itself contains dots (``@odata.nextLink``) matches whole.
    """
    if isinstance(body, dict) and dotted in body:
        return body[dotted]
    current = body
    for part in dotted.split("."):
        if isinstance(current, dict) and part in current:
            current = current[part]
        else:
            return None
    return current


def shows_next_page(body: Any, records_path: str, link_header: str, url: str) -> str:
    """What in a response points to another page, as text for an error, or ``""``.

    Checks the ``Link`` header and the body properties that hold a next cursor or
    URL, at the top level and beside the records array. Used when pagination is
    ``none``, so a page the connector would not follow is never dropped silently.
    """
    if link_header and link_next(link_header, url):
        return "a Link header with rel=\"next\""
    containers = [body]
    if "." in records_path:
        containers.append(dig(body, records_path.rsplit(".", 1)[0]))
    for container in containers:
        if not isinstance(container, dict):
            continue
        for name, value in container.items():
            known = _norm(name) in _NEXT_CURSOR_BODY_NAMES | _NEXT_URL_BODY_NAMES
            if known and value not in (None, "", [], {}) and not isinstance(value, bool):
                return f"the body property {name!r}"
    return ""


def records_at(body: Any, records_path: str) -> list:
    """The records array of a response body. A missing or non-array value is an error."""
    target = body if not records_path else dig(body, records_path)
    if not isinstance(target, list):
        where = f"at {records_path!r}" if records_path else "at the top level"
        raise ValueError(f"the response has no array of records {where}")
    return target
