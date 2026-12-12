"""Calendly list endpoints: ``page_token`` pagination over corpus records."""

import json
import re
from datetime import datetime
from urllib.parse import parse_qs, urlsplit

from requests import Response

_ALLOWED_PARAMS = {
    "scheduled_events": {"organization", "min_start_time", "sort", "count", "page_token"},
    "event_invitees": {"count", "page_token"},
    "event_types": {"organization", "count", "page_token"},
    "organization_memberships": {"organization", "count", "page_token"},
}
_INVITEES_PATH = re.compile(r"/scheduled_events/([^/]+)/invitees$")
_SIMULATED_ORGANIZATION = "https://api.calendly.com/organizations/SIMULATED"


def _timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _json_response(prep, body, status=200):
    response = Response()
    response.status_code = status
    response.headers["Content-Type"] = "application/json"
    response.encoding = "utf-8"
    response._content = json.dumps(body).encode("utf-8")  # pylint: disable=protected-access
    response.request = prep
    response.url = prep.url
    return response


def current_user(prep, spec, corpus):  # pylint: disable=unused-argument
    """``GET /users/me`` with the organization the list endpoints are scoped to."""
    return _json_response(
        prep,
        {
            "resource": {
                "uri": "https://api.calendly.com/users/SIMULATED",
                "current_organization": _SIMULATED_ORGANIZATION,
            }
        },
    )


def list_collection(prep, spec, corpus):
    """Filter, sort and page a corpus table the way Calendly's list endpoints do."""
    parts = urlsplit(prep.url)
    query = {key: values[0] for key, values in parse_qs(parts.query).items()}
    unknown = set(query) - _ALLOWED_PARAMS[spec.corpus]
    if unknown:
        message = f"Unknown parameters {sorted(unknown)}"
        return _json_response(prep, {"title": "Invalid Argument", "message": message}, 400)

    records = list(corpus.get(spec.corpus) or [])
    if spec.corpus == "event_invitees":
        event_id = _INVITEES_PATH.search(parts.path).group(1)
        records = [row for row in records if row["event"].rstrip("/").endswith("/" + event_id)]
    if "min_start_time" in query:
        floor = _timestamp(query["min_start_time"])
        records = [row for row in records if _timestamp(row["start_time"]) >= floor]
    if "sort" in query:
        if query["sort"] != "start_time:asc":
            return _json_response(prep, {"title": "Invalid Argument", "message": "bad sort"}, 400)
        records = sorted(records, key=lambda row: _timestamp(row["start_time"]))

    count = min(int(query.get("count", "20")), 100)
    offset = int(query.get("page_token", "0"))
    page = records[offset : offset + count]
    next_token = str(offset + count) if offset + count < len(records) else None
    body = {
        "collection": page,
        "pagination": {
            "count": len(page),
            "next_page": None,
            "previous_page": None,
            "next_page_token": next_token,
            "previous_page_token": None,
        },
    }
    return _json_response(prep, body)
