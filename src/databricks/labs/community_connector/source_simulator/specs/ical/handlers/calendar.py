"""Custom handler that serves the iCalendar corpus as a VCALENDAR document.

The corpus is ``corpus/team_calendar.json``: ``calendar_properties`` are the lines
inside VCALENDAR, and each ``events`` entry is one VEVENT (its lines may include a
nested VALARM). Lines are joined with CRLF, as RFC 5545 requires.
"""

from __future__ import annotations

import io

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import (
    ResponseRecord,
)
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)

CALENDAR_CONTENT_TYPE = "text/calendar; charset=utf-8"


def build_calendar_text(corpus_entry: dict) -> str:
    lines = ["BEGIN:VCALENDAR", *corpus_entry["calendar_properties"]]
    for event in corpus_entry["events"]:
        lines.append("BEGIN:VEVENT")
        lines.extend(event["lines"])
        lines.append("END:VEVENT")
    lines.append("END:VCALENDAR")
    return "\r\n".join(lines) + "\r\n"


def serve_calendar(prep: PreparedRequest, spec, corpus) -> Response:  # noqa: ARG001
    body = build_calendar_text(corpus.get(spec.corpus))
    rec = ResponseRecord(
        status_code=200,
        headers={"Content-Type": CALENDAR_CONTENT_TYPE},
        body_text=body,
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    response = response_from_record(rec, prep)
    # The connector downloads with stream=True and iter_content(), which reads ``raw``.
    # A record-built response has no raw body, so give it one.
    response.raw = io.BytesIO(rec.content_bytes())
    return response
