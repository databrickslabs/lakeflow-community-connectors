"""Custom handler for ``GET /v2/reports`` (YouTube Analytics ``reports.query``).

The response columns follow the requested ``dimensions`` and ``metrics`` and the
rows follow ``startDate``/``endDate`` and the ``video`` filter, so a static
corpus cannot serve it. Data is available up to yesterday (UTC), like the real
API. Rows are sorted by day and honour ``startIndex``/``maxResults``.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List
from urllib.parse import parse_qs, urlparse

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import (
    ResponseRecord,
)
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)

_FLOAT_METRICS = ("Rate", "Duration", "Percentage", "estimated")
_DEFAULT_VIDEOS = ["simVideo001", "simVideo002", "simVideo003"]


def _json_response(status: int, body: Dict[str, Any], prep: PreparedRequest) -> Response:
    rec = ResponseRecord(
        status_code=status,
        headers={"Content-Type": "application/json; charset=UTF-8"},
        body_text=json.dumps(body),
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)


def _is_float_metric(name: str) -> bool:
    return any(token in name for token in _FLOAT_METRICS)


def _metric_value(name: str, day: date, video_index: int, metric_index: int) -> Any:
    base = (day.toordinal() % 50) + 10 * video_index + metric_index
    if _is_float_metric(name):
        return round(base / 7, 4)
    return base


def serve_reports(prep: PreparedRequest, spec, corpus) -> Response:  # pylint: disable=too-many-locals
    """Serve ``reports.query`` with deterministic rows."""
    query = {k: v[0] for k, v in parse_qs(urlparse(prep.url).query).items()}
    try:
        start = date.fromisoformat(query["startDate"])
        end = date.fromisoformat(query["endDate"])
    except (KeyError, ValueError):
        return _json_response(
            400, {"error": {"code": 400, "message": "Invalid startDate or endDate"}}, prep
        )

    dimensions = [d for d in query.get("dimensions", "").split(",") if d]
    metrics = [m for m in query.get("metrics", "").split(",") if m]
    filters = query.get("filters", "")
    videos: List[str] = []
    if filters.startswith("video=="):
        videos = [v for v in filters[len("video==") :].split(",") if v]
    elif "video" in dimensions:
        videos = _DEFAULT_VIDEOS

    now = datetime.now(timezone.utc)
    last_available = now.date() - timedelta(days=1)
    # Future-dated days injected into the corpus (cap validation) are served
    # only when the request range reaches them.
    future_days = {
        datetime.fromisoformat(r["day"].replace("Z", "+00:00")).date()
        for r in corpus.get(spec.corpus) or []
        if datetime.fromisoformat(r["day"].replace("Z", "+00:00")) > now
    }
    days: List[date] = []
    day = start
    while day <= end:
        if day <= last_available or day in future_days:
            days.append(day)
        day += timedelta(days=1)

    rows: List[List[Any]] = []
    for day in days:
        for video_index, video in enumerate(videos or [None]):
            row: List[Any] = []
            for dim in dimensions:
                row.append(day.isoformat() if dim == "day" else video)
            row.extend(
                _metric_value(m, day, video_index, i) for i, m in enumerate(metrics)
            )
            rows.append(row)

    start_index = int(query.get("startIndex", "1"))
    max_results = int(query.get("maxResults", "10000"))
    page = rows[start_index - 1 : start_index - 1 + max_results]

    headers = [
        {"name": d, "columnType": "DIMENSION", "dataType": "STRING"} for d in dimensions
    ] + [
        {
            "name": m,
            "columnType": "METRIC",
            "dataType": "FLOAT" if _is_float_metric(m) else "INTEGER",
        }
        for m in metrics
    ]
    body: Dict[str, Any] = {"kind": "youtubeAnalytics#resultTable", "columnHeaders": headers}
    if page:
        body["rows"] = page
    return _json_response(200, body, prep)
