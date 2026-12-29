"""Simulator handlers for the Snapchat Marketing API.

Real responses wrap every object as ``{"sub_request_status": "SUCCESS", "<singular>": {...}}``
and scope lists to a parent id.  The corpus holds flat records, so these handlers add the
wrapper and serve each child collection only for the first parent record.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import ResponseRecord
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)

# collection path segment -> (wrapper key, singular key, parent corpus)
_COLLECTIONS = {
    "organizations": ("organizations", "organization", None),
    "adaccounts": ("adaccounts", "adaccount", "organizations"),
    "campaigns": ("campaigns", "campaign", "ad_accounts"),
    "adsquads": ("adsquads", "adsquad", "ad_accounts"),
    "ads": ("ads", "ad", "ad_accounts"),
    "creatives": ("creatives", "creative", "ad_accounts"),
}
_STATS_PARENT = {"campaigns": "campaigns", "ads": "ads"}
_STAT_META = (
    "type", "granularity", "finalized_data_end_time", "conversion_data_processed_end_time"
)
_NON_METRIC = {"id", "ad_account_id", "start_time", "end_time", *_STAT_META}


def _json_response(prep: PreparedRequest, body: dict) -> Response:
    rec = ResponseRecord(
        status_code=200,
        headers={"Content-Type": "application/json"},
        body_text=json.dumps(body),
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)


def serve_token(prep: PreparedRequest, spec, corpus) -> Response:  # pylint: disable=unused-argument
    """Stub OAuth refresh response."""
    return _json_response(
        prep, {"access_token": "sim-access-token", "token_type": "Bearer", "expires_in": 3600}
    )


def _is_first_parent(corpus, parent_table: str | None, parent_id: str | None) -> bool:
    if parent_table is None:
        return True
    parents = corpus.get(parent_table) or []
    return bool(parents) and parents[0]["id"] == parent_id


def _valid_timezone(name: str | None) -> str:
    try:
        ZoneInfo(name or "")
    except (ZoneInfoNotFoundError, ValueError):
        return "UTC"
    return name


def serve_entities(prep: PreparedRequest, spec, corpus) -> Response:
    """Serve ``/me/organizations``, ``/organizations/{id}/adaccounts`` and ad-account lists."""
    segment = spec.path.rstrip("/").rsplit("/", 1)[-1]
    list_key, singular, parent_table = _COLLECTIONS[segment]
    match = spec.path_regex.match(urlsplit(prep.url).path)
    parent_id = next(iter(match.groupdict().values()), None)
    records: list = []
    if _is_first_parent(corpus, parent_table, parent_id):
        records = list(corpus.get(spec.corpus) or [])
    if segment == "adaccounts":
        records = [{**r, "timezone": _valid_timezone(r.get("timezone"))} for r in records]
    elements = [{"sub_request_status": "SUCCESS", singular: record} for record in records]
    return _json_response(prep, {"request_status": "SUCCESS", list_key: elements})


def serve_stats(prep: PreparedRequest, spec, corpus) -> Response:
    """Serve ``/{campaigns|ads}/{id}/stats`` DAY timeseries for the first entity only."""
    segment = spec.path.split("/")[2]
    entity_id = spec.path_regex.match(urlsplit(prep.url).path).group(1)
    query = {k: v[0] for k, v in parse_qs(urlsplit(prep.url).query).items()}
    if not _is_first_parent(corpus, _STATS_PARENT[segment], entity_id):
        return _json_response(prep, {"request_status": "SUCCESS", "timeseries_stats": []})
    window_start = datetime.fromisoformat(query["start_time"])
    window_end = datetime.fromisoformat(query["end_time"])
    points, meta = [], {}
    # Corpus days are rebased onto the requested window (one day per row, from the window
    # start) so the static corpus stays inside whatever window the connector asks for.
    for offset, row in enumerate(corpus.get(spec.corpus) or []):
        start = window_start + timedelta(days=offset)
        if start < window_end:
            end = start + timedelta(days=1)
            meta = {key: row.get(key) for key in _STAT_META}
            points.append({
                "start_time": start.isoformat(timespec="milliseconds"),
                "end_time": end.isoformat(timespec="milliseconds"),
                "stats": {k: v for k, v in row.items() if k not in _NON_METRIC},
            })
    series = {"id": entity_id, **meta, "timeseries": points} if points else None
    elements = [{"sub_request_status": "SUCCESS", "timeseries_stat": series}] if series else []
    return _json_response(prep, {"request_status": "SUCCESS", "timeseries_stats": elements})
