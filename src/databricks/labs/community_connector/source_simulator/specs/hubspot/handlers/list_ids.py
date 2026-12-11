"""Model HubSpot legacy contact-list ID discovery and mapping offline."""

from __future__ import annotations

import json
from typing import Any
from urllib.parse import parse_qs, urlparse

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.specs.hubspot.handlers.batch_read import (
    _build_response,
)


def _list_id_pairs(corpus: Any) -> list[tuple[str, str]]:
    """Return distinct synthetic legacy/current IDs for each list fixture."""
    return [
        (str(1_000_000 + index), str(record["listId"]))
        for index, record in enumerate(corpus.get("contact_lists") or [], start=1)
        if isinstance(record, dict) and record.get("listId") is not None
    ]


def serve_legacy_lists(
    prep: PreparedRequest, spec: Any, corpus: Any
) -> Response:  # noqa: ARG001
    """Return an offset-paged v1 catalog backed by contact-list fixtures."""
    query = parse_qs(urlparse(prep.url or "").query)
    start = int(query.get("offset", ["0"])[0])
    count = int(query.get("count", ["20"])[0])
    records = [{"listId": legacy} for legacy, _ in _list_id_pairs(corpus)]
    page = records[start : start + count]
    next_offset = start + len(page)
    has_more = next_offset < len(records)
    payload = {"lists": page, "has-more": has_more}
    if has_more:
        payload["offset"] = next_offset
    return _build_response(prep, status=200, payload=payload)


def serve_list_search(
    prep: PreparedRequest, spec: Any, corpus: Any
) -> Response:  # noqa: ARG001
    """Return an offset-paged current-list inventory with an accurate total."""
    body = json.loads(prep.body or b"{}")
    start = int(body.get("offset", 0))
    count = int(body.get("count", 500))
    records = [
        record for record in corpus.get("contact_lists") or []
        if record.get("objectTypeId") == body.get("objectTypeId", "0-1")
        and record.get("processingType") in body.get(
            "processingTypes", ["MANUAL", "DYNAMIC", "SNAPSHOT"]
        )
    ]
    page = records[start : start + count]
    next_offset = start + len(page)
    return _build_response(
        prep,
        status=200,
        payload={
            "lists": page,
            "hasMore": next_offset < len(records),
            "offset": next_offset,
            "total": len(records),
        },
    )


def serve_list_id_mapping(
    prep: PreparedRequest, spec: Any, corpus: Any
) -> Response:  # noqa: ARG001
    """Map synthetic legacy IDs to current IDs and report unknown values."""
    requested = _parse_id_list(prep.body)
    known = dict(_list_id_pairs(corpus))
    mappings = [
        {"listId": known[value], "legacyListId": value}
        for value in requested
        if value in known
    ]
    missing = [value for value in requested if value not in known]
    return _build_response(
        prep,
        status=200,
        payload={
            "legacyListIdsToIdsMapping": mappings,
            "missingLegacyListIds": missing,
        },
    )


def _parse_id_list(raw: Any) -> list[str]:
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        data = None
    if not isinstance(data, list):
        return []
    return [str(value) for value in data]


def serve_list(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    """GET /crm/lists/2026-09/{listId}: the processing-status poll.

    The connector polls a list whose inventory row says ``PROCESSING`` until
    HubSpot reports ``COMPLETE``. The simulator models a list that finishes
    processing before the first poll: a ``PROCESSING`` fixture is returned
    as ``COMPLETE``; any other status is returned unchanged.
    """
    list_id = urlparse(prep.url or "").path.rstrip("/").rsplit("/", 1)[-1]
    record = next(
        (row for row in corpus.get("contact_lists") or []
         if isinstance(row, dict) and str(row.get("listId")) == list_id),
        None,
    )
    if record is None:
        return _build_response(prep, status=404, payload={
            "status": "error", "category": "OBJECT_NOT_FOUND",
            "message": f"List {list_id} does not exist",
        })
    record = dict(record)
    if record.get("processingStatus") == "PROCESSING":
        record["processingStatus"] = "COMPLETE"
    return _build_response(prep, status=200, payload={"list": record})
