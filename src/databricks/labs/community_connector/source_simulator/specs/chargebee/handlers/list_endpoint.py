"""Simulator handler for Chargebee list endpoints (``GET /api/v2/{resource}``)."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any
from urllib.parse import parse_qs, urlparse

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import ResponseRecord
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)

_DEFAULT_LIMIT = 10
_MAX_LIMIT = 100


def _serve(prep: PreparedRequest, corpus: Any, table: str, envelope: str) -> Response:
    query = parse_qs(urlparse(prep.url or "").query)

    def first(name: str) -> str | None:
        values = query.get(name)
        return values[0] if values else None

    records = list(corpus.get(table) or [])

    include_deleted = (first("include_deleted") or "false").lower() == "true"
    if not include_deleted:
        records = [r for r in records if not r.get("deleted")]

    after = first("updated_at[after]")
    if after is not None:
        records = [r for r in records if _epoch(r.get("updated_at")) > int(after)]
    before = first("updated_at[before]")
    if before is not None:
        records = [r for r in records if _epoch(r.get("updated_at")) < int(before)]

    sort_field = first("sort_by[asc]")
    if sort_field:
        records = sorted(records, key=lambda r: (_epoch(r.get(sort_field)), r.get("id", "")))

    limit = min(int(first("limit") or _DEFAULT_LIMIT), _MAX_LIMIT)
    start = int(first("offset") or 0)
    page = records[start : start + limit]
    payload: dict[str, Any] = {"list": [{envelope: r} for r in page]}
    if start + limit < len(records):
        payload["next_offset"] = str(start + limit)
    return _respond(prep, payload)


def _epoch(value: Any) -> int:
    """Epoch seconds from an int or an ISO-8601 string (future-record injection)."""
    if isinstance(value, str):
        return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp())
    return int(value or 0)


def _respond(prep: PreparedRequest, payload: dict[str, Any]) -> Response:
    body = json.dumps(payload, ensure_ascii=False)
    record = ResponseRecord(
        status_code=200,
        headers={"Content-Type": "application/json"},
        body_text=body,
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(record, prep)


def serve_customers(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    return _serve(prep, corpus, "customers", "customer")


def serve_subscriptions(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    return _serve(prep, corpus, "subscriptions", "subscription")


def serve_invoices(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    return _serve(prep, corpus, "invoices", "invoice")


def serve_transactions(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    return _serve(prep, corpus, "transactions", "transaction")


def serve_credit_notes(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    return _serve(prep, corpus, "credit_notes", "credit_note")


def serve_item_prices(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    return _serve(prep, corpus, "item_prices", "item_price")
