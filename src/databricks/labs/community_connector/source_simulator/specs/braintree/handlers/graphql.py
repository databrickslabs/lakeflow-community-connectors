"""Custom handler for the Braintree GraphQL endpoint."""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import (
    ResponseRecord,
)
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)

# search field -> (corpus name, record field the ``input`` window applies to)
_SEARCH_FIELDS = {
    "transactions": ("transactions", "createdAt"),
    "refunds": ("refunds", "createdAt"),
    "disputes": ("disputes", "receivedDate"),
    "customers": ("customers", "createdAt"),
}
_TOP_LEVEL = re.compile(r"\b(transactions|refunds|disputes|customers)\(input:")


def _parse(value: Any) -> Optional[datetime]:
    if not value:
        return None
    text = str(value)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _in_window(record: Dict[str, Any], field: str, window: Dict[str, str]) -> bool:
    value = _parse(record.get(field))
    if value is None:
        return False
    lower = _parse(window.get("greaterThanOrEqualTo"))
    upper = _parse(window.get("lessThanOrEqualTo"))
    return (lower is None or value >= lower) and (upper is None or value <= upper)


def _connection(records: List[Dict[str, Any]], first: int, after: Optional[str]) -> Dict[str, Any]:
    offset = int(after) if after else 0
    page = records[offset : offset + first]
    end = offset + len(page)
    return {
        "pageInfo": {
            "hasNextPage": end < len(records),
            "endCursor": str(end) if page else after,
        },
        "edges": [{"cursor": str(offset + i + 1), "node": node} for i, node in enumerate(page)],
    }


def _method_node(method: Dict[str, Any]) -> Dict[str, Any]:
    return {key: value for key, value in method.items() if key != "customer_id"}


def _payment_methods_for(corpus, customer_id: str) -> List[Dict[str, Any]]:
    return [
        _method_node(m)
        for m in corpus.get("payment_methods") or []
        if m.get("customer_id") == customer_id
    ]


def _data(prep: PreparedRequest, payload: Dict[str, Any]) -> Response:
    body = json.dumps({"data": payload})
    rec = ResponseRecord(
        status_code=200,
        headers={"Content-Type": "application/json"},
        body_text=body,
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)


def serve_graphql(  # pylint: disable=too-many-locals,unused-argument
    prep: PreparedRequest, spec, corpus
) -> Response:
    """Serve a Braintree GraphQL search / payment-method query from the corpus."""
    body = json.loads(prep.body)
    query = body["query"]
    variables = body.get("variables") or {}
    first = int(variables.get("first") or 50)
    after = variables.get("after")

    if "node(id:" in query:
        methods = _payment_methods_for(corpus, variables["id"])
        return _data(prep, {"node": {"paymentMethods": _connection(methods, first, after)}})

    field = _TOP_LEVEL.search(query).group(1)
    corpus_name, window_field = _SEARCH_FIELDS[field]
    records = list(corpus.get(corpus_name) or [])
    window = (variables.get("input") or {}).get(window_field)
    if window:
        records = [r for r in records if _in_window(r, window_field, window)]

    connection = _connection(records, first, after)
    if "paymentMethods(" in query:
        pm_first = int(variables.get("pmFirst") or 50)
        for edge in connection["edges"]:
            customer = edge["node"]
            methods = _payment_methods_for(corpus, customer["id"])
            edge["node"] = {
                "id": customer["id"],
                "legacyId": customer.get("legacyId"),
                "paymentMethods": _connection(methods, pm_first, None),
            }
    return _data(prep, {field: connection})
