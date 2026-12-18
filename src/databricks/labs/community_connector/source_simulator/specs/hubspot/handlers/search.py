"""Model HubSpot numeric-ID and modification-time Search predicates offline."""

import re
from datetime import datetime

from databricks.labs.community_connector.source_simulator.specs.hubspot.handlers.batch_read import (
    _build_response,
    _parse_body,
)
from databricks.labs.community_connector.source_simulator.specs.hubspot.handlers.objects import (
    corpus_table,
    _unknown_type,
)

# HubSpot keeps hs_lastmodifieddate equal to the object's updatedAt. Reading
# updatedAt keeps synthesize_future_records clones (which rewrite updatedAt
# only) consistent with the search predicate.
_MODIFIED_FIELDS = {"lastmodifieddate", "hs_lastmodifieddate", "updatedAt"}
_OPERATORS = {
    "EQ": lambda actual, expected: actual == expected,
    "GT": lambda actual, expected: actual > expected,
    "GTE": lambda actual, expected: actual >= expected,
    "LT": lambda actual, expected: actual < expected,
    "LTE": lambda actual, expected: actual <= expected,
}


def _search_value(record, field):
    if field == "hs_object_id":
        return int(record["id"])
    if field in _MODIFIED_FIELDS and record.get("updatedAt"):
        raw = record["updatedAt"]
    else:
        raw = (record.get("properties") or {}).get(field)
    if isinstance(raw, str) and "T" in raw:
        return int(datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp() * 1000)
    return int(raw)


def serve_search(prep, spec, corpus):  # pylint: disable=unused-argument
    match = re.search(r"/crm/objects/2026-09/([^/]+)/search", prep.url or "")
    table = corpus_table(corpus, match.group(1))
    if table is None:
        return _unknown_type(prep, match.group(1))
    body = _parse_body(prep.body)
    records = list(corpus.get(table) or [])
    groups = body.get("filterGroups") or [{"filters": []}]

    def matches(record, group):
        for item in group.get("filters", []):
            operator = item.get("operator")
            if operator not in _OPERATORS:
                raise RuntimeError(f"Unsupported HubSpot search operator: {operator}")
            actual = _search_value(record, item["propertyName"])
            if not _OPERATORS[operator](actual, int(item["value"])):
                return False
        return True

    records = [record for record in records
               if not record.get("archived", False)
               and any(matches(record, group) for group in groups)]
    for sort in reversed(body.get("sorts", [])):
        records.sort(key=lambda record: _search_value(record, sort["propertyName"]),
                     reverse=sort.get("direction") == "DESCENDING")
    start, limit = int(body.get("after", 0)), int(body.get("limit", 200))
    if start + limit > 10000:
        return _build_response(prep, status=400,
                               payload={"message": "Search result window exceeded"})
    results = records[start:start + limit]
    paging = {}
    if start + len(results) < len(records):
        paging = {"next": {"after": str(start + len(results))}}
    return _build_response(prep, status=200,
                           payload={"results": results, "paging": paging, "total": len(records)})
