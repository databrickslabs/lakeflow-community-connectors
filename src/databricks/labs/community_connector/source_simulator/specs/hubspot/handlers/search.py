"""Model HubSpot numeric-ID and modification-time Search predicates offline."""

import re
from urllib.parse import parse_qs, urlparse
from datetime import datetime

from databricks.labs.community_connector.source_simulator.specs.hubspot.handlers import (
    associations,
)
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
    match = re.search(r"/crm/v3/objects/([^/]+)/search", prep.url or "")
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


def serve_objects(prep, spec, corpus):  # pylint: disable=unused-argument
    """List active or archived objects with independent offset pagination.

    Like HubSpot, ``associations=a,b`` embeds each listed object's links as
    ``{"associations": {"a": {"results": [...]}}}`` (targets with no links
    are omitted).
    """
    parsed = urlparse(prep.url)
    object_type = parsed.path.rstrip("/").rsplit("/", 1)[-1]
    table = corpus_table(corpus, object_type)
    if table is None:
        return _unknown_type(prep, object_type)
    query = parse_qs(parsed.query)
    archived = query.get("archived", ["false"])[0].lower() == "true"
    records = [record for record in (corpus.get(table) or [])
               if bool(record.get("archived", False)) == archived]
    # A listing returns each object's current state once. The corpus may carry
    # same-id future versions (synthesize_future_records clones probe the
    # search path's init-time cap); keep the first, authored version here.
    seen_ids = set()
    unique_records = []
    for record in records:
        identity = str(record.get("id"))
        if identity not in seen_ids:
            seen_ids.add(identity)
            unique_records.append(record)
    records = unique_records
    start = int(query.get("after", ["0"])[0])
    limit = int(query.get("limit", ["100"])[0])
    results = records[start:start + limit]
    selected = query.get("properties", [""])[0].split(",")
    if selected != [""]:
        results = [{**record, "properties": {
            name: value for name, value in (record.get("properties") or {}).items()
            if name in selected} if record.get("properties") is not None else None}
                   for record in results]
    targets = [name for name in ",".join(query.get("associations", [])).split(",") if name]
    for target in targets:
        if corpus_table(corpus, target) is None:
            # HubSpot rejects the whole list request for a custom name target.
            return _unknown_type(prep, target)
    if targets:
        results = [dict(record) for record in results]
        for record in results:
            embedded = associations.embedded_associations(corpus, object_type, targets, record)
            if embedded:
                record["associations"] = embedded
    paging = {}
    if start + len(results) < len(records):
        paging = {"next": {"after": str(start + len(results))}}
    return _build_response(prep, status=200, payload={"results": results, "paging": paging})
