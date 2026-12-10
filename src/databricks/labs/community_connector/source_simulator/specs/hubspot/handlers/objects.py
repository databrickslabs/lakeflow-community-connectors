"""Serve HubSpot custom objects, which the API addresses by objectTypeId.

Corpus files are named after the schema's ``name`` (``lfcc_asset.json``), while
HubSpot routes use the ``objectTypeId`` (``2-90000001``). The ``schemas``
corpus is the single source of that mapping, so association and object
handlers resolve both standard names and custom ids through it.
"""

import re
from urllib.parse import parse_qs, urlparse

from databricks.labs.community_connector.source_simulator.specs.hubspot.handlers.batch_read import (
    _build_response,
)


def corpus_table(corpus, object_type):
    """Return the corpus table for a route segment, or None for unknown custom ids."""
    if not str(object_type).startswith("2-"):
        return object_type
    schemas = corpus.get("schemas") or {}
    for schema in schemas.get("results", []) if isinstance(schemas, dict) else []:
        if schema.get("objectTypeId") == object_type:
            return str(schema.get("name", "")).lower()
    return None


def _unknown_type(prep, object_type):
    # HubSpot answers an unknown objectTypeId with a 400 validation error.
    return _build_response(prep, status=400, payload={
        "status": "error",
        "category": "VALIDATION_ERROR",
        "message": f"Unable to infer object type from: {object_type}",
    })


def _page(records, start, limit):
    results = records[start:start + limit]
    paging = {}
    if start + len(results) < len(records):
        paging = {"next": {"after": str(start + len(results))}}
    return results, paging


def serve_custom_objects(prep, spec, corpus):  # pylint: disable=unused-argument
    """GET /crm/objects/2026-09/{objectTypeId} for any discovered custom type."""
    parsed = urlparse(prep.url or "")
    object_type = parsed.path.rstrip("/").rsplit("/", 1)[-1]
    table = corpus_table(corpus, object_type)
    if table is None:
        return _unknown_type(prep, object_type)
    query = parse_qs(parsed.query)
    archived = query.get("archived", ["false"])[0].lower() == "true"
    records = [record for record in corpus.get(table) or []
               if bool(record.get("archived", False)) == archived]
    results, paging = _page(records, int(query.get("after", ["0"])[0]),
                            int(query.get("limit", ["100"])[0]))
    return _build_response(prep, status=200, payload={"results": results, "paging": paging})


def serve_custom_search(prep, spec, corpus):  # pylint: disable=unused-argument
    """POST /crm/objects/2026-09/{objectTypeId}/search for unknown custom ids."""
    match = re.search(r"/crm/objects/2026-09/([^/]+)/search", prep.url or "")
    object_type = match.group(1) if match else ""
    table = corpus_table(corpus, object_type)
    if table is None:
        return _unknown_type(prep, object_type)
    records = [record for record in corpus.get(table) or []
               if not record.get("archived", False)]
    results, paging = _page(records, 0, len(records))
    return _build_response(prep, status=200, payload={
        "results": results, "paging": paging, "total": len(records)})
