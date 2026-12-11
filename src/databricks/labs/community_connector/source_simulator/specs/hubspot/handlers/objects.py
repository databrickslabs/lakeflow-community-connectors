"""Serve HubSpot custom objects, which the API addresses by objectTypeId.

Corpus files are named after the schema's ``name`` (``lfcc_asset.json``), while
HubSpot object routes use the ``objectTypeId`` (``2-90000001``). The ``schemas``
corpus is the single source of that mapping, so association and object
handlers resolve both standard names and custom ids through it.
"""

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
