"""Serve HubSpot custom objects, which the API addresses by objectTypeId.

Corpus files are named after the schema's ``name`` (``lfcc_asset.json``), while
HubSpot object routes use the ``objectTypeId`` (``2-90000001``). The ``schemas``
corpus is the single source of that mapping, so association and object
handlers resolve both standard names and custom ids through it.
"""

from urllib.parse import urlparse

from databricks.labs.community_connector.source_simulator.specs.hubspot.handlers.batch_read import (
    _build_response,
)


def _custom_schemas(corpus):
    schemas = corpus.get("schemas") or {}
    return schemas.get("results", []) if isinstance(schemas, dict) else []


def corpus_table(corpus, object_type):
    """Return the corpus table for a route segment, or None when HubSpot would
    answer 400: an undeclared custom id, or a custom object's *name* (HubSpot
    only resolves custom objects by objectTypeId, never by name)."""
    segment = str(object_type)
    if not segment.startswith("2-"):
        names = {str(schema.get("name", "")).lower() for schema in _custom_schemas(corpus)}
        return None if segment.lower() in names else segment
    for schema in _custom_schemas(corpus):
        if schema.get("objectTypeId") == segment:
            return str(schema.get("name", "")).lower()
    return None


def embedded_key(corpus, object_type):
    """Key HubSpot uses for an embedded association target: the standard name,
    or a custom object's fullyQualifiedName (``p<portal>_<name>``)."""
    for schema in _custom_schemas(corpus):
        if schema.get("objectTypeId") == str(object_type):
            return schema.get("fullyQualifiedName") or object_type
    return object_type


def serve_properties(prep, _spec, corpus):
    """GET /properties/v2/{type}/properties: a bare array of definitions.

    Standard names share the ``properties`` corpus; a custom objectTypeId
    serves ``<name>_properties``; a custom name gets HubSpot's 400.
    """
    object_type = urlparse(prep.url or "").path.split("/")[3]
    table = corpus_table(corpus, object_type)
    if table is None:
        return _unknown_type(prep, object_type)
    name = f"{table}_properties" if object_type.startswith("2-") else "properties"
    return _build_response(prep, status=200, payload=list(corpus.get(name) or []))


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
