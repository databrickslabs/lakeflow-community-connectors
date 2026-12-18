"""Serve complete association batches from the selected parent corpus."""

import re
from urllib.parse import parse_qs, urlparse

from databricks.labs.community_connector.source_simulator.specs.hubspot.handlers.batch_read import (
    _build_response,
    _parse_body,
)
from databricks.labs.community_connector.source_simulator.specs.hubspot.handlers.objects import (
    corpus_table,
)


def _links(parent, to_type, corpus):
    """Links stored on a parent record under the target's corpus table name."""
    key = corpus_table(corpus, to_type) or to_type
    links = (parent.get("associations") or {}).get(key, parent.get(key, []))
    if isinstance(links, dict):
        links = links.get("results", [])
    return links


# Standard object names, their objectTypeIds, and the singular names HubSpot
# uses in NO_ASSOCIATIONS_FOUND messages and context (as observed in live
# responses; meetings are "meeting_event", custom objects use the schema name).
_STANDARD_TYPES = {
    "contacts": ("0-1", "contact"), "companies": ("0-2", "company"),
    "deals": ("0-3", "deal"), "tickets": ("0-5", "ticket"),
    "calls": ("0-48", "call"), "emails": ("0-49", "email"),
    "meetings": ("0-47", "meeting_event"), "tasks": ("0-27", "task"),
    "notes": ("0-46", "note"),
}
# HUBSPOT_DEFINED default typeIds, only those confirmed in HubSpot's
# associations v4 reference. Other standard pairs carry no type metadata
# unless the corpus link supplies typeId/category.
_HUBSPOT_DEFINED_TYPE_IDS = {
    ("contacts", "companies"): 279, ("contacts", "deals"): 4, ("contacts", "tickets"): 15,
}


def _identity(corpus, object_type):
    """Return ``(objectTypeId, singular name)`` for a route segment."""
    table = corpus_table(corpus, object_type)
    if table in _STANDARD_TYPES:
        return _STANDARD_TYPES[table]
    return object_type, table or object_type


def _association_types(corpus, from_type, to_type, link):
    """HubSpot associationTypes for one edge, without inventing type IDs."""
    if isinstance(link, dict) and "typeId" in link:
        return [{"category": link.get("category", "USER_DEFINED"), "typeId": link["typeId"],
                 "label": link.get("label"), "fromObjectTypeId": None, "toObjectTypeId": None}]
    pair = (corpus_table(corpus, from_type), corpus_table(corpus, to_type))
    if pair in _HUBSPOT_DEFINED_TYPE_IDS:
        category, type_id = "HUBSPOT_DEFINED", _HUBSPOT_DEFINED_TYPE_IDS[pair]
    else:
        from_id, to_id = _identity(corpus, from_type)[0], _identity(corpus, to_type)[0]
        schemas = corpus.get("schemas") or {}
        definitions = [
            definition
            for schema in (schemas.get("results", []) if isinstance(schemas, dict) else [])
            for definition in schema.get("associations", [])
            if definition.get("fromObjectTypeId") == from_id
            and definition.get("toObjectTypeId") == to_id
        ]
        if not definitions:
            return []
        category, type_id = "USER_DEFINED", int(definitions[0]["id"])
    return [{"category": category, "typeId": type_id, "label": None,
             "fromObjectTypeId": None, "toObjectTypeId": None}]


# Links per parent per page. HubSpot pages each parent's links on its own, so
# one batch can return a cursor for one parent and a final page for another.
ASSOCIATION_PAGE_SIZE = 500


def _page(links, after, limit):
    """Return one page of links and the cursor for the next page, if any."""
    start = int(after) if after is not None and str(after).isdigit() else 0
    end = start + limit
    return links[start:end], (str(end) if end < len(links) else None)


def _edges(corpus, from_type, to_type, links):
    edges = []
    for link in links:
        target = str(link["id"] if isinstance(link, dict) else link)
        edges.append({
            # HubSpot returns toObjectId as a JSON number.
            "toObjectId": int(target) if target.isdigit() else target,
            "associationTypes": _association_types(corpus, from_type, to_type, link),
        })
    return edges


def _no_associations_error(corpus, from_type, to_type, parent_id):
    from_name = _identity(corpus, from_type)[1]
    to_name = _identity(corpus, to_type)[1]
    return {
        "status": "error",
        "category": "OBJECT_NOT_FOUND",
        "subCategory": "crm.associations.NO_ASSOCIATIONS_FOUND",
        "message": f"No {to_name} is associated with {from_name} {parent_id}.",
        "context": {
            "fromObjectId": [parent_id],
            "fromObjectType": [from_name],
            "toObjectType": [to_name],
        },
    }


def _missing_parent_error(corpus, from_type, to_type, parent_id):
    from_name = _identity(corpus, from_type)[1]
    to_name = _identity(corpus, to_type)[1]
    return {
        "status": "error",
        "category": "OBJECT_NOT_FOUND",
        "message": f"{from_name} {parent_id} was not found.",
        "context": {
            "fromObjectId": [parent_id],
            "fromObjectType": [from_name],
            "toObjectType": [to_name],
        },
    }


def serve_associations(prep, spec, corpus):  # pylint: disable=unused-argument
    """POST /crm/associations/2026-09/{from}/{to}/batch/read, shaped like HubSpot.

    Linked parents appear in ``results``, paged per parent: an input ``after``
    resumes that parent, and ``paging.next.after`` is set while links remain.
    Each parent with no links gets its own
    NO_ASSOCIATIONS_FOUND error instead of an empty ``to`` list; any such
    error turns the response into HTTP 207 with ``numErrors``, and a batch
    where no parent is linked returns ``results: []``. Unknown or deleted
    parents also get an OBJECT_NOT_FOUND error so the connector can reconcile
    them against the object route. A fully linked batch is HTTP 200 without
    ``errors``.
    """
    match = re.search(r"/crm/associations/2026-09/([^/]+)/([^/]+)/batch/read", prep.url or "")
    if not match:
        return _build_response(prep, status=404, payload={"message": "unknown path"})
    from_type, to_type = match.groups()
    table = corpus_table(corpus, from_type)
    parents = {str(record["id"]): record for record in corpus.get(table) or []}
    results, errors = [], []
    for item in _parse_body(prep.body).get("inputs", []):
        parent_id = str(item["id"])
        if parent_id not in parents:
            errors.append(
                _missing_parent_error(corpus, from_type, to_type, parent_id)
            )
            continue
        links = _links(parents[parent_id], to_type, corpus)
        if not links:
            errors.append(_no_associations_error(corpus, from_type, to_type, parent_id))
            continue
        page, after = _page(links, item.get("after"), ASSOCIATION_PAGE_SIZE)
        result = {"from": {"id": parent_id}, "to": _edges(corpus, from_type, to_type, page)}
        if after is not None:
            result["paging"] = {"next": {"after": after}}
        results.append(result)
    payload = {
        "completedAt": "2024-01-01T00:00:00.020Z",
        "status": "COMPLETE",
        "startedAt": "2024-01-01T00:00:00.000Z",
        "results": results,
    }
    if not errors:
        return _build_response(prep, status=200, payload=payload)
    payload.update({"errors": errors, "numErrors": len(errors)})
    return _build_response(prep, status=207, payload=payload)


def _parent(corpus, from_type, parent_id):
    return next(
        (record for record in corpus.get(corpus_table(corpus, from_type)) or []
         if str(record.get("id")) == parent_id),
        None,
    )


def serve_association_pages(prep, spec, corpus):  # pylint: disable=unused-argument
    match = re.search(
        r"/crm/objects/2026-09/([^/]+)/([^/]+)/associations/([^/?]+)", prep.url or ""
    )
    if not match:
        return _build_response(prep, status=404, payload={"message": "unknown path"})
    from_type, parent_id, to_type = match.groups()
    parent = _parent(corpus, from_type, parent_id)
    if parent is None:
        return _build_response(prep, status=404, payload={"message": "parent not found"})
    query = parse_qs(urlparse(prep.url or "").query)
    limit = int((query.get("limit") or [ASSOCIATION_PAGE_SIZE])[0])
    page, after = _page(_links(parent, to_type, corpus), (query.get("after") or [None])[0], limit)
    paging = {"next": {"after": after}} if after is not None else {}
    results = _edges(corpus, from_type, to_type, page)
    return _build_response(prep, status=200, payload={"results": results, "paging": paging})


def serve_object(prep, spec, corpus):  # pylint: disable=unused-argument
    match = re.search(
        r"/crm/objects/2026-09/([^/]+)/([^/?]+)$", urlparse(prep.url or "").path
    )
    if not match:
        return _build_response(prep, status=404, payload={"message": "unknown path"})
    from_type, parent_id = match.groups()
    parent = _parent(corpus, from_type, parent_id)
    if parent is None:
        return _build_response(prep, status=404, payload={"message": "parent not found"})
    return _build_response(prep, status=200, payload=parent)
