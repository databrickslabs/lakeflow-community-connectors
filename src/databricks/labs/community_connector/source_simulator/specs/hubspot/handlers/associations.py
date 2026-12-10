"""Serve complete association batches from the selected parent corpus."""

import re
from urllib.parse import urlparse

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


def serve_associations(prep, spec, corpus):  # pylint: disable=unused-argument
    match = re.search(r"/crm/associations/2026-09/([^/]+)/([^/]+)/batch/read", prep.url or "")
    if not match:
        return _build_response(prep, status=404, payload={"message": "unknown path"})
    from_type, to_type = match.groups()
    table = corpus_table(corpus, from_type)
    parents = {str(record["id"]): record for record in corpus.get(table) or []}
    results = []
    for item in _parse_body(prep.body).get("inputs", []):
        parent_id = str(item["id"])
        if parent_id not in parents:
            continue
        links = _links(parents[parent_id], to_type, corpus)
        targets = [
            {"toObjectId": str(link["id"] if isinstance(link, dict) else link)}
            for link in links
        ]
        results.append({"from": {"id": parent_id}, "to": targets})
    return _build_response(prep, status=200, payload={"status": "COMPLETE", "results": results})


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
    links = _links(parent, to_type, corpus)
    results = [
        {
            "toObjectId": str(link["id"] if isinstance(link, dict) else link),
            "associationTypes": [],
        }
        for link in links
    ]
    return _build_response(prep, status=200, payload={"results": results, "paging": {}})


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
