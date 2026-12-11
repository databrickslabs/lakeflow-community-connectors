"""Serve HubSpot v3 object listings, including embedded associations."""

from urllib.parse import parse_qs, urlparse

from databricks.labs.community_connector.source_simulator.specs.hubspot.handlers import (
    associations,
)
from databricks.labs.community_connector.source_simulator.specs.hubspot.handlers.batch_read import (
    _build_response,
)
from databricks.labs.community_connector.source_simulator.specs.hubspot.handlers.objects import (
    _page,
    _unknown_type,
    corpus_table,
)


def serve_objects(prep, spec, corpus):  # pylint: disable=unused-argument
    """GET /crm/v3/objects/{type} for standard names and custom objectTypeIds.

    Honors ``archived``, ``limit``/``after`` paging and, like HubSpot, embeds
    ``associations=a,b`` as ``{"associations": {"a": {"results": [...]}}}``
    (omitting targets with no links).
    """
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
    return _build_response(prep, status=200, payload={"results": results, "paging": paging})
