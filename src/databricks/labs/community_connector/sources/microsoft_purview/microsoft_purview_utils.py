"""HTTP, retry, and pagination helpers for the Microsoft Purview connector.

The Unified Catalog Data Governance data-plane API exposes two pagination
models across the endpoints this connector uses:

* **``$skipToken`` continuation** (``/datagovernance/catalog/businessdomains``):
  the response carries an opaque continuation via a ``nextLink`` URL; the
  connector follows ``nextLink`` until it is absent.
* **``skip`` / ``top``** (``/datagovernance/catalog/dataProducts``,
  ``/datagovernance/catalog/terms``): verified live, these return
  ``{value, count}`` and **no** ``nextLink``, so the connector advances
  ``skip`` itself (``skip_top_paginate``). Following only ``nextLink`` here
  reads just the first page and silently truncates at ``top`` records.

Both list shapes wrap records in a ``value`` array. ``next_link_paginate``
handles the ``nextLink`` continuation; ``skip_top_paginate`` handles
``skip``/``top`` (and still follows a ``nextLink`` if one is ever returned).
The Data Quality "for asset DQ" asset list pages differently, by a
``continuationToken`` sent back as a query parameter (``token_paginate``).
Every page must hold its records in a list (``page_records``).

All requests carry an explicit ``timeout`` and retry on 429/5xx with
exponential backoff (honouring ``Retry-After`` when present).
"""

import json
import time
from typing import Any, Iterator
from urllib.parse import urlsplit

import requests
from pyspark.sql.types import ArrayType, StructType

from databricks.labs.community_connector.sources.microsoft_purview.microsoft_purview_schemas import (  # pylint: disable=line-too-long
    INITIAL_BACKOFF,
    MAX_RETRIES,
    RETRIABLE_STATUS_CODES,
)

DEFAULT_TIMEOUT = 30  # seconds
AUTH_HINT = "the needed role"
DQ_AUTH_HINT = "a Data Quality role on the governance domain"


def request_with_retry(
    session: requests.Session,
    url: str,
    params: dict[str, str] | None = None,
    timeout: int = DEFAULT_TIMEOUT,
) -> requests.Response:
    """Issue a GET with exponential backoff on retriable status codes.

    Honors the ``Retry-After`` header when present, otherwise doubles the
    backoff (1, 2, 4, 8, 16 s). Always passes an explicit ``timeout``.
    """
    backoff = INITIAL_BACKOFF
    resp = None
    for attempt in range(MAX_RETRIES):
        resp = session.get(url, params=params, timeout=timeout)
        if resp.status_code not in RETRIABLE_STATUS_CODES:
            return resp

        if attempt < MAX_RETRIES - 1:
            retry_after = resp.headers.get("Retry-After")
            try:
                wait = float(retry_after) if retry_after else backoff
            except (TypeError, ValueError):
                wait = backoff
            time.sleep(wait)
            backoff *= 2

    return resp


def api_get(
    session: requests.Session,
    url: str,
    params: dict[str, str] | None,
    label: str,
    timeout: int = DEFAULT_TIMEOUT,
    missing_ok: bool = False,
    auth_hint: str = AUTH_HINT,
) -> Any:
    """GET and return parsed JSON, raising RuntimeError on non-200 responses.

    With ``missing_ok``, a 404 whose body has an ``error.code`` ending in
    ``NotFoundError`` returns ``None``: live, the Data Quality API answers
    ``DataQualityNotFoundError`` for an asset with no run yet, and the catalog
    ``DataCatalogNotFoundError`` for a deleted data asset. Any other 404 (live,
    a wrong route answers with an empty body) raises, because reading it as
    empty would delete a snapshot's rows. A 200 whose JSON body is ``null``
    raises too, so ``None`` always means a recognized "not found". Every error
    names the URL, without its query string. A 401 or 403 says
    the token may lack ``auth_hint``; the ``dq_*`` calls pass ``DQ_AUTH_HINT``.
    """
    response = request_with_retry(session, url, params, timeout=timeout)
    if missing_ok and response.status_code == 404:
        if _not_found_code(response).endswith("NotFoundError"):
            return None
        raise RuntimeError(
            f"Microsoft Purview API error for {label}: 404 from {_without_query(url)}. "
            "The response has no NotFoundError code, so the route may be wrong. "
            f"{response.text}"
        )
    if response.status_code in (401, 403):
        raise RuntimeError(
            f"Microsoft Purview API error for {label}: {response.status_code} from "
            f"{_without_query(url)}. The token may have expired or "
            f"may lack {auth_hint}. {response.text}"
        )
    if response.status_code != 200:
        raise RuntimeError(
            f"Microsoft Purview API error for {label}: {response.status_code} from "
            f"{_without_query(url)}. {response.text}"
        )
    body = response.json()
    if body is None:
        # None is reserved for a recognized "not found" 404; a null body read
        # the same way would empty a snapshot.
        raise RuntimeError(
            f"Microsoft Purview API returned a null body for {label} from {_without_query(url)}."
        )
    return body


def _without_query(url: str) -> str:
    """The URL without its query string, for error messages."""
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}{parts.path}"


def _not_found_code(response: requests.Response) -> str:
    """``error.code`` of a JSON error body, or ``""`` for any other body."""
    try:
        body = response.json()
    except ValueError:
        return ""
    error = body.get("error") if isinstance(body, dict) else None
    code = error.get("code") if isinstance(error, dict) else None
    return code if isinstance(code, str) else ""


def page_records(body: Any, records_key: str | None, label: str) -> list:
    """The records of a page: ``body[records_key]``, or ``body`` itself when
    ``records_key`` is None. Raises unless that is a list, so a response shape
    the connector doesn't know fails the read instead of reading as empty."""
    if records_key is None:
        records = body
    else:
        records = body.get(records_key) if isinstance(body, dict) else None
    if not isinstance(records, list):
        found = sorted(body) if isinstance(body, dict) else type(body).__name__
        raise RuntimeError(
            f"Microsoft Purview API returned an unrecognized {label} response: expected "
            f"a list{f' under {records_key!r}' if records_key else ''}, got {found}"
        )
    return records


def next_link_paginate(
    session: requests.Session,
    url: str,
    params: dict[str, str],
    label: str,
    records_key: str = "value",
    *,
    timeout: int = DEFAULT_TIMEOUT,
) -> Iterator[dict[str, Any]]:
    """Yield records from a ``nextLink``-paginated Unified Catalog endpoint.

    The first request uses ``url`` + ``params``; every subsequent page follows
    the absolute ``nextLink`` URL from the previous ``PagedX`` body (which
    already embeds ``api-version``, ``$skipToken``/``skip``, and any filters),
    so ``params`` is only applied to the first call. Stops when ``nextLink`` is
    absent. An empty page with a ``nextLink`` is followed (the link, not the
    page, says whether more records exist); a ``nextLink`` already followed
    raises instead of looping.

    Used for ``businessdomains`` (``$skipToken`` continuation), read by the
    ``business_domains`` table and by the domain walk of the ``dq_*`` tables,
    and for ``dataProducts/{id}/relationships``, a data product's data assets
    for the ``dq_*`` tables. Both share the ``{value, nextLink}`` envelope.
    """
    page_params: dict[str, str] | None = dict(params)
    next_url: str | None = url
    seen: set[str] = set()
    while next_url:
        body = api_get(session, next_url, page_params, label, timeout=timeout)
        yield from page_records(body, records_key, label)

        next_url = body.get("nextLink")
        # nextLink is a fully-formed absolute URL; don't re-apply query params.
        page_params = None
        if next_url in seen:
            raise RuntimeError(f"Microsoft Purview API repeated the nextLink for {label}")
        seen.add(next_url)


def skip_top_paginate(
    session: requests.Session,
    url: str,
    params: dict[str, str],
    label: str,
    records_key: str = "value",
    *,
    timeout: int = DEFAULT_TIMEOUT,
) -> Iterator[dict[str, Any]]:
    """Yield records from a ``skip`` / ``top`` paginated Unified Catalog endpoint.

    Live behaviour (verified against a Purview tenant): ``dataProducts`` and
    ``terms`` return ``{value, count}`` and **no** ``nextLink`` — the caller
    pages by advancing ``skip``. ``params`` must already carry ``top``.

    * ``skip`` advances by the number of records actually returned (not by
      ``top``), so a server that caps ``top`` below the requested size still
      pages correctly instead of stopping early.
    * Stops on an empty page without a ``nextLink``, or once ``skip`` reaches
      ``count`` when the response reports it.
    * If a response ever does carry a ``nextLink``, it is followed instead
      (it already embeds ``skip``/``top``), so the helper works with either
      continuation shape. A ``nextLink`` already followed raises.
    * Guard: if a page repeats the previous page record for record (a server
      ignoring ``skip``), raise rather than loop forever re-reading it or end
      the read early as if the collection were complete. Records are compared
      whole: pages with the same IDs but other data are read on.
    """
    skip = 0
    prev_batch: list[Any] | None = None
    next_url: str | None = None
    seen: set[str] = set()
    while True:
        if next_url:
            body = api_get(session, next_url, None, label, timeout=timeout)
        else:
            page_params = dict(params)
            page_params["skip"] = str(skip)
            body = api_get(session, url, page_params, label, timeout=timeout)

        batch = page_records(body, records_key, label)
        next_url = body.get("nextLink") or None
        if next_url in seen:
            raise RuntimeError(f"Microsoft Purview API repeated the nextLink for {label}")
        if next_url:
            seen.add(next_url)
        if not batch:
            if next_url:
                continue
            return
        if batch == prev_batch:
            raise RuntimeError(
                f"Microsoft Purview API repeated the previous page for {label}; "
                "the server may be ignoring skip"
            )
        prev_batch = batch

        yield from batch
        skip += len(batch)

        if next_url:
            continue
        count = body.get("count")
        if isinstance(count, int) and skip >= count:
            return


def token_paginate(
    session: requests.Session,
    url: str,
    params: dict[str, str],
    label: str,
    records_key: str = "response",
    token_key: str = "continuationToken",
    *,
    timeout: int = DEFAULT_TIMEOUT,
    auth_hint: str = AUTH_HINT,
) -> Iterator[dict[str, Any]]:
    """Yield records from an endpoint paged by a continuation token.

    The live Data Quality asset list answers ``{"continuationToken": ...,
    "response": [...]}``. The token goes back as the ``continuationToken``
    query parameter with the original ``params``; paging ends at a null or
    empty token. A token already sent raises instead of looping.
    """
    page_params = dict(params)
    seen: set[str] = set()
    while True:
        body = api_get(session, url, page_params, label, timeout=timeout, auth_hint=auth_hint)
        yield from page_records(body, records_key, label)
        token = body.get(token_key)
        if not token:
            return
        if token in seen:
            raise RuntimeError(f"Microsoft Purview API repeated the {token_key} for {label}")
        seen.add(token)
        page_params = dict(params, **{token_key: token})


def json_text(value: Any) -> str | None:
    """A JSON column's value: None (SQL null) for an absent or None value, and
    the JSON text of any other value, ``{}`` included."""
    return None if value is None else json.dumps(value, sort_keys=True)


def type_properties_columns(value: Any) -> dict[str, Any]:
    """``typeProperties`` of a DQ rule as a JSON string, plus its common keys.

    ``column``/``columns`` are ``{type, value}`` objects, kept as names.
    """
    props = value if isinstance(value, dict) else {}
    column = props.get("column")
    columns = props.get("columns")
    return {
        "typeProperties": json_text(value),
        "column": column.get("value") if isinstance(column, dict) else None,
        "columns": (
            [c.get("value") for c in columns if isinstance(c, dict)]
            if isinstance(columns, list)
            else None
        ),
        "condition": props.get("condition"),
        "pattern": props.get("pattern"),
    }


def empty_structs_to_none(record: dict[str, Any], schema: Any) -> dict[str, Any]:
    """Replace empty objects in struct-typed fields with None, per ``schema``.

    Purview can return ``{}`` for an object field with nothing in it (seen:
    ``additionalProperties`` on a data product with no data assets). The
    framework rejects an empty dict for a StructType ("field in StructType
    cannot be an empty dict"), which aborts the whole pipeline, so these become
    None. Walks nested structs and arrays of structs; fields not in the record
    are left alone.
    """
    for field in schema.fields:
        if field.name in record:
            record[field.name] = _clean_struct_value(record[field.name], field.dataType)
    return record


def _clean_struct_value(value: Any, data_type: Any) -> Any:
    if isinstance(data_type, StructType):
        if not isinstance(value, dict):
            return value
        if not value:
            return None
        return {
            k: (_clean_struct_value(v, data_type[k].dataType) if k in data_type.names else v)
            for k, v in value.items()
        }
    if isinstance(data_type, ArrayType) and isinstance(value, list):
        return [_clean_struct_value(v, data_type.elementType) for v in value]
    return value


def normalize_contacts(value: Any) -> dict[str, Any] | None:
    """Normalize a ``ContactsMap`` to the declared struct shape.

    Keeps only the declared roles (``owner`` / ``expert`` / ``databaseAdmin``)
    and coerces each contact to ``{id, description}`` so unexpected API keys
    don't break schema coercion. Returns ``None`` for an absent/empty map so
    the field maps cleanly onto the nullable struct.
    """
    if not isinstance(value, dict) or not value:
        return None
    out: dict[str, Any] = {}
    for role in ("owner", "expert", "databaseAdmin"):
        entries = value.get(role)
        if isinstance(entries, list):
            out[role] = [
                {"id": c.get("id"), "description": c.get("description")}
                for c in entries
                if isinstance(c, dict)
            ]
        else:
            out[role] = None
    return out
