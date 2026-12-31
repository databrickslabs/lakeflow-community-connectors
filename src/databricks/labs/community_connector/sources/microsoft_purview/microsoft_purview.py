"""Microsoft Purview connector (read-only).

Ingests governed business metadata from the Microsoft Purview **Unified
Catalog Data Governance** REST API (data plane,
``api-version=2026-03-20-preview``, public preview) into Unity Catalog.
Implements the standard ``LakeflowConnect`` interface (single-driver reads).

Why not ``SupportsPartitionedStream``?
    The partitioned-stream pattern exists to parallelise **server-side
    time-range** queries (``since``/``until``) across executors. The Unified
    Catalog list endpoints this connector uses
    (``/datagovernance/catalog/businessdomains``, ``.../dataProducts``,
    ``.../terms``) accept only ``skip`` / ``top`` / ``orderBy`` / ``$skipToken``
    — there is **no server-side ``lastModifiedAt`` range filter**. Time-window
    partitioning would force every executor to full-scan the whole collection
    and filter client-side, multiplying total work by the number of partitions
    for no benefit. This is the same situation as the Collibra connector; the
    standard single-driver path with client-side incremental filtering is the
    correct fit here. (The older Atlas Data Map ``/search/query`` endpoint does
    support a server-side ``updateTime`` filter, but this connector targets the
    newer Unified Catalog governance surface per the connector design.)

Auth (m2m OAuth, offloaded to Unity Catalog):
    Purview data-plane APIs use Azure Entra ID (formerly Azure AD) OAuth 2.0
    client-credentials against ``https://login.microsoftonline.com/{tenant_id}``
    with scope ``https://purview.azure.net/.default``. The UC COMMUNITY
    connection runs the token exchange and refresh server-side and injects a
    fresh bearer token as ``access_token`` at query time; the connector simply
    sends ``Authorization: Bearer {access_token}`` and never holds the client
    secret or runs the token flow itself. A ``token`` fallback is accepted for
    ad-hoc / personal-token use.

Incremental model:
    ``data_products`` and ``terms`` are ``cdc`` on the
    ``systemData.lastModifiedAt`` cursor (ISO-8601 UTC date-time string,
    compared as a parsed timestamp, not as text). The Unified Catalog list endpoints do not
    accept a server-side modified-since filter, and they can't sort by the
    cursor: live on 2026-12-17, ``orderBy=systemData/lastModifiedAt`` answered
    400 ``Invalid sorter field`` (sorters: ``name``, ``status``, ``assetCount``
    on data products, ``name`` on terms). So the cursor is applied CLIENT-SIDE
    and the connector drains the full collection per run rather than
    truncating by count on an unordered slice, and ``max_records_per_batch``
    can't be honored as a server-side cap. An init-time upper bound
    (``self._init_ts``) caps the returned cursor so a Trigger.AvailableNow
    microbatch terminates. ``business_domains`` is a ``snapshot`` (low-volume
    governance taxonomy).

Data quality tables (opt-in, ``include_data_quality``; Purview Data Quality
API ``2026-01-12-preview``):
    ``dq_assets``, ``dq_rules`` and ``dq_rule_results`` are snapshots read per
    business domain, its subdomains included. The table option
    ``root_domain_ids`` takes one or more comma-separated root domains, each
    read with its subdomains. ``domain_id`` is the API's single ``domainId``
    filter on ``data_products`` and ``terms``, and fails on the ``dq_*``
    tables. Two paths per domain:

    * Data products: each product of the domain, its data assets (catalog
      relationships), then ``.../data-products/{p}/data-assets/{a}/rules`` and
      ``/snapshots`` with the catalog data asset ID. Rules made in the Purview
      portal are stored here.
    * Domain ("for asset DQ"): the domain's assets outside any data product
      (``.../business-domains/{d}/assets``, paged by ``continuationToken``),
      then ``.../data-assets/{a}/rules`` and ``/snapshots``.

    Rows are deduplicated on the primary key. Live, an asset with no rules
    answers ``200 []``, so a rules 404 fails the read. A 404 counts as "not
    found" only with an ``error.code`` ending in ``NotFoundError``: no run yet
    on a snapshots call (no rows), or a deleted data asset on a product asset's
    catalog lookup (a null ``fqn``). Any other 404, such as a wrong route's
    empty body, fails the read.
"""

import hashlib
import json
import logging
import re
from collections import Counter
from datetime import datetime, timezone
from typing import Any, Iterator
from urllib.parse import quote

import requests
from pyspark.sql.types import ArrayType, MapType, StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.microsoft_purview.microsoft_purview_schemas import (  # pylint: disable=line-too-long
    API_VERSION,
    DEFAULT_ENDPOINT,
    DEFAULT_PAGE_SIZE,
    DQ_API_VERSION,
    DQ_SCOPE,
    DQ_TABLES,
    MAX_PAGE_SIZE,
    STANDALONE_DATA_PRODUCT_ID,
    SUPPORTED_TABLES,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)
from databricks.labs.community_connector.sources.microsoft_purview.microsoft_purview_utils import (  # pylint: disable=line-too-long
    DQ_AUTH_HINT,
    api_get,
    empty_structs_to_none,
    json_text,
    next_link_paginate,
    normalize_contacts,
    page_records,
    skip_top_paginate,
    token_paginate,
    type_properties_columns,
)

_LOG = logging.getLogger(__name__)

# The connector version, kept in the source (not only pyproject.toml) so it
# survives being copied into a workspace or merged into a single file, where
# package metadata isn't available. Must equal `version` in pyproject.toml; a
# unit test enforces that. Answers "which version is my pipeline running?"
CONNECTOR_VERSION = "1.1.1"


# ISO-8601 date-time split into (up-to-seconds, fraction, zone). Purview emits
# 100-ns precision (7 fractional digits) with a trailing 'Z'.
_ISO_TS = re.compile(
    r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d+))?([Zz]|[+-]\d{2}:\d{2})?$"
)

# Catalog path prefixes (relative to the data-plane endpoint).
_CATALOG_BASE = "/datagovernance/catalog"
_DQ_BASE = "/datagovernance/quality/business-domains"
_DQ_OPTION = "include_data_quality"
_DOMAIN_OPTION = "domain_id"
_ROOTS_OPTION = "root_domain_ids"
_RULE_FIELDS = ("id", "name", "description", "type", "status")
_RESULT_FIELDS = "id name totalRows passedRows failedRows emptyRows miscastRows score".split()


def _enabled(value: Any) -> bool:
    return str(value or "").strip().lower() == "true"


def _domain_roots(value: Any) -> list[str]:
    """``root_domain_ids`` of a ``dq_*`` table: one or more comma-separated domain
    IDs, trimmed, empty items skipped, each once. None and "" mean every domain."""
    if value is None or str(value) == "":
        return []
    roots = list(dict.fromkeys(p.strip() for p in str(value).split(",") if p.strip()))
    if not roots:
        raise ValueError(f"{_ROOTS_OPTION} has no domain ID: {value!r}")
    return roots


def _require_id(raw: dict[str, Any], table_name: str, url: str) -> None:
    """Microsoft's reference doesn't mark ``id`` as required on a rule or a
    snapshot result. A record without one would get a null primary key, so it
    raises, naming the table and the URL (built without a query string)."""
    if not raw.get("id"):
        raise RuntimeError(
            f"Microsoft Purview API returned a {table_name} record with no id from {url}."
        )


def _single_domain(value: str) -> str:
    """``domain_id`` of ``data_products`` or ``terms``, sent as is: the API's
    ``domainId`` filter takes one value, so a comma raises."""
    if "," in value:
        raise ValueError(
            f"{_DOMAIN_OPTION} takes one domain ID on data_products and terms, got "
            f"{value!r}; to read several domains with their subdomains, use "
            f"{_ROOTS_OPTION} on the dq_* tables"
        )
    return value

# Optional offset key: {id: fingerprint} of records emitted without a
# parseable systemData.lastModifiedAt, so each lands once and again only when
# its content changes. Absent from offsets that never needed it, including
# every offset saved by 1.0.2.
_UNCURSORED_ROWS = "uncursored_rows"


def _fingerprint(record: dict, schema: StructType | None = None) -> str:
    """Short, stable hash of a record as it lands in the table, to notice an
    edit to a record that has no usable cursor. With ``schema``, only the
    schema's fields are hashed (nested structs too), so a field that isn't
    stored, such as ``etag``, can't change it."""
    stored = _project(record, schema) if schema is not None else record
    return hashlib.sha256(json.dumps(stored, sort_keys=True, default=str).encode()).hexdigest()[:16]


def _project(value: Any, data_type: Any) -> Any:
    """Keep only the parts of ``value`` that ``data_type`` stores."""
    if isinstance(data_type, StructType):
        if not isinstance(value, dict):
            return value
        return {f.name: _project(value.get(f.name), f.dataType) for f in data_type.fields}
    if isinstance(data_type, ArrayType) and isinstance(value, list):
        return [_project(v, data_type.elementType) for v in value]
    if isinstance(data_type, MapType) and isinstance(value, dict):
        return {k: _project(v, data_type.valueType) for k, v in value.items()}
    return value


class MicrosoftPurviewLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for the Purview Unified Catalog API."""

    # The connector is constructed many times per run (per table and batch),
    # so the version is logged once per process rather than on every init.
    _version_logged = False

    def __init__(self, options: dict[str, str]) -> None:
        """Initialize the Microsoft Purview connector.

        Expected options:
            - tenant_id: Azure Entra (AAD) tenant ID/GUID. Used for row
              disambiguation and (server-side, by UC) as the token-endpoint
              interpolation value. Required.
            - endpoint: Unified Catalog data-plane base URL. Defaults to the
              shared ``https://api.purview-service.microsoft.com``.
            - access_token: OAuth 2.0 bearer token, minted and injected by the
              UC COMMUNITY connection (m2m / client-credentials).
            - token: personal/API token fallback used the same way as
              ``access_token`` (``Authorization: Bearer``) for ad-hoc use.
            - page_size: ``top`` page size for skip/top-paginated endpoints.
            - include_data_quality: ``"true"`` enables the ``dq_*`` tables,
              which read the Purview Data Quality API (preview).
        """
        super().__init__(options)
        if not MicrosoftPurviewLakeflowConnect._version_logged:
            _LOG.info("Microsoft Purview connector version %s", CONNECTOR_VERSION)
            MicrosoftPurviewLakeflowConnect._version_logged = True

        self.tenant_id = options.get("tenant_id") or options.get("account")
        if not self.tenant_id:
            raise ValueError(
                "Microsoft Purview connector requires 'tenant_id' (Azure "
                "Entra tenant ID)"
            )

        endpoint = options.get("endpoint") or DEFAULT_ENDPOINT
        self.endpoint = endpoint.rstrip("/")
        self._include_dq = _enabled(options.get(_DQ_OPTION))

        try:
            self._page_size = max(
                1,
                min(
                    MAX_PAGE_SIZE,
                    int(options.get("page_size") or DEFAULT_PAGE_SIZE),
                ),
            )
        except (TypeError, ValueError):
            self._page_size = DEFAULT_PAGE_SIZE

        self._session = requests.Session()
        self._session.headers.update({"Accept": "application/json"})
        self._configure_auth(options)

        # Cap incremental cursors at init time so a single Trigger.AvailableNow
        # run only drains data that existed when the connector started; data
        # modified after this point is picked up by the next trigger with a
        # fresh _init_ts. This is the termination guard. Kept as an ISO-8601 UTC
        # string; the incremental engine parses it and the cursor to datetimes
        # before comparing (see _parse_ts).
        self._init_ts = datetime.now(timezone.utc).isoformat()

    def _configure_auth(self, options: dict[str, str]) -> None:
        """Set the Bearer auth header from the injected token.

        ``access_token`` (OAuth m2m, UC-injected) takes precedence; ``token``
        is an equivalent personal-token fallback. The connector never runs the
        OAuth client-credentials exchange itself — that is offloaded to Unity
        Catalog, mirroring the Azure DevOps ``service_principal`` model.
        """
        access_token = options.get("access_token") or options.get("token")
        if not access_token:
            raise ValueError(
                "Microsoft Purview connector requires 'access_token' (OAuth "
                "m2m bearer token, injected by the UC connection) or 'token'"
            )
        self._session.headers["Authorization"] = f"Bearer {access_token}"

    # ------------------------------------------------------------------ #
    # Interface methods
    # ------------------------------------------------------------------ #

    def list_tables(self) -> list[str]:
        return [t for t in SUPPORTED_TABLES if self._include_dq or t not in DQ_TABLES]

    def get_table_schema(
        self, table_name: str, table_options: dict[str, str]
    ) -> StructType:
        self._validate_table(table_name)
        return TABLE_SCHEMAS[table_name]

    def read_table_metadata(
        self, table_name: str, table_options: dict[str, str]
    ) -> dict:
        self._validate_table(table_name)
        return dict(TABLE_METADATA[table_name])

    def read_table(
        self,
        table_name: str,
        start_offset: dict,
        table_options: dict[str, str],
    ) -> tuple[Iterator[dict], dict]:
        self._validate_table(table_name)
        if table_name == "business_domains":
            return self._read_business_domains(table_options)
        if table_name == "data_products":
            return self._read_data_products(start_offset, table_options)
        if table_name == "terms":
            return self._read_terms(start_offset, table_options)
        if table_name in DQ_TABLES:
            if not self._include_dq:
                raise ValueError(
                    f"{table_name} reads the Purview Data Quality API, which is in preview; "
                    f"set the connection option {_DQ_OPTION} to 'true' to enable it"
                )
            return self._read_dq(table_name, table_options)
        raise ValueError(f"Unsupported table: {table_name!r}")

    # ------------------------------------------------------------------ #
    # Table readers
    # ------------------------------------------------------------------ #

    def _read_business_domains(
        self, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read business (governance) domains as a snapshot.

        The businessdomains endpoint paginates via a ``$skipToken`` embedded in
        ``nextLink``; ``next_link_paginate`` follows it transparently.
        """
        params = {"api-version": API_VERSION}
        if table_options.get("write_only"):
            params["writeOnly"] = table_options["write_only"]

        url = f"{self.endpoint}{_CATALOG_BASE}/businessdomains"
        records: list[dict[str, Any]] = []
        for raw in next_link_paginate(self._session, url, params, "business_domains"):
            records.append(self._shape_business_domain(raw))
        return iter(records), {}

    def _read_data_products(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read data products incrementally on ``systemData.lastModifiedAt``.

        Paginated by advancing ``skip`` (``top`` = page size); the endpoint
        returns ``count`` but no ``nextLink`` — see ``skip_top_paginate``. Optional
        ``domain_id`` scopes to a single governance domain.
        """
        params = {"api-version": API_VERSION, "top": str(self._page_size)}
        if table_options.get("domain_id"):
            params["domainId"] = _single_domain(table_options["domain_id"])
        if table_options.get("order_by"):
            params["orderBy"] = table_options["order_by"]

        url = f"{self.endpoint}{_CATALOG_BASE}/dataProducts"
        record_iter = skip_top_paginate(self._session, url, params, "data_products")
        return self._incremental_from_iter(
            record_iter, start_offset, transform=self._shape_data_product, label="data_products"
        )

    def _read_terms(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read glossary terms incrementally on ``systemData.lastModifiedAt``.

        Paginated by advancing ``skip`` (``top`` = page size); the endpoint
        returns ``count`` but no ``nextLink`` — see ``skip_top_paginate``. Optional
        ``domain_id`` / ``parent_id`` / ``keyword`` narrow the extract.
        """
        params = {"api-version": API_VERSION, "top": str(self._page_size)}
        if table_options.get("domain_id"):
            params["domainId"] = _single_domain(table_options["domain_id"])
        if table_options.get("parent_id"):
            params["parentId"] = table_options["parent_id"]
        if table_options.get("keyword"):
            params["keyword"] = table_options["keyword"]
        if table_options.get("order_by"):
            params["orderBy"] = table_options["order_by"]

        url = f"{self.endpoint}{_CATALOG_BASE}/terms"
        record_iter = skip_top_paginate(self._session, url, params, "terms")
        return self._incremental_from_iter(
            record_iter, start_offset, transform=self._shape_term, label="terms"
        )

    # ------------------------------------------------------------------ #
    # Data quality readers
    # ------------------------------------------------------------------ #

    def _read_dq(
        self, table_name: str, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read a DQ table as a snapshot. The options are checked here, before any
        request; the rows are read as the iterator is consumed."""
        if _DOMAIN_OPTION in table_options:
            # domain_id is one exact ID on data_products and terms; the dq_* tables
            # read whole subtrees, so they take their own option.
            raise ValueError(
                f"{_DOMAIN_OPTION} is not an option of {table_name}; use {_ROOTS_OPTION}, "
                "one or more comma-separated domain IDs, each read with its subdomains"
            )
        roots = _domain_roots(table_options.get(_ROOTS_OPTION))
        return self._dq_records(table_name, roots), {}

    def _dq_records(self, table_name: str, roots: list[str]) -> Iterator[dict[str, Any]]:
        """Yield each row as it is read, one per primary key; each scope once. Only
        the primary keys are kept, and the summary is logged at the end."""
        keys = TABLE_METADATA[table_name]["primary_keys"]
        row_keys: set[tuple] = set()
        seen: set[tuple] = set()
        fqns: dict[str, str | None] = {}  # catalog asset ID -> fqn, for this read only
        counts: Counter = Counter()
        for scope in self._dq_scopes(roots, counts):
            scope_key = tuple(scope[k] for k in DQ_SCOPE)
            if scope_key in seen:
                continue
            seen.add(scope_key)
            counts["assets"] += 1
            for rec in self._dq_rows(table_name, scope, fqns, counts):
                row_key = tuple(rec[k] for k in keys)
                if row_key not in row_keys:
                    row_keys.add(row_key)
                    yield rec
        _LOG.info(
            "Microsoft Purview %s: root_domain_ids=%s domains=%d data_products=%d assets=%d "
            "not_found=%d rows=%d",
            table_name,
            ",".join(roots) or "all",
            counts["domains"],
            counts["products"],
            counts["assets"],
            counts["not_found"],
            len(row_keys),
        )

    def _dq_rows(
        self,
        table_name: str,
        scope: dict[str, Any],
        fqns: dict[str, str | None],
        counts: Counter,
    ) -> Iterator[dict[str, Any]]:
        ids = {k: scope[k] for k in DQ_SCOPE}
        if table_name == "dq_assets":
            # Only a product scope's assetId is a catalog asset ID; a standalone
            # scope carries the fqn from the DQ asset list. Several data products
            # can link the same asset, so each is looked up once.
            if scope["kind"] == "product":
                if scope["assetId"] not in fqns:
                    fqns[scope["assetId"]] = self._catalog_fqn(scope["assetId"], counts)
                fqn = fqns[scope["assetId"]]
            else:
                fqn = scope["fqn"]
            yield {**ids, "fqn": fqn, "purview_tenant_id": self.tenant_id}
            return
        leaf = "rules" if table_name == "dq_rules" else "snapshots"
        url = f"{scope['url']}/{leaf}"
        body = api_get(
            self._session,
            url,
            scope["params"],
            f"dq_{leaf}",
            missing_ok=(leaf == "snapshots"),
            auth_hint=DQ_AUTH_HINT,
        )
        if body is None:  # snapshots 404: no run yet
            counts["not_found"] += 1
            return
        if table_name == "dq_rules":
            for raw in page_records(body, None, "dq_rules"):
                _require_id(raw, table_name, url)
                yield {
                    **ids,
                    **{k: raw.get(k) for k in _RULE_FIELDS},
                    **type_properties_columns(raw.get("typeProperties")),
                    "filters": json_text(raw.get("filters")),
                    "threshold": json_text(raw.get("threshold")),
                    "rule_json": json_text(raw),
                    "purview_tenant_id": self.tenant_id,
                }
            return
        # The records first: page_records raises on a body that isn't a dict.
        results = page_records(body, "rules", "dq_snapshots")
        job = body.get("job")
        for raw in results:
            _require_id(raw, table_name, url)
            yield {
                **ids,
                **{k: raw.get(k) for k in _RESULT_FIELDS},
                "assetScore": body.get("assetScore"),
                "jobId": job.get("jobId") if isinstance(job, dict) else None,
                "purview_tenant_id": self.tenant_id,
            }

    def _dq_scopes(self, roots: list[str], counts: Counter) -> Iterator[dict[str, Any]]:
        """Yield one scope per data asset: each domain's data products first, then
        the domain's assets outside any data product. ``kind`` is ``"product"`` or
        ``"standalone"``; only a standalone scope has ``fqn``. Counts domains and
        products."""
        seen_products: set[str] = set()
        dq_params = {"api-version": DQ_API_VERSION}
        domains = self._dq_domains(roots)
        counts["domains"] = len(domains)
        for domain in domains:
            params = {"api-version": API_VERSION, "top": str(self._page_size), "domainId": domain}
            url = f"{self.endpoint}{_CATALOG_BASE}/dataProducts"
            for product in skip_top_paginate(self._session, url, params, "data_products"):
                pid, pdomain = product.get("id"), product.get("domain") or domain
                if not pid or pid in seen_products:
                    continue
                seen_products.add(pid)
                counts["products"] += 1
                rel_url = f"{url}/{quote(pid, safe='')}/relationships"
                rel_params = {"api-version": API_VERSION, "entityType": "DATAASSET"}
                for rel in next_link_paginate(
                    self._session, rel_url, rel_params, "data_product_assets"
                ):
                    if rel.get("entityId"):
                        yield {
                            "kind": "product",
                            "businessDomainId": pdomain,
                            "dataProductId": pid,
                            "assetId": rel["entityId"],
                            "params": dq_params,
                            "url": f"{self.endpoint}{_DQ_BASE}/{quote(pdomain, safe='')}"
                            f"/data-products/{quote(pid, safe='')}"
                            f"/data-assets/{quote(rel['entityId'], safe='')}",
                        }
            standalone = dict(dq_params, dataProductId=STANDALONE_DATA_PRODUCT_ID)
            assets_url = f"{self.endpoint}{_DQ_BASE}/{quote(domain, safe='')}/assets"
            for raw in token_paginate(
                self._session, assets_url, standalone, "dq_assets", auth_hint=DQ_AUTH_HINT
            ):
                if raw.get("assetId"):
                    yield {
                        "kind": "standalone",
                        "businessDomainId": domain,
                        "dataProductId": STANDALONE_DATA_PRODUCT_ID,
                        "assetId": raw["assetId"],
                        "fqn": raw.get("fqn"),
                        "params": standalone,
                        "url": f"{self.endpoint}{_DQ_BASE}/{quote(domain, safe='')}"
                        f"/data-assets/{quote(raw['assetId'], safe='')}",
                    }

    def _dq_domains(self, roots: list[str]) -> list[str]:
        """Every business domain, or each root and the subdomains below it, in
        the order given and each domain once (data products made in a subdomain
        are listed only under it). An unknown root raises."""
        url = f"{self.endpoint}{_CATALOG_BASE}/businessdomains"
        domains = list(
            next_link_paginate(self._session, url, {"api-version": API_VERSION}, "business_domains")
        )
        if not roots:
            return [d["id"] for d in domains if d.get("id")]
        unknown = [r for r in roots if r not in {d.get("id") for d in domains}]
        if unknown:
            raise ValueError(
                f"{_ROOTS_OPTION}: unknown business domain "
                f"{', '.join(repr(r) for r in unknown)}"
            )
        ordered: list[str] = []
        for root in roots:
            if root in ordered:  # already reached under an earlier root
                continue
            subtree = [root]
            for domain_id in subtree:  # grows while walking down parentId
                subtree += [
                    d["id"]
                    for d in domains
                    if d.get("parentId") == domain_id
                    and d.get("id") not in subtree
                    and d.get("id") not in ordered
                ]
            ordered += subtree
        return ordered

    def _catalog_fqn(self, asset_id: str, counts: Counter) -> str | None:
        """The catalog asset's ``fqn``; None on a 404, where a stale data product
        relationship points at a data asset deleted from the catalog."""
        url = f"{self.endpoint}{_CATALOG_BASE}/dataAssets/{quote(asset_id, safe='')}"
        params = {
            "api-version": API_VERSION,
            "includeExtendedProperties": "false",
            "includeLineage": "false",
        }
        body = api_get(self._session, url, params, "data_asset", missing_ok=True)
        if body is None:
            counts["not_found"] += 1
        return ((body or {}).get("source") or {}).get("fqn")

    # ------------------------------------------------------------------ #
    # Incremental engine
    # ------------------------------------------------------------------ #

    def _incremental_from_iter(
        self,
        record_iter: Iterator[dict[str, Any]],
        start_offset: dict,
        transform,
        label: str = "records",
    ) -> tuple[Iterator[dict], dict]:
        """Apply the client-side incremental cursor over a record iterator.

        Applies, per record:
          * strict ``> since`` filtering (skip records at or below the watermark)
            so a resumed run never re-emits the boundary record — required by the
            ``SimpleDataSourceStreamReader`` contract that a non-empty batch must
            advance the end offset past the start (a boundary record, cursor ==
            since, cannot be returned without advancing the offset).
            ``systemData.lastModifiedAt`` has sub-second (100-ns) precision, so
            distinct records effectively never share a cursor value and nothing is
            lost by the strict skip; and
          * an init-time upper cap (skip records modified after
            ``self._init_ts``) so Trigger.AvailableNow terminates.

        The Unified Catalog list endpoints do not accept a server-side
        modified-since filter, and they can't sort by ``lastModifiedAt``: live
        on 2026-12-17, ``orderBy`` on it answered 400 ``Invalid sorter field``.
        So records are **not** cursor-sorted: we drain the full collection per
        run (bounded only by the ``self._init_ts`` cap) rather than truncating
        by count on an unordered slice. Count-based truncation of an unordered
        slice would advance the watermark to an arbitrary max and silently
        drop not-yet-seen records at or below it. CDC upsert on the primary key
        tolerates the resulting re-reads.

        Records without a parseable ``lastModifiedAt`` pass both filters and
        can't move the watermark. If no record in the read has one (a Purview
        format change), the read raises ``RuntimeError``. Otherwise each such
        record is emitted, with a warning, and tracked under the optional
        ``uncursored_rows`` offset key as ``{id: content fingerprint}``: later
        reads skip it while its content is unchanged and emit it again when it
        changes. Only records still cursor-less in the current read are kept.

        Returns ``(records, end_offset)``. When nothing new is emitted and no
        tracked cursor-less row has gone, the offset is returned unchanged so
        ``end_offset == start_offset`` and the trigger converges. A read that
        only drops a tracked row returns no records with a smaller
        ``uncursored_rows``; the next read then converges.
        """
        start_offset = start_offset or {}
        since = start_offset.get("cursor")
        # id -> fingerprint of cursor-less rows emitted earlier (see the docstring).
        known: dict[str, str] = dict(start_offset.get(_UNCURSORED_ROWS) or {})
        # Compare as parsed keys, not strings: Purview emits a trailing 'Z'
        # with 7 fractional digits while _init_ts (datetime.isoformat()) uses
        # '+00:00' with 6, and a string compare of mixed spellings is wrong at
        # the boundary.
        since_key = self._parse_ts(since)
        init_key = self._parse_ts(self._init_ts)

        # Already caught up to init time — nothing new can be emitted.
        if since_key is not None and since_key >= init_key:
            return iter([]), start_offset

        records: list[dict[str, Any]] = []
        max_seen, max_seen_key = since, since_key
        seen_now: dict[str, str] = {}  # cursor-less rows in this read
        new_cursorless: list[Any] = []  # raw cursors of cursor-less rows emitted now
        any_parsed = False  # did any record, emitted or skipped, have a cursor?
        for raw in record_iter:
            cursor = self._record_cursor(raw)
            cursor_key = self._parse_ts(cursor)
            any_parsed = any_parsed or cursor_key is not None
            # Strict `>` boundary: skip records at or below the watermark so a
            # resumed run never re-emits the boundary record. This is required by
            # the SimpleDataSourceStreamReader contract — a non-empty batch MUST
            # advance the end offset past the start; re-emitting a boundary record
            # (cursor == since) would return records without advancing the offset
            # and the pipeline aborts (SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE).
            # This is safe against the "same-timestamp record lost" concern because
            # systemData.lastModifiedAt carries sub-second (100-ns) precision (e.g.
            # 2026-09-22T20:32:33.4438881Z), so distinct records effectively never
            # share an exact cursor value.
            if since_key is not None and cursor_key is not None and cursor_key <= since_key:
                continue
            # Init-time cap: skip records modified after the connector started.
            if cursor_key is not None and cursor_key > init_key:
                continue

            shaped = transform(raw)
            if cursor_key is None:
                if raw.get("id") is None:
                    _LOG.warning(
                        "Microsoft Purview %s: a record without a parseable "
                        "systemData.lastModifiedAt also has no id; it can't be "
                        "tracked, so only one such record per read is kept", label,
                    )
                record_id = str(raw.get("id"))
                if record_id in seen_now:
                    # Listed twice in this read (e.g. edited while the read was
                    # paging): keep the first copy, or the two would replace each
                    # other and the offset never settle. A transient duplicate
                    # resolves on the next read, which lists the row once.
                    _LOG.warning(
                        "Microsoft Purview %s: record %s has no parseable "
                        "systemData.lastModifiedAt and is listed twice in one read; "
                        "keeping the first copy", label, record_id,
                    )
                    continue
                # Fingerprint what lands in the table (schema fields only), so a
                # field that isn't stored can't re-emit the row.
                seen_now[record_id] = _fingerprint(shaped, TABLE_SCHEMAS.get(label))
                if known.get(record_id) == seen_now[record_id]:
                    continue  # landed earlier and unchanged since
                new_cursorless.append(cursor)
            records.append(shaped)
            if cursor_key is not None and (max_seen_key is None or cursor_key > max_seen_key):
                max_seen, max_seen_key = cursor, cursor_key

        example = "missing" if not new_cursorless or new_cursorless[0] is None else repr(
            new_cursorless[0]
        )
        if new_cursorless and not any_parsed:
            # No record in the whole read had a parseable cursor: Purview
            # changed its timestamp format. Fail rather than guess.
            raise RuntimeError(
                f"Microsoft Purview {label}: {len(records)} record(s) have no "
                f"parseable systemData.lastModifiedAt (e.g. {example}), so the offset "
                "can't advance. Purview may have changed its timestamp format; please "
                "report this on the lakeflow-community-connectors repo."
            )
        progressed = max_seen_key is not None and max_seen != since
        if not progressed and not new_cursorless and seen_now == known:
            # Nothing new: return the offset unchanged so the framework sees
            # end_offset == start_offset and the trigger converges.
            return iter([]), start_offset

        if new_cursorless:
            _LOG.warning(
                "Microsoft Purview %s: emitting %d record(s) with no parseable "
                "systemData.lastModifiedAt (e.g. %s); they're tracked in the offset and "
                "emitted again only if they change",
                label, len(new_cursorless), example,
            )
        end_offset: dict[str, Any] = {"cursor": max_seen}
        if seen_now:
            # Only rows still cursor-less in this (full) read are kept, so the map
            # can't grow past the rows that currently lack a cursor.
            end_offset[_UNCURSORED_ROWS] = dict(sorted(seen_now.items()))
        return iter(records), end_offset

    @staticmethod
    def _parse_ts(value: str | None) -> tuple[datetime, int] | None:
        """Parse an ISO-8601 timestamp into a sortable ``(utc_second, ns)`` key.

        Accepts Purview's spelling (trailing ``Z``, 7 fractional digits) and
        ``datetime.isoformat()``'s (``+00:00``, 6 digits). The fraction is kept
        separately as nanoseconds rather than parsed by ``datetime``, which
        holds only microseconds: truncating would merge records 100 ns apart
        and skip the later one at the watermark. (``fromisoformat`` on Python
        3.10 also rejects more than 6 digits.) Returns ``None`` for an absent
        or unparseable value so it is treated as uncomparable.
        """
        if not isinstance(value, str):
            return None
        match = _ISO_TS.match(value.strip())
        if not match:
            return None
        base, fraction, zone = match.groups()
        if zone in (None, "Z", "z"):
            zone = "+00:00"
        try:
            # Converting to UTC can overflow near the date limits (e.g.
            # 0001-01-01T00:00:00+05:00); that's a bad value, not a failed read.
            parsed = datetime.fromisoformat(base + zone).astimezone(timezone.utc)
        except (ValueError, OverflowError):
            return None
        nanos = int((fraction or "").ljust(9, "0")[:9])
        return parsed, nanos

    @staticmethod
    def _record_cursor(raw: dict[str, Any]) -> str | None:
        """Extract the ``systemData.lastModifiedAt`` cursor value from a record.

        Returns the ISO-8601 string, or ``None`` when absent so it is treated
        as uncomparable and never breaks ordering.
        """
        system_data = raw.get("systemData")
        if isinstance(system_data, dict):
            value = system_data.get("lastModifiedAt")
            if isinstance(value, str) and value:
                return value
        return None

    # ------------------------------------------------------------------ #
    # Record shaping
    # ------------------------------------------------------------------ #

    def _shape_business_domain(self, raw: dict[str, Any]) -> dict[str, Any]:
        rec = dict(raw)
        rec["purview_tenant_id"] = self.tenant_id
        return empty_structs_to_none(rec, TABLE_SCHEMAS["business_domains"])

    def _shape_data_product(self, raw: dict[str, Any]) -> dict[str, Any]:
        rec = dict(raw)
        rec["contacts"] = normalize_contacts(raw.get("contacts"))
        # Promote the nested cursor to a top-level column for cdc sequence_by.
        rec["last_modified_at"] = self._record_cursor(raw)
        rec["purview_tenant_id"] = self.tenant_id
        return empty_structs_to_none(rec, TABLE_SCHEMAS["data_products"])

    def _shape_term(self, raw: dict[str, Any]) -> dict[str, Any]:
        rec = dict(raw)
        rec["contacts"] = normalize_contacts(raw.get("contacts"))
        # Promote the nested cursor to a top-level column for cdc sequence_by.
        rec["last_modified_at"] = self._record_cursor(raw)
        rec["purview_tenant_id"] = self.tenant_id
        return empty_structs_to_none(rec, TABLE_SCHEMAS["terms"])

    # ------------------------------------------------------------------ #
    # Helpers
    # ------------------------------------------------------------------ #

    def _validate_table(self, table_name: str) -> None:
        if table_name not in SUPPORTED_TABLES:
            raise ValueError(
                f"Unsupported table {table_name!r}; "
                f"supported: {SUPPORTED_TABLES}"
            )
