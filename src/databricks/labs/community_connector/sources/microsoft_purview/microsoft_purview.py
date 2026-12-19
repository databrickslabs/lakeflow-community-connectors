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
    compared as a parsed datetime). The Unified Catalog list endpoints do not
    accept a server-side modified-since filter and their ``orderBy`` support
    for the nested ``systemData/lastModifiedAt`` path is unverified against a
    live tenant, so the cursor is applied CLIENT-SIDE and the connector drains
    the full collection per run rather than truncating by count on an
    unordered slice (needs-live-testing: confirm ``orderBy`` on the cursor
    path to enable safe count-based batching). An init-time upper bound
    (``self._init_ts``) caps the returned cursor so a Trigger.AvailableNow
    microbatch terminates. ``business_domains`` is a ``snapshot`` (low-volume
    governance taxonomy).
"""

import hashlib
import json
import logging
import re
from datetime import datetime, timezone
from typing import Any, Iterator

import requests
from pyspark.sql.types import ArrayType, MapType, StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.microsoft_purview.microsoft_purview_schemas import (  # pylint: disable=line-too-long
    API_VERSION,
    DEFAULT_ENDPOINT,
    DEFAULT_PAGE_SIZE,
    MAX_PAGE_SIZE,
    SUPPORTED_TABLES,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)
from databricks.labs.community_connector.sources.microsoft_purview.microsoft_purview_utils import (  # pylint: disable=line-too-long
    empty_structs_to_none,
    next_link_paginate,
    normalize_contacts,
    skip_top_paginate,
)

_LOG = logging.getLogger(__name__)

# The connector version, kept in the source (not only pyproject.toml) so it
# survives being copied into a workspace or merged into a single file, where
# package metadata isn't available. Must equal `version` in pyproject.toml; a
# unit test enforces that. Answers "which version is my pipeline running?"
CONNECTOR_VERSION = "1.0.3"


# ISO-8601 date-time split into (up-to-seconds, fraction, zone). Purview emits
# 100-ns precision (7 fractional digits) with a trailing 'Z'.
_ISO_TS = re.compile(
    r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d+))?([Zz]|[+-]\d{2}:\d{2})?$"
)

# Catalog path prefixes (relative to the data-plane endpoint).
_CATALOG_BASE = "/datagovernance/catalog"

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
        return list(SUPPORTED_TABLES)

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
            params["domainId"] = table_options["domain_id"]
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
            params["domainId"] = table_options["domain_id"]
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
        modified-since filter, and ``orderBy`` on the nested
        ``systemData/lastModifiedAt`` path is unverified against a live tenant,
        so records are treated as **not** cursor-sorted: we drain the full
        collection per run (bounded only by the ``self._init_ts`` cap) rather
        than truncating by count on an unordered slice. Count-based truncation
        of an unordered slice would advance the watermark to an arbitrary max
        and silently drop not-yet-seen records at or below it. CDC upsert on
        the primary key tolerates the resulting re-reads. (needs-live-testing:
        once ``orderBy=systemData/lastModifiedAt asc`` is confirmed, this can
        switch to a soft, tie-group-aware count cap like Collibra's sorted
        path.)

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
            parsed = datetime.fromisoformat(base + zone)
        except ValueError:
            return None
        nanos = int((fraction or "").ljust(9, "0")[:9])
        return parsed.astimezone(timezone.utc), nanos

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
