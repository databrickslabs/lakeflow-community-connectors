"""Complete snapshots for HubSpot resources outside CRM object reads.

HTTP failures and malformed pages abort the snapshot. The caller owns publication
and offsets; no cross-read cache or incremental cursor is retained here.
"""

import hashlib
import json
import math
import sqlite3
import tempfile
import time
import warnings
from contextlib import contextmanager
from typing import Callable
from urllib.parse import quote

import requests
from pyspark.sql.types import (
    ArrayType, BooleanType, LongType, MapType, StringType, StructField, StructType,
)

from databricks.labs.community_connector.sources.hubspot.hubspot_http import (
    HUBSPOT_MAX_RETRIES,
    HUBSPOT_REQUEST_TIMEOUT_S,
    HubspotHttpClient,
)

NON_CRM_TABLES = (
    "owners", "pipelines", "forms", "contact_lists",
    "contact_list_memberships", "form_submissions",
)
NON_CRM_MAX_RETRIES = HUBSPOT_MAX_RETRIES
NON_CRM_TIMEOUT_S = HUBSPOT_REQUEST_TIMEOUT_S
NON_CRM_MIN_INTERVAL_S = 0.11
LEGACY_LIST_PAGE = 250
LEGACY_MAP_BATCH = 10_000
NON_CRM_CURSOR_HISTORY = 64
NON_CRM_MAX_PAGES = 100_000
NON_CRM_MAX_CURSOR_BYTES = 4096
NON_CRM_LIST_PROCESSING_MAX_POLLS = 12
NON_CRM_LIST_PROCESSING_POLL_S = 5.0
NON_CRM_PIPELINE_TYPES = {
    "0-3", "0-5", "0-27", "0-421", "0-410", "0-136", "0-420",
    "0-123", "0-970", "0-162", "0-115",
}
NON_CRM_KEYS = {
    "owners": ["id"], "pipelines": ["objectTypeId", "id"], "forms": ["id"],
    "contact_lists": ["listId"], "contact_list_memberships": ["listId", "recordId"],
    "form_submissions": ["formId", "submissionId"],
}


def _non_crm_id(value):
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return str(value)
    if isinstance(value, str) and value and value.strip() == value:
        return value
    raise RuntimeError("Malformed HubSpot non-CRM identity or cursor")


def _non_crm_json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _non_crm_after(data):
    if "paging" not in data:
        return None
    paging = data["paging"]
    if not isinstance(paging, dict):
        raise RuntimeError("Malformed HubSpot non-CRM paging")
    if "next" not in paging:
        return None
    nxt = paging["next"]
    if not isinstance(nxt, dict) or "after" not in nxt:
        raise RuntimeError("Malformed HubSpot non-CRM next page")
    cursor = _non_crm_id(nxt["after"])
    if len(cursor.encode("utf-8")) > NON_CRM_MAX_CURSOR_BYTES:
        raise RuntimeError("Malformed HubSpot non-CRM identity or cursor")
    return cursor


def _non_crm_with_identity(source, field, identity):
    if field in source:
        if _non_crm_id(source[field]) != identity:
            raise RuntimeError("Conflicting HubSpot non-CRM partition identity")
        return dict(source)
    return {**source, field: identity}


def _non_crm_fields(names, dtype=None):
    return [StructField(name, dtype or StringType(), True) for name in names]


def _nonnegative_int(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


class HubspotNonCrm:
    """Read all partitions and pages before returning a snapshot."""

    _MAX_PAGES = NON_CRM_MAX_PAGES
    _CURSOR_HISTORY = NON_CRM_CURSOR_HISTORY

    def __init__(self, base_url, auth_header, custom_types: Callable, post: Callable,
                 sleep: Callable = time.sleep, http=None):
        self.base_url = base_url.rstrip("/")
        self.auth_header = auth_header
        self._custom_types = custom_types
        self._post = post
        self._sleep = sleep
        self._http = http or HubspotHttpClient(auth_header, sleep=sleep)
        # Schemas built once per table for this instance. A plain dict, not
        # functools.lru_cache: cloudpickle pickles an lru_cache wrapper by its
        # qualified name, which the generated single-file source cannot resolve.
        self._table_schemas = {}

    @staticmethod
    def list_tables() -> list[str]:
        return list(NON_CRM_TABLES)

    @staticmethod
    def read_table_metadata(table) -> dict:
        if table not in NON_CRM_KEYS:
            raise ValueError("Unknown HubSpot non-CRM table")
        return {"primary_keys": list(NON_CRM_KEYS[table]), "cursor_field": None,
                "ingestion_type": "snapshot"}

    def get_table_schema(self, table) -> StructType:
        """Return the table's schema, built once per table for this instance."""
        schema = self._table_schemas.get(table)
        if schema is None:
            schema = self._table_schemas[table] = self._build_table_schema(table)
        return schema

    @staticmethod
    def _build_table_schema(table) -> StructType:
        HubspotNonCrm.read_table_metadata(table)
        team = StructType(_non_crm_fields(["id", "name"]) +
                          _non_crm_fields(["primary"], BooleanType()))
        stage = StructType(_non_crm_fields(["id", "label", "createdAt", "updatedAt"]) +
                           _non_crm_fields(["displayOrder"], LongType()) +
                           _non_crm_fields(["metadata"], MapType(StringType(), StringType())))
        value = StructType(_non_crm_fields(["name", "value"]))
        fields = {
            "owners": _non_crm_fields([
                "id", "email", "firstName", "lastName", "type", "userId",
                "userIdIncludingInactive", "createdAt", "updatedAt",
            ]) + _non_crm_fields(["archived"], BooleanType()) +
                _non_crm_fields(["teams"], ArrayType(team)),
            "pipelines": _non_crm_fields([
                "objectTypeId", "id", "label", "createdAt", "updatedAt",
            ]) + _non_crm_fields(["displayOrder"], LongType()) +
                _non_crm_fields(["archived"], BooleanType()) +
                _non_crm_fields(["stages"], ArrayType(stage)),
            "forms": _non_crm_fields([
                "id", "name", "formType", "createdAt", "updatedAt", "archivedAt",
                "configuration", "displayOptions", "fieldGroups", "legalConsentOptions",
            ]) + _non_crm_fields(["archived"], BooleanType()),
            "contact_lists": _non_crm_fields([
                "listId", "legacyListId", "name", "objectTypeId",
                "processingType", "processingStatus",
                "createdAt", "updatedAt", "additionalProperties",
            ]) + _non_crm_fields(["listVersion"], LongType()),
            "contact_list_memberships": _non_crm_fields([
                "listId", "recordId", "membershipTimestamp",
            ]),
            "form_submissions": _non_crm_fields([
                "formId", "submissionId", "conversionId", "pageUrl",
            ]) +
                _non_crm_fields(["submittedAt"], LongType()) +
                _non_crm_fields(["values"], ArrayType(value)),
        }
        return StructType(fields[table] + _non_crm_fields(["payload"]))

    def _get(self, route, params):
        response = self._http.get(
            self.base_url + route,
            operation="non-CRM GET",
            params=params,
            kind="non_crm",
            min_interval=NON_CRM_MIN_INTERVAL_S,
        )
        if response.status_code != 200:
            raise RuntimeError(
                f"HubSpot non-CRM GET {route} failed: HTTP {response.status_code}"
            )
        try:
            return response.json()
        except ValueError:
            raise RuntimeError("Malformed HubSpot non-CRM JSON") from None

    @staticmethod
    def _page_state():
        return {"pages": 0, "recent_hashes": [], "recent_set": set()}

    def _page_batches(
        self,
        route,
        params=None,
        body=None,
        state=None,
        records_key="results",
        offset_paging=False,
    ):
        state = state or self._page_state()
        if offset_paging:
            yield from self._offset_page_batches(
                route, params, body, state, records_key
            )
            return
        cursor = None
        while True:
            if state["pages"] >= self._MAX_PAGES:
                raise RuntimeError("HubSpot non-CRM snapshot exceeded the page limit")
            arguments = dict(body if body is not None else (params or {}))
            if cursor is not None:
                arguments["after"] = cursor
            if body is None:
                data = self._get(route, arguments)
            else:
                data = self._post("non_crm", self.base_url + route, arguments,
                                  NON_CRM_MIN_INTERVAL_S)
            if not isinstance(data, dict) or not isinstance(data.get(records_key), list):
                raise RuntimeError("Malformed HubSpot non-CRM results")
            if any(not isinstance(row, dict) for row in data[records_key]):
                raise RuntimeError("Malformed HubSpot non-CRM result")
            if data.get("errors") or data.get("status") in {"PENDING", "PROCESSING", "CANCELED"}:
                raise RuntimeError("Incomplete HubSpot non-CRM page")
            state["pages"] += 1
            next_cursor = _non_crm_after(data)
            if next_cursor is not None:
                cursor_hash = hashlib.sha256(
                    f"{route}\0{next_cursor}".encode("utf-8")
                ).hexdigest()
                if cursor_hash in state["recent_set"]:
                    raise RuntimeError("Repeated or cyclic HubSpot non-CRM cursor")
                state["recent_set"].add(cursor_hash)
                state["recent_hashes"].append(cursor_hash)
                if len(state["recent_hashes"]) > self._CURSOR_HISTORY:
                    state["recent_set"].remove(state["recent_hashes"].pop(0))
            yield data[records_key]
            if next_cursor is None:
                return
            cursor = next_cursor

    def _offset_page_batches(self, route, params, body, state, records_key):
        with tempfile.TemporaryDirectory(prefix="hubspot-list-inventory-") as directory:
            seen = sqlite3.connect(f"{directory}/seen.sqlite3")
            try:
                seen.execute("CREATE TABLE identities (list_id TEXT PRIMARY KEY)")
                yield from self._checked_offset_page_batches(
                    route, params, body, state, records_key, seen
                )
            finally:
                seen.close()

    def _checked_offset_page_batches(
        self, route, params, body, state, records_key, seen
    ):
        offset = 0
        expected_total = None
        while True:
            if state["pages"] >= self._MAX_PAGES:
                raise RuntimeError("HubSpot non-CRM snapshot exceeded the page limit")
            arguments = dict(body if body is not None else (params or {}))
            if offset:
                arguments["offset"] = offset
            if body is None:
                data = self._get(route, arguments)
            else:
                data = self._post(
                    "non_crm", self.base_url + route, arguments, NON_CRM_MIN_INTERVAL_S
                )
            if not isinstance(data, dict) or not isinstance(data.get(records_key), list):
                raise RuntimeError("Malformed HubSpot non-CRM results")
            rows = data[records_key]
            if any(not isinstance(row, dict) for row in rows):
                raise RuntimeError("Malformed HubSpot non-CRM result")
            if data.get("errors") or data.get("status") in {
                "PENDING", "PROCESSING", "CANCELED"
            }:
                raise RuntimeError("Incomplete HubSpot non-CRM page")
            has_more = data.get("hasMore")
            next_offset = data.get("offset")
            total = data.get("total")
            if (
                not isinstance(has_more, bool)
                or not _nonnegative_int(next_offset)
                or not _nonnegative_int(total)
            ):
                raise RuntimeError("Malformed HubSpot list offset paging")
            if expected_total is None:
                expected_total = total
            elif total != expected_total:
                raise RuntimeError("HubSpot list inventory changed during offset paging")
            if has_more and (not rows or next_offset <= offset):
                raise RuntimeError("Non-advancing HubSpot list offset")
            for row in rows:
                identity = _non_crm_id(row.get("listId"))
                seen.execute("INSERT OR IGNORE INTO identities VALUES (?)", (identity,))
            state["pages"] += 1
            yield rows
            if not has_more:
                unique_rows = seen.execute(
                    "SELECT COUNT(*) FROM identities"
                ).fetchone()[0]
                if unique_rows != expected_total:
                    raise RuntimeError("HubSpot list inventory count changed during paging")
                return
            offset = next_offset

    @staticmethod
    def _processing_options(table_options):
        options = table_options or {}
        try:
            max_polls = int(options.get(
                "membership_processing_max_polls",
                NON_CRM_LIST_PROCESSING_MAX_POLLS,
            ))
            interval = float(options.get(
                "membership_processing_poll_seconds",
                NON_CRM_LIST_PROCESSING_POLL_S,
            ))
        except (TypeError, ValueError):
            raise ValueError("Invalid HubSpot membership processing options") from None
        if max_polls < 0 or not math.isfinite(interval) or interval < 0:
            raise ValueError(
                "HubSpot membership processing options must be finite and nonnegative"
            )
        return max_polls, interval

    def _complete_list(self, parent, table_options):
        max_polls, interval = self._processing_options(table_options)
        identity = parent["listId"]
        for attempt in range(max_polls + 1):
            status = parent.get("processingStatus")
            if status == "COMPLETE":
                return
            if status != "PROCESSING":
                raise RuntimeError(
                    f"HubSpot list {identity} has invalid processing status {status!r}"
                )
            if attempt == max_polls:
                break
            self._sleep(interval)
            parent = self._get(
                f"/crm/lists/2026-09/{quote(identity, safe='')}", {}
            )
            if not isinstance(parent, dict) or not isinstance(parent.get("list"), dict):
                raise RuntimeError("Malformed HubSpot list processing response")
            parent = parent["list"]
        raise RuntimeError(
            f"HubSpot list {identity} did not reach COMPLETE after {max_polls} polls"
        )

    def _membership_rows(self, table_options):
        state = self._page_state()
        inventory_body = {
            "objectTypeId": "0-1",
            "processingTypes": ["MANUAL", "DYNAMIC", "SNAPSHOT"],
            "additionalProperties": [],
            # Keep only the current inventory page while memberships drain.
            "count": 500,
        }
        # pylint: disable=too-many-nested-blocks
        with tempfile.TemporaryDirectory(prefix="hubspot-membership-") as directory:
            seen = sqlite3.connect(f"{directory}/seen.sqlite3")
            try:
                seen.execute(
                    "CREATE TABLE parents (list_id TEXT PRIMARY KEY, row_hash TEXT)"
                )
                seen.execute(
                    "CREATE TABLE memberships ("
                    "list_id TEXT, record_id TEXT, row_hash TEXT, "
                    "PRIMARY KEY (list_id, record_id))"
                )
                for inventory_page in self._page_batches(
                    "/crm/lists/2026-09/search",
                    body=inventory_body,
                    state=state,
                    records_key="lists",
                    offset_paging=True,
                ):
                    parents = []
                    for parent_source in inventory_page:
                        if parent_source.get("objectTypeId") != "0-1":
                            raise RuntimeError(
                                "Non-contact list in HubSpot contact-list inventory"
                            )
                        parent = self._row("contact_lists", parent_source)
                        identity = parent["listId"]
                        row_hash = hashlib.sha256(
                            _non_crm_json(parent).encode("utf-8")
                        ).hexdigest()
                        previous = seen.execute(
                            "SELECT row_hash FROM parents WHERE list_id = ?", (identity,)
                        ).fetchone()
                        if previous is not None:
                            if previous[0] != row_hash:
                                raise RuntimeError(
                                    "Conflicting duplicate HubSpot list identity across snapshot"
                                )
                            continue
                        seen.execute(
                            "INSERT INTO parents VALUES (?, ?)", (identity, row_hash)
                        )
                        self._complete_list(parent, table_options)
                        parents.append(identity)
                    for identity in parents:
                        route = (
                            f"/crm/lists/2026-09/{quote(identity, safe='')}/memberships"
                        )
                        for membership_page in self._page_batches(
                            route, {"limit": 100}, state=state
                        ):
                            for source in membership_page:
                                source = _non_crm_with_identity(
                                    source, "listId", identity
                                )
                                row = self._row("contact_list_memberships", source)
                                key = tuple(
                                    row[name]
                                    for name in NON_CRM_KEYS[
                                        "contact_list_memberships"
                                    ]
                                )
                                row_hash = hashlib.sha256(
                                    _non_crm_json(row).encode("utf-8")
                                ).hexdigest()
                                previous = seen.execute(
                                    "SELECT row_hash FROM memberships "
                                    "WHERE list_id = ? AND record_id = ?",
                                    key,
                                ).fetchone()
                                if previous is not None:
                                    if previous[0] != row_hash:
                                        raise RuntimeError(
                                            "Conflicting duplicate HubSpot non-CRM "
                                            "identity across snapshot"
                                        )
                                    continue
                                seen.execute(
                                    "INSERT INTO memberships VALUES (?, ?, ?)",
                                    (*key, row_hash),
                                )
                                yield row
            finally:
                seen.close()
        # pylint: enable=too-many-nested-blocks

    def _inventory(self, table):
        if table in {"owners", "forms"}:
            route = "/crm/owners/2026-09" if table == "owners" else "/marketing/v3/forms"
            for archived in (False, True):
                params = {"archived": str(archived).lower(), "limit": 100}
                if table == "forms":
                    params["formTypes"] = "all"
                for page in self._page_batches(route, params):
                    for source in page:
                        row = dict(source)
                        row.setdefault("archived", archived)
                        yield row
            return
        for page in self._page_batches(
            "/crm/lists/2026-09/search",
            body={
                "objectTypeId": "0-1",
                "processingTypes": ["MANUAL", "DYNAMIC", "SNAPSHOT"],
                "additionalProperties": [],
                "count": 500,
            },
            records_key="lists",
            offset_paging=True,
        ):
            for row in page:
                if row.get("objectTypeId") != "0-1":
                    raise RuntimeError("Non-contact list in HubSpot contact-list inventory")
                yield row

    def _stream_rows(self, table, table_options):
        if table in {"owners", "forms", "contact_lists"}:
            yield from self._inventory(table)
        elif table == "pipelines":
            options = table_options or {}
            if "pipeline_object_types" in options:
                types = options["pipeline_object_types"].split(",")
                types = [value.strip() for value in types]
            else:
                types = ["0-3", "0-5", "0-27", *self._custom_types()]
            for object_type in dict.fromkeys(types):
                object_type = _non_crm_id(object_type)
                if object_type not in NON_CRM_PIPELINE_TYPES and not (
                    object_type.startswith("2-") and object_type[2:].isdigit()
                ):
                    raise ValueError("Unsupported HubSpot pipeline object type")
                for page in self._page_batches(
                    f"/crm/pipelines/2026-09/{object_type}"
                ):
                    for source in page:
                        yield _non_crm_with_identity(
                            source, "objectTypeId", object_type
                        )
        elif table == "form_submissions":
            for parent in self._inventory("forms"):
                identity = _non_crm_id(parent.get("id"))
                route = f"/form-integrations/v1/submissions/forms/{quote(identity, safe='')}"
                for page in self._page_batches(route, {"limit": 50}):
                    for source in page:
                        yield _non_crm_with_identity(source, "formId", identity)
        else:
            raise ValueError("Unknown streaming HubSpot non-CRM table")

    def _deduplicated(self, table, rows):
        with tempfile.TemporaryDirectory(prefix="hubspot-snapshot-") as directory:
            seen = sqlite3.connect(f"{directory}/seen.sqlite3")
            try:
                seen.execute(
                    "CREATE TABLE rows_seen (identity TEXT PRIMARY KEY, row_hash TEXT)"
                )
                for row in rows:
                    identity = _non_crm_json([row[key] for key in NON_CRM_KEYS[table]])
                    row_hash = hashlib.sha256(_non_crm_json(row).encode("utf-8")).hexdigest()
                    previous = seen.execute(
                        "SELECT row_hash FROM rows_seen WHERE identity = ?", (identity,)
                    ).fetchone()
                    if previous is None:
                        seen.execute("INSERT INTO rows_seen VALUES (?, ?)", (identity, row_hash))
                        yield row
                    elif previous[0] != row_hash:
                        raise RuntimeError("Conflicting duplicate HubSpot non-CRM identity")
            finally:
                seen.close()

    def _contact_list_rows(self, table_options):
        options = table_options or {}
        required = options.get("legacy_list_id_required", "false")
        if required not in {"true", "false"}:
            raise ValueError("legacy_list_id_required must be true or false")
        with self._legacy_mapping(required == "true") as legacy_by_list_id:
            rows = self._stream_rows("contact_lists", options)
            for source in rows:
                row = self._row("contact_lists", source)
                row["legacyListId"] = legacy_by_list_id(row["listId"])
                yield row

    @contextmanager
    def _legacy_mapping(self, required):
        with tempfile.TemporaryDirectory(prefix="hubspot-list-ids-") as directory:
            connection = sqlite3.connect(f"{directory}/ids.sqlite3")
            try:
                connection.execute(
                    "CREATE TABLE legacy_ids (current_id TEXT PRIMARY KEY, legacy_id TEXT)"
                )
                connection.execute("CREATE TABLE requested (legacy_id TEXT PRIMARY KEY)")
                try:
                    self._populate_legacy_mapping(connection)
                except Exception:
                    if required:
                        raise
                    connection.execute("DELETE FROM legacy_ids")
                    warnings.warn(
                        "HubSpot legacy list-ID enrichment unavailable; "
                        "legacyListId will be null",
                        RuntimeWarning,
                        stacklevel=2,
                    )

                def lookup(current_id):
                    result = connection.execute(
                        "SELECT legacy_id FROM legacy_ids WHERE current_id = ?", (current_id,)
                    ).fetchone()
                    return result[0] if result else None

                yield lookup
            finally:
                connection.close()

    def _populate_legacy_mapping(self, connection):
        requested = []

        def flush():
            if requested:
                self._store_legacy_mapping(connection, requested)
                requested.clear()

        for legacy_id in self._legacy_list_ids(connection):
            requested.append(legacy_id)
            if len(requested) == LEGACY_MAP_BATCH:
                flush()
        flush()

    def _legacy_list_ids(self, connection):
        offset = None
        recent_cursors = []
        recent_set = set()
        pages = 0
        while True:
            if pages >= self._MAX_PAGES:
                raise RuntimeError("HubSpot legacy list catalog exceeded the page limit")
            pages += 1
            params = {"count": LEGACY_LIST_PAGE}
            if offset is not None:
                params["offset"] = offset
            data = self._get("/contacts/v1/lists", params)
            if not isinstance(data, dict) or not isinstance(data.get("lists"), list):
                raise RuntimeError("Malformed HubSpot legacy list catalog")
            for source in data["lists"]:
                if not isinstance(source, dict):
                    raise RuntimeError("Malformed HubSpot legacy list catalog")
                identity = _non_crm_id(source.get("listId"))
                cursor = connection.execute(
                    "INSERT OR IGNORE INTO requested VALUES (?)", (identity,)
                )
                if cursor.rowcount:
                    yield identity
            has_more = data.get("has-more")
            if not isinstance(has_more, bool):
                raise RuntimeError("Malformed HubSpot legacy list catalog")
            if not has_more:
                return
            nxt = data.get("offset")
            if isinstance(nxt, bool) or not isinstance(nxt, (int, str)) or str(nxt) == "":
                raise RuntimeError("Malformed HubSpot legacy list catalog")
            token = str(nxt)
            if token in recent_set:
                raise RuntimeError("Repeated or cyclic HubSpot legacy list catalog")
            recent_set.add(token)
            recent_cursors.append(token)
            if len(recent_cursors) > self._CURSOR_HISTORY:
                recent_set.remove(recent_cursors.pop(0))
            offset = nxt

    def _store_legacy_mapping(self, connection, requested):
        data = self._post(
            "non_crm",
            self.base_url + "/crm/lists/2026-09/idmapping",
            list(requested),
            NON_CRM_MIN_INTERVAL_S,
        )
        if not isinstance(data, dict):
            raise RuntimeError("Malformed HubSpot list id mapping")
        pairs = data.get("legacyListIdsToIdsMapping")
        missing = data.get("missingLegacyListIds")
        if not isinstance(pairs, list) or not isinstance(missing, list):
            raise RuntimeError("Malformed HubSpot list id mapping")
        requested_set = set(requested)
        accounted = set()
        for pair in pairs:
            if not isinstance(pair, dict):
                raise RuntimeError("Malformed HubSpot list id mapping")
            current = _non_crm_id(pair.get("listId"))
            legacy = _non_crm_id(pair.get("legacyListId"))
            if legacy not in requested_set or legacy in accounted:
                raise RuntimeError("Unexpected HubSpot legacy list id mapping")
            accounted.add(legacy)
            previous = connection.execute(
                "SELECT legacy_id FROM legacy_ids WHERE current_id = ?", (current,)
            ).fetchone()
            if previous is not None and previous[0] != legacy:
                raise RuntimeError("Conflicting HubSpot legacy list id")
            connection.execute(
                "INSERT OR REPLACE INTO legacy_ids VALUES (?, ?)", (current, legacy)
            )
        for value in missing:
            legacy = _non_crm_id(value)
            if legacy not in requested_set or legacy in accounted:
                raise RuntimeError("Unexpected HubSpot missing legacy list id")
            accounted.add(legacy)
        if accounted != requested_set:
            raise RuntimeError("Incomplete HubSpot list id mapping")

    def read_table(self, table, table_options=None):
        self.read_table_metadata(table)
        if table == "contact_list_memberships":
            return self._membership_rows(table_options)
        if table == "contact_lists":
            rows = self._contact_list_rows(table_options)
        else:
            rows = (
                self._row(table, source)
                for source in self._stream_rows(table, table_options)
            )
        return self._deduplicated(table, rows)

    def _row(self, table, source):
        row = {field.name: source.get(field.name) for field in self.get_table_schema(table)}
        if table == "form_submissions":
            conversion_id = source.get("conversionId")
            if conversion_id is None:
                source_json = _non_crm_json(source)
                row["submissionId"] = hashlib.sha256(
                    f"{row['formId']}\0{source_json}".encode("utf-8")
                ).hexdigest()
                row["conversionId"] = None
            else:
                row["submissionId"] = _non_crm_id(conversion_id)
                row["conversionId"] = _non_crm_id(conversion_id)
        for key in NON_CRM_KEYS[table]:
            if key != "submissionId":
                row[key] = _non_crm_id(source.get(key))
        for key in ("userId", "userIdIncludingInactive"):
            if key in row and row[key] is not None:
                row[key] = _non_crm_id(row[key])
        for key in ("configuration", "displayOptions", "fieldGroups",
                    "legalConsentOptions", "additionalProperties"):
            if key in source:
                row[key] = _non_crm_json(source[key])
        for key in ("teams", "stages", "values"):
            if key not in row or row[key] is None:
                continue
            if not isinstance(row[key], list) or any(not isinstance(v, dict) for v in row[key]):
                raise RuntimeError("Malformed HubSpot non-CRM nested array")
            nested = []
            for value in row[key]:
                value = dict(value)
                if key in {"teams", "stages"}:
                    value["id"] = _non_crm_id(value.get("id"))
                if key == "stages" and value.get("metadata") is not None:
                    if not isinstance(value["metadata"], dict):
                        raise RuntimeError("Malformed HubSpot pipeline stage metadata")
                    value["metadata"] = {
                        k: v if isinstance(v, str) else _non_crm_json(v)
                        for k, v in value["metadata"].items()
                    }
                nested.append(value)
            row[key] = nested
        row["payload"] = _non_crm_json(source)
        return row
