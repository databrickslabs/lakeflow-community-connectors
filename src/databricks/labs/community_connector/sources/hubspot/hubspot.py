# pylint: disable=too-many-lines

import hashlib
import json
import math
import sqlite3
import tempfile
import time
import warnings
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Dict, Iterator, List, Tuple

import requests
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DataType,
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.hubspot.hubspot_associations import (
    HubspotAssociations,
)
from databricks.labs.community_connector.sources.hubspot.hubspot_http import (
    HubspotHttpClient,
)
from databricks.labs.community_connector.sources.hubspot.hubspot_non_crm import (
    NON_CRM_TABLES,
    HubspotNonCrm,
)

HUBSPOT_SCHEMA_ROUTES = (
    "/crm-object-schemas/2026-09/schemas",
    "/crm/v3/schemas",
)


def _custom_table_alias(name, object_type, reserved, custom_types):
    alias = name.lower()
    if alias in reserved:
        alias = f"custom_{alias}"
    if alias in reserved or alias in custom_types:
        alias = f"{alias}_{object_type.replace('-', '_')}"
    if alias in reserved or alias in custom_types:
        raise RuntimeError("HubSpot custom schema has a conflicting identity")
    return alias


def _search_cap_timestamp(records, after):
    if not str(after).isdigit() or int(after) < 10_000:
        return None
    if not records:
        raise RuntimeError("HubSpot search cap page has no timestamp boundary")
    updated = records[-1].get("updatedAt")
    if not updated:
        raise RuntimeError("HubSpot search cap record lacks an updatedAt value")
    return updated


def _validate_snapshot_page(records, after, snapshot_ids, snapshot_cursors):
    if not records and after is not None:
        raise RuntimeError("Empty HubSpot snapshot page has pagination")
    if after is not None:
        cursor = str(after)
        if cursor in snapshot_cursors:
            raise RuntimeError("HubSpot snapshot pagination cursor repeated")
        snapshot_cursors.add(cursor)
    for record in records:
        if not isinstance(record, dict):
            raise RuntimeError("Malformed HubSpot snapshot record")
        identity = record.get("id")
        if (
            isinstance(identity, bool)
            or not isinstance(identity, (str, int))
            or not str(identity).strip()
            or record.get("archived", False) is not False
        ):
            raise RuntimeError("Malformed HubSpot active snapshot identity")
        identity = str(identity)
        if identity in snapshot_ids:
            raise RuntimeError("Duplicate HubSpot snapshot identity")
        snapshot_ids.add(identity)


class HubspotLakeflowConnect(LakeflowConnect):
    _SNAPSHOT_CURSOR_HISTORY = 64
    _SNAPSHOT_MAX_PAGES = 100_000
    _STANDARD_OBJECT_TYPES = {
        "contacts": "0-1",
        "companies": "0-2",
        "deals": "0-3",
        "tickets": "0-5",
        "calls": "0-48",
        "emails": "0-49",
        "meetings": "0-47",
        "tasks": "0-27",
        "notes": "0-46",
    }

    def __init__(self, options: dict) -> None:
        self.access_token = options["access_token"]
        self.base_url = "https://api.hubapi.com"
        self.auth_header = {
            "Authorization": f"Bearer {self.access_token}",
            "Content-Type": "application/json",
        }
        self._schema_cache = {}
        self._property_types = {}
        self._metadata_cache = {}
        self._custom_objects = None
        self._custom_schema_access_denied = False
        self._custom_objects_failure = None
        self._custom_object_types = {}
        self._custom_object_configs = {}
        # Exposed resource snapshot table name -> built-in table. A custom
        # object that owns a built-in name keeps it, and the built-in table
        # takes the prefixed alias, so existing pipelines keep their tables.
        self._non_crm_exposed = {name: name for name in NON_CRM_TABLES}

        # Freeze the cursor upper bound so Trigger.AvailableNow terminates.
        self._init_ts = (
            datetime.now(timezone.utc)
            .strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3]
            + "Z"
        )

        # supports_deletes: HubSpot only supports archived/deleted queries for core CRM objects
        self._object_config = {
            "contacts": {
                "primary_keys": ["id"],
                "cursor_field": "updatedAt",
                "cursor_property_field": "lastmodifieddate",
                "associations": ["companies"],
                "supports_deletes": True,
            },
            "companies": {
                "primary_keys": ["id"],
                "cursor_field": "updatedAt",
                "cursor_property_field": "hs_lastmodifieddate",
                "associations": ["contacts"],
                "supports_deletes": True,
            },
            "deals": {
                "primary_keys": ["id"],
                "cursor_field": "updatedAt",
                "cursor_property_field": "hs_lastmodifieddate",
                "associations": ["contacts", "companies", "tickets"],
                "supports_deletes": True,
            },
            "tickets": {
                "primary_keys": ["id"],
                "cursor_field": "updatedAt",
                "cursor_property_field": "hs_lastmodifieddate",
                "associations": ["contacts", "companies", "deals"],
                "supports_deletes": True,
            },
            "calls": {
                "primary_keys": ["id"],
                "cursor_field": "updatedAt",
                "cursor_property_field": "hs_lastmodifieddate",
                "associations": ["contacts", "companies", "deals", "tickets"],
                "supports_deletes": False,
            },
            "emails": {
                "primary_keys": ["id"],
                "cursor_field": "updatedAt",
                "cursor_property_field": "hs_lastmodifieddate",
                "associations": ["contacts", "companies", "deals", "tickets"],
                "supports_deletes": True,
            },
            "meetings": {
                "primary_keys": ["id"],
                "cursor_field": "updatedAt",
                "cursor_property_field": "hs_lastmodifieddate",
                "associations": ["contacts", "companies", "deals", "tickets"],
                "supports_deletes": False,  # HubSpot doesn't support archived queries for meetings
            },
            "tasks": {
                "primary_keys": ["id"],
                "cursor_field": "updatedAt",
                "cursor_property_field": "hs_lastmodifieddate",
                "associations": ["contacts", "companies", "deals", "tickets"],
                "supports_deletes": True,
            },
            "notes": {
                "primary_keys": ["id"],
                "cursor_field": "updatedAt",
                "cursor_property_field": "hs_lastmodifieddate",
                "associations": ["contacts", "companies", "deals", "tickets"],
                "supports_deletes": True,
            },
        }

        # Default config for custom objects
        self._default_object_config = {
            "primary_keys": ["id"],
            "cursor_field": "updatedAt",
            "cursor_property_field": "hs_lastmodifieddate",
            "associations": [],
            "supports_deletes": False,  # Custom objects don't support archived queries by default
        }
        self._http = HubspotHttpClient(self.auth_header)
        self._associations = HubspotAssociations(
            self.base_url,
            self._post_association_read,
            get=self._get_association_page,
        )
        self._non_crm = HubspotNonCrm(
            self.base_url,
            self.auth_header,
            self._custom_api_types,
            self._post_association_read,
            http=self._http,
        )

    def _custom_api_types(self) -> List[str]:
        if self._custom_objects_failure is not None:
            # A transient discovery failure must not degrade the default
            # pipelines snapshot to standard object types only; that would
            # remove every custom pipeline from the full snapshot downstream.
            raise RuntimeError(self._custom_objects_failure)
        self._discover_custom_objects()
        return list(self._custom_object_types.values())

    def _post_association_read(
        self, kind: str, url: str, body: dict, min_interval: float
    ) -> dict:
        """POST to HubSpot's idempotent association batch-read endpoint."""
        response = self._http.post(
            url,
            body,
            operation=f"{kind} POST",
            kind=kind,
            min_interval=min_interval,
        )
        if response.status_code not in (200, 207):
            raise RuntimeError(
                f"HubSpot association POST failed (status={response.status_code})"
            )
        try:
            data = response.json()
        except ValueError:
            raise RuntimeError("Malformed HubSpot association POST JSON") from None
        if not isinstance(data, dict):
            raise RuntimeError("Malformed HubSpot association response")
        return data

    def _get_association_page(
        self, kind: str, url: str, params: dict, min_interval: float
    ) -> dict:
        """GET one association page without exposing response bodies in errors."""
        response = self._http.get(
            url,
            operation="association GET",
            params=params,
            kind=kind,
            min_interval=min_interval,
        )
        if response.status_code == 404:
            return None
        if response.status_code != 200:
            raise RuntimeError(
                f"HubSpot association GET failed (status={response.status_code})"
            )
        try:
            data = response.json()
        except ValueError:
            raise RuntimeError("Malformed HubSpot association GET JSON") from None
        if not isinstance(data, dict):
            raise RuntimeError("Malformed HubSpot association GET response")
        return data

    def list_tables(self) -> list[str]:
        """
        List available tables including standard CRM objects and custom objects.
        """
        # Standard HubSpot CRM objects
        standard_tables = [
            "contacts",
            "companies",
            "deals",
            "tickets",
            "calls",
            "emails",
            "meetings",
            "tasks",
            "notes",
        ]
        standard_tables.extend(self._discover_custom_object_names())
        return standard_tables + list(self._non_crm_exposed)

    def _discover_custom_object_names(self) -> List[str]:
        """Discover custom tables once, containing failure as a cached warning.

        A failed discovery is stable for this connector instance. Retrying it
        for metadata and every microbatch would repeatedly stall standard reads.
        """
        if self._custom_objects_failure is None and self._custom_objects is None:
            try:
                self._discover_custom_objects()
            except RuntimeError as exc:
                self._custom_objects_failure = str(exc)
                warnings.warn(
                    "HubSpot custom-object discovery unavailable; listing built-in "
                    f"tables only, and CRM reads fail closed: {exc}",
                    RuntimeWarning,
                    stacklevel=2,
                )
        return list(self._custom_objects or [])

    def _non_crm_route(self, table_name: str) -> str | None:
        """Resolve an exposed table name to its built-in resource table.

        Custom objects are discovered first because a custom object that owns
        a built-in resource name keeps it; the name alone cannot route a read.
        """
        self._discover_custom_object_names()
        route = self._non_crm_exposed.get(table_name)
        if route is not None and self._custom_objects_failure is not None:
            # A transient discovery failure may hide a custom object that owns
            # this name, so the built-in resource must not produce a complete
            # snapshot over an existing destination.
            raise RuntimeError(self._custom_objects_failure)
        return route

    def _get_custom_schemas(self):
        last_status = None
        for route_index, route in enumerate(HUBSPOT_SCHEMA_ROUTES):
            response = self._http.get(
                self.base_url + route, operation="schema discovery GET"
            )
            last_status = response.status_code
            if last_status in {200, 403}:
                return response
            if last_status in {404, 410} and route_index == 0:
                continue
            raise RuntimeError(
                f"HubSpot schema discovery failed: HTTP {last_status}"
            )
        raise RuntimeError(f"HubSpot schema discovery failed: HTTP {last_status}")

    def _discover_custom_objects(  # pylint: disable=too-many-statements,too-many-branches
        self,
    ) -> List[str]:
        """
        Discover custom objects from HubSpot CRM schemas API
        """
        if self._custom_objects is not None:
            return list(self._custom_objects)
        try:
            resp = self._get_custom_schemas()
        except requests.RequestException as exc:
            raise RuntimeError("HubSpot schema discovery request failed") from exc
        if resp.status_code == 403:
            self._custom_schema_access_denied = True
            self._custom_objects = []
            return []
        if resp.status_code != 200:
            raise RuntimeError(
                f"HubSpot schema discovery failed: HTTP {resp.status_code}"
            )
        try:
            payload = resp.json()
        except (TypeError, ValueError):
            raise RuntimeError("Malformed HubSpot schema discovery JSON") from None
        if not isinstance(payload, dict):
            raise RuntimeError("Malformed HubSpot schema discovery response")
        schemas = payload.get("results")
        if not isinstance(schemas, list):
            raise RuntimeError("Malformed HubSpot schema discovery results")

        names_by_type = {value: name for name, value in self._STANDARD_OBJECT_TYPES.items()}
        custom_types = {}
        source_names = set()
        custom_schemas = []
        # Only the standard CRM tables are reserved: those names were never
        # available to custom objects. The resource snapshot tables yield to
        # a custom object that already owns the name.
        reserved_names = set(self._object_config)
        for schema in schemas:
            if not isinstance(schema, dict):
                raise RuntimeError("Malformed HubSpot custom schema")
            object_type = schema.get("objectTypeId")
            name = schema.get("name")
            if object_type in self._STANDARD_OBJECT_TYPES.values():
                continue
            if (
                not isinstance(object_type, str)
                or not object_type.startswith("2-")
                or not isinstance(name, str)
                or not name
            ):
                raise RuntimeError("HubSpot custom schema requires name and objectTypeId")
            if name.lower() in source_names:
                raise RuntimeError("HubSpot custom schema has a conflicting identity")
            source_names.add(name.lower())
            if object_type in names_by_type:
                raise RuntimeError("HubSpot custom schema has a conflicting identity")
            custom_schemas.append(schema)

        # Reserve the plain names of custom schemas first so a schema that
        # already owns a table name keeps it; only then hand out the prefixed
        # aliases for names colliding with the standard CRM tables.
        ordered = sorted(
            custom_schemas,
            key=lambda item: (item["name"].lower(), item["objectTypeId"]),
        )
        deferred = []
        for schema in ordered:
            if schema["name"].lower() in reserved_names:
                deferred.append(schema)
                continue
            custom_types[schema["name"].lower()] = schema["objectTypeId"]
            names_by_type[schema["objectTypeId"]] = schema["name"].lower()
        for schema in deferred:
            alias = _custom_table_alias(
                schema["name"], schema["objectTypeId"], reserved_names, custom_types,
            )
            custom_types[alias] = schema["objectTypeId"]
            names_by_type[schema["objectTypeId"]] = alias

        configs = {
            name: {**config, "associations": list(config["associations"])}
            for name, config in self._object_config.items()
        }
        configs.update(
            {
                name: {
                    **self._default_object_config,
                    "associations": [],
                    "supports_deletes": False,
                }
                for name in custom_types
            }
        )
        discovered = self._collect_association_edges(
            schemas, names_by_type, list(configs)
        )
        for name, targets in discovered.items():
            configs[name]["associations"].extend(
                sorted(targets - set(configs[name]["associations"]))
            )

        self._custom_object_types = custom_types
        self._custom_object_configs = {
            name: configs[name] for name in custom_types
        }
        self._object_config = {
            name: configs[name] for name in self._object_config
        }
        # A custom object keeps the resource table name it already owns; the
        # built-in table takes the prefixed alias, or stays hidden when a
        # custom object owns the alias too.
        exposed = {}
        hidden = []
        for builtin in NON_CRM_TABLES:
            if builtin not in custom_types:
                exposed[builtin] = builtin
            elif f"custom_{builtin}" not in custom_types:
                exposed[f"custom_{builtin}"] = builtin
            else:
                hidden.append(builtin)
        self._non_crm_exposed = exposed
        if hidden:
            warnings.warn(
                "HubSpot resource tables hidden because custom objects own "
                f"their names and aliases: {', '.join(hidden)}",
                RuntimeWarning,
                stacklevel=2,
            )
        self._custom_objects = list(custom_types)
        return list(self._custom_objects)

    @staticmethod
    def _collect_association_edges(
        schemas: List[Dict], names_by_type: Dict[str, str], tables: List[str]
    ) -> Dict[str, set]:
        """Map each discovered table to the association targets HubSpot declares."""
        reserved = {"id", "createdat", "updatedat", "archived", "properties"}
        discovered = {name: set() for name in tables}
        for schema in schemas:
            definitions = schema.get("associations", [])
            if not isinstance(definitions, list):
                raise RuntimeError("Malformed HubSpot association definitions")
            for definition in definitions:
                if not isinstance(definition, dict):
                    raise RuntimeError("Malformed HubSpot association definition")
                source = names_by_type.get(definition.get("fromObjectTypeId"))
                target = names_by_type.get(definition.get("toObjectTypeId"))
                if source is None or target is None:
                    # Internal object types have no destination association column.
                    unresolved = [
                        value for value, resolved in (
                            (definition.get("fromObjectTypeId"), source),
                            (definition.get("toObjectTypeId"), target),
                        ) if resolved is None
                    ]
                    if all(
                        isinstance(value, str) and value.startswith("0-")
                        for value in unresolved
                    ):
                        continue
                    # An unresolved custom type means a schema was dropped or the
                    # account is mid-provisioning; do not silently lose the edge.
                    raise RuntimeError("Unsupported HubSpot association object type")
                if target.lower() in reserved:
                    raise RuntimeError(
                        "HubSpot association column conflicts with a base field"
                    )
                discovered[source].add(target)
        return discovered

    def _get_api_object_type(self, table_name: str) -> str:
        """Address custom types by objectTypeId while preserving table aliases."""
        if table_name not in self._object_config:
            self._discover_custom_objects()
        return self._custom_object_types.get(table_name, table_name)

    def _get_object_config(self, table_name: str) -> Dict:
        """Get configuration for a specific object type"""
        return self._object_config.get(
            table_name,
            self._custom_object_configs.get(table_name, self._default_object_config),
        )

    def _validate_supported_table(self, table_name: str) -> None:
        """Reject unknown tables, naming any cached discovery failure.

        A failed custom-object discovery is cached for the connector instance
        and drops every custom table from the supported list, so the error for
        a missing custom table must name that failure to be debuggable on its
        own. Standard CRM reads fail closed on cached non-403 failures to avoid
        writing rows without discovered association columns.
        """
        supported_tables = self.list_tables()
        if table_name not in supported_tables:
            detail = (
                " Custom-object discovery failed earlier: "
                f"{self._custom_objects_failure}."
                if self._custom_objects_failure
                else (
                    " Custom-object discovery returned HTTP 403; verify schema "
                    "permissions before reading a custom table."
                    if self._custom_schema_access_denied else ""
                )
            )
            raise ValueError(
                f"Unsupported table: {table_name}. "
                f"Supported tables are: {supported_tables}.{detail}"
            )
        if self._custom_objects_failure is not None:
            raise RuntimeError(
                "HubSpot custom-object discovery failed earlier: "
                f"{self._custom_objects_failure}. Refusing to read {table_name} "
                "with a schema that may omit custom association columns."
            )

    def _supports_deletes(self, table_name, table_options):
        enabled = self._get_object_config(table_name).get("supports_deletes", False)
        if table_name == "calls":
            option = (table_options or {}).get("calls_deletes", "false")
            if option not in {"true", "false"}:
                raise ValueError("calls_deletes must be true or false")
            return option == "true"
        raw = (table_options or {}).get("custom_object_deletes", "false")
        option = str(raw).strip().lower()
        if option not in {"true", "false"}:
            raise ValueError("custom_object_deletes must be true or false")
        if table_name not in self._custom_object_configs:
            return enabled
        return option == "true"

    @staticmethod
    def _association_sync_mode(table_options: Dict[str, str] | None) -> str:
        mode = (table_options or {}).get("association_sync_mode", "incremental")
        if mode not in ("incremental", "full_refresh"):
            raise ValueError(
                "association_sync_mode must be incremental or full_refresh"
            )
        return mode

    @staticmethod
    def _association_value_mode(table_options: Dict[str, str] | None) -> str:
        mode = (table_options or {}).get("association_value_mode", "ids")
        if mode not in ("ids", "typed"):
            raise ValueError("association_value_mode must be ids or typed")
        return mode

    @staticmethod
    def _numeric_value_mode(table_options: Dict[str, str] | None) -> str:
        mode = (table_options or {}).get("numeric_value_mode", "bigint")
        if mode not in ("bigint", "decimal"):
            raise ValueError("numeric_value_mode must be bigint or decimal")
        return mode

    @classmethod
    def _uses_snapshot(
        cls, table_name: str, table_options: Dict[str, str] | None
    ) -> bool:
        options = table_options or {}
        meeting_mode = options.get("meetings_sync_mode", "incremental")
        if meeting_mode not in {"incremental", "snapshot"}:
            raise ValueError("meetings_sync_mode must be incremental or snapshot")
        return (
            (table_name == "meetings" and meeting_mode == "snapshot")
            or cls._association_sync_mode(options) == "full_refresh"
        )

    def _association_cache_key(
        self, table_name: str, table_options: Dict[str, str] | None
    ) -> tuple:
        options = table_options or {}
        selected = tuple(self._get_associations_for_object(table_name, options))
        return (
            table_name,
            selected,
            self._association_sync_mode(options),
            self._association_value_mode(options),
            self._numeric_value_mode(options),
            options.get("custom_object_deletes", "false"),
            options.get("calls_deletes", "false"),
            options.get("meetings_sync_mode", "incremental"),
        )

    def get_table_schema(
        self, table_name: str, table_options: Dict[str, str]
    ) -> StructType:
        """
        Fetch the schema of a table.

        Args:
            table_name: The name of the table to fetch the schema for.

        Returns:
            A StructType object representing the schema of the table.
        """
        resource = self._non_crm_route(table_name)
        if resource is not None:
            return self._non_crm.get_table_schema(resource)
        self._validate_supported_table(table_name)

        cache_key = self._association_cache_key(table_name, table_options)
        if cache_key in self._schema_cache:
            return self._schema_cache[cache_key]

        # Discover schema via API
        schema = self._discover_table_schema(table_name, table_options)

        # Cache the result
        self._schema_cache[cache_key] = schema

        return schema

    @staticmethod
    def _parse_max_records(table_options: Dict[str, str] | None) -> int | None:
        """Read max_records_per_batch from table options. None means no cap
        (opt-in admission control)."""
        if not table_options:
            return None
        raw = table_options.get("max_records_per_batch")
        if raw is None:
            return None
        try:
            value = int(raw)
        except (TypeError, ValueError):
            return None
        return value if value > 0 else None

    def read_table_metadata(
        self, table_name: str, table_options: Dict[str, str]
    ) -> dict:
        """
        Fetch the metadata of a table.

        Args:
            table_name: The name of the table to fetch the metadata for.

        Returns:
            A dictionary containing the metadata of the table. It includes the following keys:
                - primary_keys: The name of the primary key columns of the table.
                - cursor_field: The name of the field to use as a cursor for incremental loading.
                - ingestion_type: The type of ingestion to use for the table. It should be one of:
                    - "snapshot": For snapshot loading.
                    - "cdc": capture incremental changes
                    - "append": incremental append
        """
        resource = self._non_crm_route(table_name)
        if resource is not None:
            return self._non_crm.read_table_metadata(resource)
        self._validate_supported_table(table_name)

        # Check cache first
        cache_key = self._association_cache_key(table_name, table_options)
        if cache_key in self._metadata_cache:
            return self._metadata_cache[cache_key]

        # Get metadata from object configuration
        metadata = self._get_table_metadata(table_name, table_options)

        # Cache the result
        self._metadata_cache[cache_key] = metadata

        return metadata

    def _discover_table_schema(
        self, table_name: str, table_options: Dict[str, str] | None = None
    ) -> StructType:
        """
        Discover table schema by calling HubSpot Properties API.

        Args:
            table_name: Name of the table/object to discover schema for

        Returns:
            StructType representing the table schema
        """
        # All CRM objects follow the same schema pattern
        return self._discover_crm_object_schema(table_name, table_options)

    def _get_table_metadata(
        self, table_name: str, table_options: Dict[str, str] | None = None
    ) -> dict:
        """
        Get metadata for a table based on object configuration.
        """
        config = self._get_object_config(table_name)

        # Get property names and cursor property field for API calls
        properties = self._get_object_properties(table_name)
        property_names = [prop["name"] for prop in properties]
        associations = self._get_associations_for_object(table_name, table_options)
        association_value_mode = self._association_value_mode(table_options)
        numeric_value_mode = self._numeric_value_mode(table_options)

        # Use cdc_with_deletes only for tables that support archived queries
        supports_deletes = self._supports_deletes(table_name, table_options)
        ingestion_type = "cdc_with_deletes" if supports_deletes else "cdc"
        if self._uses_snapshot(table_name, table_options):
            ingestion_type = "snapshot"

        return {
            "primary_keys": config["primary_keys"],
            "cursor_field": config["cursor_field"],
            "cursor_property_field": config["cursor_property_field"],
            "property_names": property_names,
            "associations": associations,
            "association_value_mode": association_value_mode,
            "numeric_value_mode": numeric_value_mode,
            "ingestion_type": ingestion_type,
        }

    def _discover_crm_object_schema(
        self, table_name: str, table_options: Dict[str, str] | None = None
    ) -> StructType:
        """
        Discover CRM object schema using HubSpot Properties API.
        Works for contacts, companies, deals, tickets, and custom objects.
        """
        # Get object configuration and properties
        config = self._get_object_config(table_name)
        properties = self._get_object_properties(table_name)

        # Build base schema fields (these are always present for CRM objects)
        base_fields = [
            StructField("id", StringType(), True),
            StructField("createdAt", StringType(), True),
            StructField("updatedAt", StringType(), True),
            StructField("archived", BooleanType(), True),
        ]

        associations = self._get_associations_for_object(table_name, table_options)
        association_type = (
            self._typed_association_type()
            if self._association_value_mode(table_options) == "typed"
            else ArrayType(StringType(), True)
        )
        for association in associations:
            base_fields.append(StructField(association, association_type, True))

        # Build nested properties schema based on API response
        properties_fields = []

        self._property_types[table_name] = {
            prop.get("name"): prop.get("type")
            for prop in properties
            if isinstance(prop, dict) and prop.get("name")
        }
        numeric_mode = self._numeric_value_mode(table_options)
        if isinstance(properties, list):
            for prop in properties:
                prop_name = prop.get("name", "")
                prop_type = prop.get("type", "string")

                # Map HubSpot property types to Spark types
                spark_type = self._map_hubspot_type_to_spark(prop_type, numeric_mode)
                properties_fields.append(StructField(prop_name, spark_type, True))

        # Create nested properties StructType
        properties_struct = StructType(properties_fields) if properties_fields else StructType([])

        # Add properties as a nested field
        base_fields.append(StructField("properties", properties_struct, True))

        schema = StructType(base_fields)

        return schema

    def _get_associations_for_object(
        self, table_name: str, table_options: Dict[str, str] | None = None
    ) -> List[str]:
        """Return all, none, or a validated named subset of associations."""
        config = self._get_object_config(table_name)
        available = list(config["associations"])
        options = table_options or {}
        if "associations" not in options:
            return available
        raw = options["associations"]
        if not isinstance(raw, str):
            raise ValueError("associations must be a comma-separated string")
        selected = [value.strip() for value in raw.split(",") if value.strip()]
        if len(selected) != len(set(selected)):
            raise ValueError("associations contains duplicate names")
        unknown = sorted(set(selected) - set(available))
        if unknown:
            raise ValueError(
                f"Unknown associations for {table_name}: {', '.join(unknown)}"
            )
        return selected

    def _get_object_properties(self, object_type: str) -> List[Dict]:
        """
        Fetch object properties from HubSpot Properties API
        """
        api_type = self._get_api_object_type(object_type)
        url = f"{self.base_url}/crm/properties/2026-09/{api_type}"

        try:
            resp = self._http.get(url, operation="properties GET")
            if resp.status_code != 200:
                raise RuntimeError(
                    f"HubSpot Properties API error for {object_type}: "
                    f"status={resp.status_code}"
                )

            try:
                properties = resp.json()["results"]
            except (KeyError, TypeError, ValueError):
                raise RuntimeError(
                    f"Malformed HubSpot properties response for {object_type}"
                ) from None
            if not isinstance(properties, list):
                raise RuntimeError(
                    f"Malformed HubSpot properties response for {object_type}"
                )
            self._property_types[object_type] = {
                prop.get("name"): prop.get("type")
                for prop in properties
                if isinstance(prop, dict) and prop.get("name")
            }
            return properties
        except Exception as e:
            # Re-raise (don't return an error dict): callers iterate this as a
            # list of property dicts, so a dict here turns a real API error into
            # an unrelated TypeError far downstream.
            raise RuntimeError(
                f"Failed to get object properties for {object_type}: {e}"
            ) from e

    def _map_hubspot_type_to_spark(
        self, hubspot_type: str, numeric_value_mode: str = "bigint"
    ) -> DataType:
        """
        Map HubSpot property types to Spark DataTypes
        Following the requirement: strings -> StringType, integers -> LongType
        """
        type_mapping = {
            "string": StringType(),
            "enumeration": StringType(),
            "bool": BooleanType(),  # Keep boolean as boolean for better data handling
            "number": (
                DecimalType(38, 18)
                if numeric_value_mode == "decimal"
                else LongType()
            ),
            "date": StringType(),  # Store as string to preserve ISO format
            "date-time": StringType(),  # Store as string to preserve ISO format
            "datetime": StringType(),
            "json": StringType(),
            "phone_number": StringType(),
            "object_coordinates": StringType(),
        }

        return type_mapping.get(hubspot_type.lower(), StringType())

    def read_table(
        self, table_name: str, start_offset: dict, table_options: Dict[str, str]
    ) -> (Iterator[dict], dict):
        """
        Read data from HubSpot API.

        Args:
            table_name: Name of the table to read
            start_offset: Dictionary containing cursor information for incremental reads
            table_options: Additional options for reading

        Returns:
            Tuple of (records, new_offset)
        """
        resource = self._non_crm_route(table_name)
        if resource is not None:
            return iter(self._non_crm.read_table(resource, table_options)), {}
        self._validate_supported_table(table_name)

        # Determine if this is an incremental read
        is_incremental = (
            start_offset is not None and start_offset.get("updatedAt") is not None
        )
        if self._uses_snapshot(table_name, table_options):
            return self._read_snapshot(table_name, table_options), {}

        return self._read_data(
            table_name,
            start_offset,
            incremental=is_incremental,
            table_options=table_options,
        )

    def _read_snapshot(
        self, table_name: str, table_options: Dict[str, str]
    ) -> Iterator[dict]:
        """Yield complete active-object pages while retaining bounded state."""
        metadata = self.read_table_metadata(table_name, table_options)
        property_names = metadata.get("property_names", [])
        associations = metadata.get("associations", [])
        association_value_mode = metadata.get("association_value_mode", "ids")
        numeric_value_mode = metadata.get("numeric_value_mode", "bigint")

        def pages():
            after = None
            recent_hashes = []
            recent_set = set()
            page_count = 0
            with tempfile.TemporaryDirectory(prefix="hubspot-crm-snapshot-") as directory:
                with closing(sqlite3.connect(f"{directory}/seen.sqlite3")) as seen:
                    seen.execute(
                        "CREATE TABLE identities (identity TEXT PRIMARY KEY, row_hash TEXT)"
                    )
                    while True:
                        if page_count >= self._SNAPSHOT_MAX_PAGES:
                            raise RuntimeError("HubSpot snapshot exceeded the page limit")
                        records, next_after = self._fetch_full_refresh_batch(
                            table_name, property_names, associations, after, archived=False,
                        )
                        page_count += 1
                        if not records and next_after is not None:
                            raise RuntimeError("Empty HubSpot snapshot page has pagination")
                        unique_records = []
                        for record in records:
                            if not isinstance(record, dict):
                                raise RuntimeError("Malformed HubSpot snapshot record")
                            identity = record.get("id")
                            if (
                                isinstance(identity, bool)
                                or not isinstance(identity, (str, int))
                                or not str(identity).strip()
                                or record.get("archived", False) is not False
                            ):
                                raise RuntimeError("Malformed HubSpot active snapshot identity")
                            identity = str(identity)
                            row_hash = hashlib.sha256(
                                json.dumps(
                                    record, sort_keys=True, separators=(",", ":"), default=str
                                ).encode("utf-8")
                            ).hexdigest()
                            previous = seen.execute(
                                "SELECT row_hash FROM identities WHERE identity = ?", (identity,)
                            ).fetchone()
                            if previous is not None:
                                if previous[0] != row_hash:
                                    raise RuntimeError(
                                        "Conflicting duplicate HubSpot snapshot identity"
                                    )
                                continue
                            seen.execute(
                                "INSERT INTO identities VALUES (?, ?)", (identity, row_hash)
                            )
                            unique_records.append({**record, "id": identity})
                        if next_after is not None:
                            cursor_hash = hashlib.sha256(
                                str(next_after).encode("utf-8")
                            ).hexdigest()
                            if cursor_hash in recent_set:
                                raise RuntimeError("HubSpot snapshot pagination cursor repeated")
                            recent_set.add(cursor_hash)
                            recent_hashes.append(cursor_hash)
                            if len(recent_hashes) > self._SNAPSHOT_CURSOR_HISTORY:
                                recent_set.remove(recent_hashes.pop(0))
                        self._hydrate_associations(
                            table_name, unique_records, associations, association_value_mode,
                        )
                        for record in unique_records:
                            yield self._transform_single_record(
                                record, table_name, associations, association_value_mode,
                                property_names, numeric_value_mode,
                            )
                        if next_after is None:
                            return
                        after = next_after
                        time.sleep(0.1)

        return pages()

    @staticmethod
    def _archive_time(value):
        if not isinstance(value, str):
            raise RuntimeError("Malformed HubSpot archive timestamp")
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise RuntimeError("Malformed HubSpot archive timestamp") from exc
        if parsed.tzinfo is None:
            raise RuntimeError("Malformed HubSpot archive timestamp timezone")
        return parsed.astimezone(timezone.utc)

    def read_table_deletes(  # pylint: disable=too-many-statements
        self, table_name, start_offset, table_options
    ):
        """Drain the frozen archive window before advancing its checkpoint.

        Args:
            table_name: Name of the table to read deleted records from
            start_offset: Dictionary containing cursor information for incremental reads
                         (uses 'updatedAt' key, which stores archivedAt values)
            table_options: Additional options for reading

        Returns:
            Tuple of (deleted_records, new_offset) where updatedAt contains archivedAt value
        """
        start = start_offset or {}
        # A resource table has no archive; its route fails closed itself.
        resource = self._non_crm_route(table_name)
        if resource is not None:
            return iter([]), start
        # Gate before any short-circuit: a disabled or caught-up delete flow
        # must still fail closed on a cached discovery failure.
        self._validate_supported_table(table_name)
        if not self._supports_deletes(table_name, table_options):
            return iter([]), start

        upper = self._archive_time(self._init_ts)
        checkpoint = (
            self._archive_time(start["updatedAt"])
            if "updatedAt" in start
            else None
        )
        if checkpoint is not None and checkpoint >= upper:
            return iter([]), start

        # Get discovered properties (no associations needed for deletes)
        metadata = self.read_table_metadata(table_name, table_options)
        properties = metadata.get("property_names", [])
        numeric_mode = metadata.get("numeric_value_mode", "bigint")

        def rows():
            with tempfile.TemporaryDirectory(prefix="hubspot-archive-") as directory:
                seen = sqlite3.connect(f"{directory}/seen.sqlite3")
                try:
                    seen.execute("CREATE TABLE ids (identity TEXT PRIMARY KEY, row_hash TEXT)")
                    seen.execute("CREATE TABLE cursors (cursor TEXT PRIMARY KEY)")
                    after = None
                    page_count = 0
                    while True:
                        if page_count >= self._SNAPSHOT_MAX_PAGES:
                            raise RuntimeError("HubSpot archive exceeded the page limit")
                        records, next_after = self._fetch_full_refresh_batch(
                            table_name, properties, associations=[], after=after, archived=True
                        )
                        page_count += 1
                        if not records and next_after is not None:
                            raise RuntimeError("Empty HubSpot archive page has pagination")
                        for record in records:
                            if not isinstance(record, dict) or record.get("archived") is not True:
                                raise RuntimeError("Malformed HubSpot archive record")
                            raw_id = record.get("id")
                            if (
                                isinstance(raw_id, bool)
                                or not isinstance(raw_id, (str, int))
                                or not str(raw_id).strip()
                            ):
                                raise RuntimeError("Malformed HubSpot archive identity")
                            identity = str(raw_id)
                            archived = self._archive_time(record.get("archivedAt"))
                            if archived > upper or (
                                checkpoint is not None and archived <= checkpoint
                            ):
                                continue
                            record_hash = hashlib.sha256(
                                json.dumps(
                                    record, sort_keys=True, separators=(",", ":"), default=str
                                ).encode("utf-8")
                            ).hexdigest()
                            previous = seen.execute(
                                "SELECT row_hash FROM ids WHERE identity = ?", (identity,)
                            ).fetchone()
                            if previous is not None:
                                if previous[0] != record_hash:
                                    raise RuntimeError(
                                        "Conflicting duplicate HubSpot archive identity"
                                    )
                                continue
                            seen.execute(
                                "INSERT INTO ids VALUES (?, ?)", (identity, record_hash)
                            )
                            row = self._transform_single_record(
                                {**record, "id": identity},
                                table_name,
                                [],
                                "ids",
                                properties,
                                numeric_mode,
                            )
                            row["updatedAt"] = archived.isoformat(
                                timespec="milliseconds"
                            ).replace("+00:00", "Z")
                            yield row
                        if next_after is None:
                            break
                        cursor = str(next_after)
                        try:
                            seen.execute("INSERT INTO cursors VALUES (?)", (cursor,))
                        except sqlite3.IntegrityError:
                            raise RuntimeError(
                                "HubSpot archive pagination cursor repeated"
                            ) from None
                        after = next_after
                        time.sleep(0.1)
                finally:
                    seen.close()

        return rows(), {"updatedAt": self._init_ts}

    def _read_data(  # pylint: disable=too-many-statements,too-many-locals,too-many-branches
        self, table_name: str, start_offset: dict = None, incremental: bool = False,
        table_options: Dict[str, str] = None
    ):
        """Read active (non-archived) data from HubSpot API"""

        # Short-circuit once the cursor has caught up to the init-time cap,
        # so Trigger.AvailableNow can terminate.
        if (
            incremental
            and start_offset
            and start_offset.get("updatedAt", "") >= self._init_ts
            and not start_offset.get("updatedAtId")
        ):
            return [], start_offset

        # Get discovered properties and object configuration
        metadata = self.read_table_metadata(table_name, table_options)
        property_names = metadata.get("property_names", [])
        cursor_property_field = metadata.get("cursor_property_field")
        associations = metadata.get("associations", [])
        association_value_mode = metadata.get("association_value_mode", "ids")
        numeric_value_mode = metadata.get("numeric_value_mode", "bigint")

        # Only cap on the incremental path — full-refresh snapshots need
        # to drain everything in a single call to keep the snapshot atomic.
        max_records = self._parse_max_records(table_options) if incremental else None

        raw_records = []
        snapshot_ids, snapshot_cursors = set(), set()
        after = None
        checkpoint = start_offset.get("updatedAt") if start_offset else None
        boundary_id = start_offset.get("updatedAtId") if start_offset else None
        if boundary_id is not None and (not checkpoint or not str(boundary_id).strip()):
            raise RuntimeError("Malformed HubSpot timestamp tie cursor")
        incremental_boundary = (
            (checkpoint, str(boundary_id)) if boundary_id is not None else None
        )
        request_start_offset = start_offset or {}
        tie_from_offset = incremental_boundary is not None
        latest_updated = checkpoint

        while True:
            tie_query = incremental and incremental_boundary is not None
            cap_timestamp = None
            tie_page_last_id = None
            tie_search_cap = False
            if incremental:
                # Use search API for incremental reads
                page_limit = 100
                if tie_query and max_records is not None:
                    page_limit = max(1, min(100, max_records - len(raw_records)))
                records, after, _ = self._fetch_incremental_batch(
                    table_name,
                    property_names,
                    cursor_property_field,
                    request_start_offset,
                    after,
                    incremental_boundary,
                    page_limit,
                )
                if tie_query:
                    if records:
                        identity = records[-1].get("id")
                        if identity is None or isinstance(identity, bool):
                            raise RuntimeError(
                                "HubSpot timestamp tie record lacks an ID"
                            )
                        tie_page_last_id = str(identity)
                    tie_search_cap = (
                        str(after).isdigit() and int(after) >= 10_000
                    )
                    if tie_search_cap:
                        if tie_page_last_id is None:
                            raise RuntimeError(
                                "HubSpot timestamp tie cap page has no ID boundary"
                            )
                        incremental_boundary = (
                            incremental_boundary[0], tie_page_last_id
                        )
                        after = None
                    if not tie_from_offset and checkpoint and (
                        incremental_boundary[0] <= checkpoint
                    ):
                        records = []
                else:
                    cap_timestamp = _search_cap_timestamp(records, after)
                if not tie_query and checkpoint:
                    records = [
                        record
                        for record in records
                        if (record.get("updatedAt") or "") > checkpoint
                    ]
                if cap_timestamp is not None:
                    raw_records = [
                        record for record in raw_records
                        if (record.get("updatedAt") or "") != cap_timestamp
                    ]
                    records = [
                        record for record in records
                        if (record.get("updatedAt") or "") != cap_timestamp
                    ]
                    incremental_boundary = (cap_timestamp, None)
                    request_start_offset = {"updatedAt": cap_timestamp}
                    after = None
                    latest_updated = checkpoint
                    for record in raw_records + records:
                        updated_at = record.get("updatedAt")
                        if updated_at and (
                            not latest_updated or updated_at > latest_updated
                        ):
                            latest_updated = updated_at
                    tie_from_offset = False
            else:
                # Use objects API for full refresh
                records, after = self._fetch_full_refresh_batch(
                    table_name, property_names, associations, after, archived=False
                )

            if not incremental:
                _validate_snapshot_page(records, after, snapshot_ids, snapshot_cursors)

            if not records:
                if incremental and tie_query:
                    if after is None and not tie_search_cap:
                        checkpoint = incremental_boundary[0]
                        request_start_offset = {"updatedAt": checkpoint}
                        incremental_boundary = None
                        tie_from_offset = False
                        if not latest_updated or checkpoint > latest_updated:
                            latest_updated = checkpoint
                        continue
                    if after:
                        time.sleep(0.1)
                    continue
                if incremental and cap_timestamp is not None:
                    continue
                if incremental and after:
                    time.sleep(0.1)
                    continue
                break

            if (  # pylint: disable=too-many-boolean-expressions
                incremental
                and not tie_query
                and cap_timestamp is None
                and max_records is not None
                and len(raw_records) >= max_records
                and latest_updated
                and (records[0].get("updatedAt") or "") > latest_updated
            ):
                break

            raw_records.extend(records)
            # Update latest timestamp
            for record in records:
                updated_at = record.get("updatedAt")
                if updated_at and (not latest_updated or updated_at > latest_updated):
                    latest_updated = updated_at

            tie_finished = False
            if tie_query:
                if after is None and not tie_search_cap:
                    checkpoint = incremental_boundary[0]
                    request_start_offset = {"updatedAt": checkpoint}
                    incremental_boundary = None
                    tie_from_offset = False
                    tie_finished = True
                elif max_records is not None and len(raw_records) >= max_records:
                    if tie_page_last_id is None:
                        raise RuntimeError(
                            "HubSpot timestamp tie page has no ID boundary"
                        )
                    incremental_boundary = (
                        incremental_boundary[0], tie_page_last_id
                    )
                    after = None
            elif cap_timestamp is not None:
                pass
            elif after is None:
                break

            if max_records is not None and len(raw_records) >= max_records:
                if tie_query:
                    if incremental_boundary is not None or tie_finished:
                        break
                elif after is None and cap_timestamp is None:
                    break

            # Rate limiting
            time.sleep(0.1)

        # Hydrate once per read, not once per page: the association batch-read
        # API accepts 1000 inputs per POST, so collecting parents across
        # 100-record pages cuts association POST volume by up to 10x. The
        # association reader still chunks and reconciles per parent.
        self._hydrate_associations(
            table_name, raw_records, associations, association_value_mode
        )
        # Transform records
        all_records = self._transform_records(
            raw_records,
            table_name,
            associations,
            association_value_mode,
            property_names,
            numeric_value_mode,
        )

        # Cap the returned cursor at the init-time bound so the next call
        # eventually short-circuits.
        if latest_updated and latest_updated > self._init_ts:
            latest_updated = self._init_ts

        offset = {"updatedAt": latest_updated} if latest_updated else {}
        if incremental_boundary is not None and incremental_boundary[1] is not None:
            offset["updatedAtId"] = incremental_boundary[1]
        return all_records, offset

    def _hydrate_associations(
        self,
        table_name: str,
        records: List[Dict],
        targets: List[str],
        association_value_mode: str = "ids",
    ) -> None:
        if not targets or not records:
            return
        from_type = self._get_api_object_type(table_name)
        # A page should not repeat a record, but hydrate unique parents so a
        # duplicate cannot fail the whole batch read; every record still looks
        # up its own links below.
        parent_ids = list(dict.fromkeys(str(record["id"]) for record in records))
        with_types = association_value_mode == "typed"
        for target in targets:
            target_type = self._get_api_object_type(target)
            links = self._associations.read(
                from_type,
                target_type,
                parent_ids,
                **({"with_types": True} if with_types else {}),
            )
            for record in records:
                record["associations"] = record.get("associations") or {}
                values = links[str(record["id"])]
                record["associations"][target] = {
                    "results": values if with_types else [
                        {"id": value} for value in values
                    ]
                }

    def _fetch_full_refresh_batch(
        self,
        table_name: str,
        property_names: List[str],
        associations: List[str],
        after: str = None,
        archived: bool = False,
    ):
        """Fetch a batch of records using full refresh API"""
        archived_param = "true" if archived else "false"
        api_type = self._get_api_object_type(table_name)
        url = f"{self.base_url}/crm/objects/2026-09/{api_type}?limit=100&archived={archived_param}"

        if after is not None:
            url += f"&after={after}"
        if property_names:
            url += f"&properties={','.join(property_names)}"
        # Associations are read separately so each parent can be fully paged.

        resp = self._http.get(url, operation="object-list GET")
        if resp.status_code != 200:
            raise RuntimeError(
                f"HubSpot object-list GET failed (status={resp.status_code})"
            )

        try:
            data = resp.json()
        except ValueError:
            raise RuntimeError("Malformed HubSpot object-list JSON") from None
        if not isinstance(data, dict) or not isinstance(data.get("results"), list):
            raise RuntimeError("Malformed HubSpot object results")
        if any(key in data for key in ("errors", "numErrors", "category")) or (
            "status" in data and data["status"] not in ("success", "SUCCESS")
        ):
            raise RuntimeError("HubSpot object response contains an error envelope")
        records = data["results"]
        paging = data.get("paging", {})
        if not isinstance(paging, dict):
            raise RuntimeError("Malformed HubSpot object pagination")
        next_after = None
        if "next" in paging:
            next_page = paging["next"]
            if not isinstance(next_page, dict) or "after" not in next_page:
                raise RuntimeError("Malformed HubSpot object pagination cursor")
            next_after = next_page["after"]
            if (
                isinstance(next_after, bool)
                or not isinstance(next_after, (str, int))
                or not str(next_after)
            ):
                raise RuntimeError("Malformed HubSpot object pagination cursor")

        return records, next_after

    def _fetch_incremental_batch(  # pylint: disable=too-many-locals
        self,
        table_name: str,
        property_names: List[str],
        cursor_property_field: str,
        start_offset: dict,
        after: str = None,
        boundary: tuple = None,
        limit: int = 100,
    ):
        """Fetch a batch of records using incremental search API"""
        last_updated = start_offset.get("updatedAt", "1970-01-01T00:00:00.000Z")

        # Convert to milliseconds for HubSpot
        try:
            last_updated_ms = int(
                datetime.fromisoformat(last_updated.replace("Z", "+00:00")).timestamp()
                * 1000
            )
        except:
            last_updated_ms = 0

        upper_ms = int(
            datetime.fromisoformat(self._init_ts.replace("Z", "+00:00")).timestamp()
            * 1000
        )
        upper_filter = {
            "propertyName": cursor_property_field,
            "operator": "LTE",
            "value": str(upper_ms),
        }
        if boundary is None:
            filter_groups = [{"filters": [
                {
                    "propertyName": cursor_property_field,
                    "operator": "GT" if start_offset.get("updatedAt") else "GTE",
                    "value": str(last_updated_ms),
                },
                upper_filter,
            ]}]
            sorts = [{"propertyName": cursor_property_field, "direction": "ASCENDING"}]
        else:
            boundary_updated, boundary_id = boundary
            boundary_ms = int(
                datetime.fromisoformat(boundary_updated.replace("Z", "+00:00")).timestamp()
                * 1000
            )
            filters = [
                {
                    "propertyName": cursor_property_field,
                    "operator": "EQ",
                    "value": str(boundary_ms),
                },
                upper_filter,
            ]
            if boundary_id is not None:
                filters.insert(1, {
                    "propertyName": "hs_object_id",
                    "operator": "GT",
                    "value": boundary_id,
                })
            filter_groups = [{"filters": filters}]
            sorts = [{"propertyName": "hs_object_id", "direction": "ASCENDING"}]

        search_body = {
            "filterGroups": filter_groups,
            "sorts": sorts,
            "limit": limit,
            "properties": property_names or [],
        }

        if after is not None:
            search_body["after"] = after

        api_type = self._get_api_object_type(table_name)
        url = f"{self.base_url}/crm/objects/2026-09/{api_type}/search"
        resp = self._http.post(
            url, search_body, operation="object-search POST"
        )

        if resp.status_code != 200:
            raise RuntimeError(
                f"HubSpot object-search POST failed (status={resp.status_code})"
            )

        try:
            data = resp.json()
        except ValueError:
            raise RuntimeError("Malformed HubSpot object-search JSON") from None
        records = data.get("results", [])
        next_after = data.get("paging", {}).get("next", {}).get("after")

        # Get latest update time from this batch
        latest_in_batch = last_updated
        for record in records:
            updated_at = record.get("updatedAt")
            if updated_at and updated_at > latest_in_batch:
                latest_in_batch = updated_at

        return records, next_after, latest_in_batch

    def _transform_records(
        self,
        records: List[Dict],
        table_name: str,
        associations: List[str] | None = None,
        association_value_mode: str = "ids",
        property_names: List[str] | None = None,
        numeric_value_mode: str = "bigint",
    ) -> List[Dict]:
        """Transform HubSpot records by flattening properties and associations"""
        return [
            self._transform_single_record(
                record,
                table_name,
                associations,
                association_value_mode,
                property_names,
                numeric_value_mode,
            )
            for record in records
        ]

    def _transform_single_record(
        self,
        record: Dict,
        table_name: str,
        associations: List[str] | None = None,
        association_value_mode: str = "ids",
        property_names: List[str] | None = None,
        numeric_value_mode: str = "bigint",
    ) -> Dict:
        """Transform a single HubSpot record"""
        transformed_record = {}

        # Copy base fields
        for field in ["id", "createdAt", "updatedAt", "archived"]:
            if field in record:
                transformed_record[field] = record[field]

        # Copy properties with empty string to None conversion
        # HubSpot API returns "" for null values in many fields
        if "properties" in record:
            transformed_record["properties"] = self._sanitize_properties(
                record["properties"],
                table_name,
                property_names,
                numeric_value_mode,
            )

        # Handle associations
        transformed_record.update(
            self._extract_associations(
                record,
                associations
                if associations is not None
                else self._get_associations_for_object(table_name),
                association_value_mode,
            )
        )

        return transformed_record

    @staticmethod
    def _decimal_property(value):
        """Fit exact decimals and binary64 expansions into decimal(38,18)."""
        try:
            number = Decimal(str(value))
        except InvalidOperation as exc:
            raise ValueError("Invalid HubSpot numeric property") from exc
        if not number.is_finite():
            raise ValueError("Nonfinite HubSpot numeric property")
        def packed(candidate):
            if candidate == 0:
                return Decimal(0)
            sign, digits, exponent = candidate.as_tuple()
            digits = list(digits)
            while digits and digits[-1] == 0:
                digits.pop()
                exponent += 1
            scale = max(-exponent, 0)
            integer_digits = max(len(digits) + exponent, 0)
            return sign, digits, exponent, scale, integer_digits

        parts = packed(number)
        if parts == Decimal(0):
            return Decimal(0)
        sign, digits, exponent, scale, integer_digits = parts
        if scale > 18:
            binary = float(number)
            if Decimal.from_float(binary) != number:
                raise ValueError("HubSpot numeric property exceeds decimal(38,18)")
            shortest = Decimal(str(binary))
            if not shortest.is_finite():
                raise ValueError("HubSpot numeric property exceeds decimal(38,18)")
            parts = packed(shortest)
            if parts == Decimal(0):
                return Decimal(0)
            sign, digits, exponent, scale, integer_digits = parts
        if scale > 18 or integer_digits > 20:
            raise ValueError("HubSpot numeric property exceeds decimal(38,18)")
        return Decimal((sign, tuple(digits), exponent))

    def _sanitize_properties(
        self,
        properties: Dict,
        table_name: str | None = None,
        property_names: List[str] | None = None,
        numeric_value_mode: str = "bigint",
    ) -> Dict:
        """Normalize nulls and optionally preserve representable decimals."""
        if not properties:
            return properties
        types = self._property_types.get(table_name, {})
        output = {}
        for name, value in properties.items():
            if value == "" or value is None:
                output[name] = None
            elif (
                numeric_value_mode == "decimal"
                and types.get(name) == "number"
                and (property_names is None or name in property_names)
            ):
                output[name] = self._decimal_property(value)
            else:
                output[name] = value
        return output

    @staticmethod
    def _typed_association_type() -> ArrayType:
        return ArrayType(
            StructType(
                [
                    StructField("id", StringType(), True),
                    StructField("typeId", LongType(), True),
                    StructField("category", StringType(), True),
                    StructField("label", StringType(), True),
                ]
            ),
            True,
        )

    @staticmethod
    def _extract_associations(
        record: Dict,
        expected_associations: List[str],
        association_value_mode: str = "ids",
    ) -> Dict:
        """Extract association IDs or typed edge values from a hydrated record."""
        associations_data = record.get("associations", {})
        result = {}

        for association_type in expected_associations:
            association_list = []
            if association_type in associations_data:
                assoc_data = associations_data[association_type]
                if isinstance(assoc_data, dict) and "results" in assoc_data:
                    values = assoc_data["results"]
                elif isinstance(assoc_data, list):
                    values = assoc_data
                else:
                    values = []
                if association_value_mode == "typed":
                    association_list = [
                        {
                            "id": item.get("id"),
                            "typeId": item.get("typeId"),
                            "category": item.get("category"),
                            "label": item.get("label"),
                        }
                        for item in values
                        if isinstance(item, dict)
                    ]
                else:
                    association_list = [
                        str(item) if not isinstance(item, dict) else item.get("id", "")
                        for item in values
                    ]

            result[association_type] = association_list

        return result

    def test_connection(self) -> dict:
        """Test the connection to HubSpot API"""
        try:
            url = f"{self.base_url}/crm/objects/2026-09/contacts?limit=1"
            resp = self._http.get(url, operation="connection-test GET")

            if resp.status_code == 200:
                return {"status": "success", "message": "Connection successful"}
            else:
                return {
                    "status": "error",
                    "message": f"API error: {resp.status_code}",
                }
        except Exception as e:
            return {"status": "error", "message": f"Connection failed: {str(e)}"}
