import hashlib
import json
import math
import sqlite3
import tempfile
import time
import warnings
from contextlib import closing
from datetime import datetime, timezone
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
from databricks.labs.community_connector.sources.hubspot.hubspot_values import (
    decimal_property,
    extract_associations,
    typed_association_type,
)
from databricks.labs.community_connector.sources.hubspot.hubspot_http import (
    HubspotHttpClient,
)
from databricks.labs.community_connector.sources.hubspot.hubspot_non_crm import (
    NON_CRM_TABLES,
    HubspotNonCrm,
)
from databricks.labs.community_connector.sources.hubspot.hubspot_schemas import (
    _allocate_custom_table_names,
    _collect_association_edges,
    _validated_custom_schemas,
)
from databricks.labs.community_connector.sources.hubspot.hubspot_cursors import (
    HubspotIncrementalScan,
    _archive_time,
    HubspotArchiveSpool,
    _archived_record_identity,
    _remember_archive_cursor,
    _search_body,
    _validate_snapshot_page,
)

# Master's (v0.1.0) routes. Existing tables must keep reading the same API
# surface: HubSpot's date-versioned routes return a different property
# catalog, which would change existing table schemas.
HUBSPOT_SCHEMA_ROUTE = "/crm/v3/schemas"
ASSOCIATION_HYDRATION_MODES = ("legacy", "complete")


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
        # Master's built-in association columns. In the default ``legacy``
        # hydration mode these keep master's exact values: HubSpot's embedded
        # list associations on full reads and [] on search and delete reads.
        self._legacy_associations = {
            name: tuple(config["associations"])
            for name, config in self._object_config.items()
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
        response = self._http.get(
            self.base_url + HUBSPOT_SCHEMA_ROUTE, operation="schema discovery GET"
        )
        if response.status_code in {200, 403}:
            return response
        raise RuntimeError(
            f"HubSpot schema discovery failed: HTTP {response.status_code}"
        )

    def _discover_custom_objects(self) -> List[str]:
        """
        Discover custom objects from HubSpot CRM schemas API
        """
        if self._custom_objects is not None:
            return list(self._custom_objects)
        schemas = self._load_custom_schemas()
        if schemas is None:
            self._custom_schema_access_denied = True
            self._custom_objects = []
            return []

        names_by_type = {value: name for name, value in self._STANDARD_OBJECT_TYPES.items()}
        # Only the standard CRM tables are reserved: those names were never
        # available to custom objects. The resource snapshot tables yield to
        # a custom object that already owns the name.
        reserved_names = set(self._object_config)
        custom_schemas = _validated_custom_schemas(
            schemas, self._STANDARD_OBJECT_TYPES.values(), names_by_type
        )
        custom_types = _allocate_custom_table_names(
            custom_schemas, names_by_type, reserved_names
        )
        configs = self._discovered_object_configs(schemas, names_by_type, custom_types)

        self._custom_object_types = custom_types
        self._custom_object_configs = {
            name: configs[name] for name in custom_types
        }
        self._object_config = {
            name: configs[name] for name in self._object_config
        }
        self._expose_non_crm_tables(custom_types)
        self._custom_objects = list(custom_types)
        return list(self._custom_objects)

    def _load_custom_schemas(self) -> List | None:
        """Return the validated schema list, or ``None`` when access is denied."""
        try:
            resp = self._get_custom_schemas()
        except requests.RequestException as exc:
            raise RuntimeError("HubSpot schema discovery request failed") from exc
        if resp.status_code == 403:
            return None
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
        return schemas

    def _discovered_object_configs(self, schemas, names_by_type, custom_types) -> Dict:
        """Object configs for every CRM table, extended with discovered associations."""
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
        discovered = _collect_association_edges(
            schemas, names_by_type, list(configs)
        )
        for name, targets in discovered.items():
            configs[name]["associations"].extend(
                sorted(targets - set(configs[name]["associations"]))
            )
        return configs

    def _expose_non_crm_tables(self, custom_types) -> None:
        """Expose each resource table under a name no custom object owns.

        A custom object keeps the resource table name it already owns; the
        built-in table takes the prefixed alias, or stays hidden when a
        custom object owns the alias too.
        """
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
            # stacklevel=3 names the caller of _discover_custom_objects, the
            # frame this warning has always been attributed to.
            warnings.warn(
                "HubSpot resource tables hidden because custom objects own "
                f"their names and aliases: {', '.join(hidden)}",
                RuntimeWarning,
                stacklevel=3,
            )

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

    @staticmethod
    def _association_hydration(table_options: Dict[str, str] | None) -> str:
        """``legacy`` (default) keeps master's association values; ``complete``
        reads every parent's full association set on every active-record read
        (delete rows keep [] in both modes, as on master)."""
        mode = (table_options or {}).get("association_hydration", "legacy")
        if mode not in ASSOCIATION_HYDRATION_MODES:
            raise ValueError("association_hydration must be legacy or complete")
        return mode

    def _association_plan(
        self,
        table_name: str,
        associations: List[str],
        association_value_mode: str,
        hydration: str,
        incremental: bool,
    ) -> Tuple[List[str], List[str]]:
        """Split association columns into ``(embedded, hydrated)`` targets.

        ``embedded`` targets ride on the object-list request exactly as on
        master (``&associations=...``); ``hydrated`` targets are read per
        parent through the v4 association batch API. In ``legacy`` mode every
        column follows master's contract: populated by full reads, [] on
        search reads. Columns master could not populate (custom-object
        targets, typed values) are hydrated on full reads only, so all
        columns of a table follow the same rule. ``complete`` hydrates every
        column on every active-record read (full, snapshot, search).
        """
        if hydration == "complete":
            return [], list(associations)
        if incremental:
            return [], []
        if association_value_mode == "typed":
            return [], list(associations)
        builtin = self._legacy_associations.get(table_name, ())
        embedded = [name for name in associations if name in builtin]
        return embedded, [name for name in associations if name not in builtin]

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
            self._association_hydration(options),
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
        association_hydration = self._association_hydration(table_options)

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
            "association_hydration": association_hydration,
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
        # Master's v2 catalog. The v3/date-versioned catalogs list extra
        # properties, which would add columns to existing tables. Standard
        # tables keep master's name-addressed route; custom objects must use
        # their objectTypeId, because HubSpot answers a custom object's name
        # with 400 "Unable to infer object type" on every route (so master's
        # name-addressed custom tables could never be read).
        api_type = self._get_api_object_type(object_type)
        url = f"{self.base_url}/properties/v2/{api_type}/properties"

        try:
            resp = self._http.get(url, operation="properties GET")
            if resp.status_code != 200:
                raise RuntimeError(
                    f"HubSpot Properties API error for {object_type}: "
                    f"status={resp.status_code}"
                )

            try:
                properties = resp.json()
            except ValueError:
                raise RuntimeError(
                    f"Malformed HubSpot properties response for {object_type}"
                ) from None
            if not isinstance(properties, list):
                # Master's v2 route returns a bare array of property dicts.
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
        # A snapshot is a full read: legacy embeds built-in targets on the
        # list call and reads the rest per parent; complete reads all per parent.
        embedded, hydrated = self._association_plan(
            table_name,
            associations,
            association_value_mode,
            metadata.get("association_hydration", "legacy"),
            False,
        )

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
                            table_name, property_names, embedded, after, archived=False,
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
                            table_name, unique_records, hydrated, association_value_mode,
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

    def read_table_deletes(self, table_name, start_offset, table_options):
        """Read archived records in ``(checkpoint, init_ts]``, as on v0.1.0.

        The offset keeps v0.1.0's meaning: the latest ``archivedAt`` emitted
        (or the incoming checkpoint when nothing new was archived), capped at
        the init-time bound. ``max_records_per_batch`` caps the rows returned
        per call. HubSpot lists archives in ID order, not ``archivedAt``
        order, so every call scans the full window (deduplicated and
        validated, spooled to a temporary SQLite file rather than memory)
        and cuts the batch at the earliest archive times, never inside a
        group sharing one ``archivedAt``. The next call's strict
        ``archivedAt > checkpoint`` filter therefore skips nothing, and no
        checkpoint is returned for a partially scanned window.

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

        upper = _archive_time(self._init_ts)
        checkpoint = (
            _archive_time(start["updatedAt"])
            if "updatedAt" in start
            else None
        )
        if checkpoint is not None and checkpoint >= upper:
            return iter([]), start

        metadata = self.read_table_metadata(table_name, table_options)
        spool = HubspotArchiveSpool()
        try:
            self._spool_archives(
                spool, table_name, metadata.get("property_names", []), upper, checkpoint
            )
            cutoff = spool.cutoff(self._parse_max_records(table_options))
        except BaseException:
            spool.close()
            raise
        if cutoff is None:
            spool.close()
            return iter([]), ({"updatedAt": start["updatedAt"]} if "updatedAt" in start else {})
        # The checkpoint is published only once the whole window is scanned.
        return (
            self._archive_rows(spool, cutoff, table_name, metadata),
            {"updatedAt": min(cutoff, self._init_ts)},
        )

    def _archive_rows(self, spool, cutoff, table_name, metadata):
        """Stream spooled archive rows up to ``cutoff`` as delete rows."""
        for archived, record in spool.rows(cutoff):
            # Association columns stay [] on delete rows, as on v0.1.0.
            row = self._transform_single_record(
                record,
                table_name,
                metadata.get("associations", []),
                metadata.get("association_value_mode", "ids"),
                metadata.get("property_names", []),
                metadata.get("numeric_value_mode", "bigint"),
            )
            row["updatedAt"] = archived
            yield row

    def _spool_archives(self, spool, table_name, properties, upper, checkpoint):
        """Scan every archive page into ``spool``: each ID once, in
        ``(checkpoint, upper]``, validated, with cursor cycles rejected."""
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
                key = _archived_record_identity(record, spool.seen, upper, checkpoint)
                if key is None:
                    continue
                identity, archived = key
                spool.add(
                    archived.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
                    {**record, "id": identity},
                )
            if next_after is None:
                return
            _remember_archive_cursor(spool.seen, next_after)
            after = next_after
            time.sleep(0.1)

    def _read_data(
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
        associations = metadata.get("associations", [])
        association_value_mode = metadata.get("association_value_mode", "ids")
        embedded, hydrated = self._association_plan(
            table_name,
            associations,
            association_value_mode,
            metadata.get("association_hydration", "legacy"),
            incremental,
        )

        # Only cap on the incremental path — full-refresh snapshots need
        # to drain everything in a single call to keep the snapshot atomic.
        max_records = self._parse_max_records(table_options) if incremental else None

        checkpoint = start_offset.get("updatedAt") if start_offset else None
        boundary_id = start_offset.get("updatedAtId") if start_offset else None
        if boundary_id is not None and (not checkpoint or not str(boundary_id).strip()):
            raise RuntimeError("Malformed HubSpot timestamp tie cursor")
        # Every incremental read first drains the checkpoint timestamp itself
        # (EQ, by object ID), then walks strictly past it. A checkpoint without
        # updatedAtId (v0.1.0's offsets, and this connector's own between-tie
        # offsets) promises nothing about rows at that timestamp, so the read is
        # GTE, as on v0.1.0: rows tied at the checkpoint are re-read and the PK
        # merge stays idempotent. With updatedAtId the drain resumes after that
        # ID (keyset), which is the only path that skips checkpoint-tied rows.
        boundary = None
        if incremental and checkpoint:
            boundary = (checkpoint, str(boundary_id) if boundary_id is not None else None)
        scan = HubspotIncrementalScan(
            checkpoint,
            boundary,
            start_offset or {},
            max_records,
        )
        if incremental:
            self._scan_incremental(
                table_name, property_names, metadata.get("cursor_property_field"), scan
            )
        else:
            self._scan_full_refresh(table_name, property_names, embedded, scan)

        # Hydrate once per read, not once per page: the association batch-read
        # API accepts 1000 inputs per POST, so collecting parents across
        # 100-record pages cuts association POST volume by up to 10x. The
        # association reader still chunks and reconciles per parent.
        self._hydrate_associations(
            table_name, scan.raw_records, hydrated, association_value_mode
        )
        # Transform records
        all_records = self._transform_records(
            scan.raw_records,
            table_name,
            associations,
            association_value_mode,
            property_names,
            metadata.get("numeric_value_mode", "bigint"),
        )

        # As on v0.1.0: cap an incremental cursor at the init-time bound so
        # the next call eventually short-circuits; a full read returns the
        # real latest updatedAt.
        latest_updated = scan.latest_updated
        if incremental and latest_updated and latest_updated > self._init_ts:
            latest_updated = self._init_ts

        offset = {"updatedAt": latest_updated} if latest_updated else {}
        if scan.boundary is not None and scan.boundary[1] is not None:
            # A partial tie group resumes at its own timestamp, after its ID.
            offset = {"updatedAt": scan.boundary[0], "updatedAtId": scan.boundary[1]}
        return all_records, offset

    def _scan_full_refresh(self, table_name, property_names, associations, scan):
        """Buffer every active-object page, validating snapshot identities."""
        snapshot_ids, snapshot_cursors = set(), set()
        while True:
            # Use objects API for full refresh
            records, scan.after = self._fetch_full_refresh_batch(
                table_name, property_names, associations, scan.after, archived=False
            )
            _validate_snapshot_page(records, scan.after, snapshot_ids, snapshot_cursors)
            if not records:
                break
            scan.raw_records.extend(records)
            scan.observe(records)
            if scan.after is None:
                break
            # Rate limiting
            time.sleep(0.1)

    def _scan_incremental(self, table_name, property_names, cursor_property_field, scan):
        """Buffer search pages past the checkpoint, draining timestamp ties."""
        while True:
            tie_query = scan.boundary is not None
            # Use search API for incremental reads
            records, scan.after, _ = self._fetch_incremental_batch(
                table_name,
                property_names,
                cursor_property_field,
                scan.request_offset,
                scan.after,
                scan.boundary,
                scan.page_limit(),
            )
            if tie_query:
                records, tie_page_last_id, tie_search_cap = scan.accept_tie_page(records)
                cap_timestamp = None
            else:
                records, cap_timestamp = scan.accept_search_page(records)
                tie_page_last_id, tie_search_cap = None, False
                if cap_timestamp is not None and cap_timestamp > self._init_ts:
                    # Never restart a 10k-capped walk past the init time:
                    # with no upper bound (as on v0.1.0) records modified
                    # during the read could otherwise keep it running. The
                    # dropped cap-timestamp rows are newer than init_ts, and
                    # the capped offset re-reads them on the next run.
                    scan.raw_records.extend(records)
                    scan.observe(records)
                    break

            if not records:
                continue_read, pause = scan.empty_page(tie_query, tie_search_cap, cap_timestamp)
                if not continue_read:
                    break
                if pause:
                    time.sleep(0.1)
                continue

            if not tie_query and cap_timestamp is None and scan.overflows(records):
                break

            scan.raw_records.extend(records)
            # Update latest timestamp
            scan.observe(records)
            if not scan.advance(tie_query, tie_page_last_id, tie_search_cap, cap_timestamp):
                break

            # Rate limiting
            time.sleep(0.1)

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
        url = f"{self.base_url}/crm/v3/objects/{api_type}?limit=100&archived={archived_param}"

        if after is not None:
            url += f"&after={after}"
        if property_names:
            url += f"&properties={','.join(property_names)}"
        if associations:
            # Master's embedded associations (legacy mode only); complete
            # hydration reads them per parent instead.
            url += f"&associations={','.join(associations)}"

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

    def _fetch_incremental_batch(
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
        search_body = _search_body(
            cursor_property_field, start_offset, boundary, limit, property_names
        )

        if after is not None:
            search_body["after"] = after

        api_type = self._get_api_object_type(table_name)
        url = f"{self.base_url}/crm/v3/objects/{api_type}/search"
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

    _decimal_property = staticmethod(decimal_property)
    _typed_association_type = staticmethod(typed_association_type)
    _extract_associations = staticmethod(extract_associations)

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

    def test_connection(self) -> dict:
        """Test the connection to HubSpot API"""
        try:
            url = f"{self.base_url}/crm/v3/objects/contacts?limit=1"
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
