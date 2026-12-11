import json
import time
import warnings
from datetime import datetime, timezone
from typing import Dict, Iterator, List, Tuple

import requests
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DataType,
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

# Master's (v0.1.0) routes. Existing tables must keep reading the same API
# surface: HubSpot's date-versioned routes return a different property
# catalog, which would change existing table schemas.
HUBSPOT_SCHEMA_ROUTE = "/crm/v3/schemas"
ASSOCIATION_HYDRATION_MODES = ("legacy", "complete")


class HubspotLakeflowConnect(LakeflowConnect):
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
        # Cache for discovered schemas to avoid repeated API calls
        self._schema_cache = {}
        # Cache for table metadata
        self._metadata_cache = {}
        self._custom_objects = None
        self._custom_objects_failure = None
        self._custom_object_types = {}
        self._custom_object_configs = {}

        # Freeze the upper cursor bound at init time so read_table returns a
        # stable cursor across microbatches in a single Trigger.AvailableNow
        # trigger.  Without this, the connector would chase continuously
        # arriving updatedAt timestamps indefinitely.  HubSpot timestamps are
        # ISO 8601 with milliseconds (e.g. "2026-04-23T12:34:56.789Z").
        self._init_ts = (
            datetime.now(timezone.utc)
            .strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3]
            + "Z"
        )

        # Centralized object metadata configuration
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
                "supports_deletes": False,  # HubSpot doesn't support archived queries for calls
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

    def _post_association_read(
        self, kind: str, url: str, body: dict, min_interval: float
    ) -> dict:
        """POST to HubSpot's idempotent association batch-read endpoint."""
        response = self._http.post(
            url, body, operation=f"{kind} POST", kind=kind, min_interval=min_interval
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
            url, operation="association GET", params=params,
            kind=kind, min_interval=min_interval,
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

        # A failed discovery is stable for this connector instance. Retrying it
        # for metadata and every microbatch would repeatedly stall standard reads.
        if self._custom_objects_failure is None:
            try:
                standard_tables.extend(self._discover_custom_objects())
            except RuntimeError as exc:
                self._custom_objects_failure = str(exc)
                warnings.warn(
                    "HubSpot custom-object discovery unavailable; listing standard "
                    f"tables only, and CRM reads fail closed: {exc}",
                    RuntimeWarning,
                    stacklevel=2,
                )

        return standard_tables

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
        try:
            resp = self._get_custom_schemas()
        except requests.RequestException as exc:
            raise RuntimeError("HubSpot schema discovery request failed") from exc
        if resp.status_code == 403:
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
            alias = name.lower()
            if (
                alias in self._object_config
                or alias in custom_types
                or object_type in names_by_type
            ):
                raise RuntimeError("HubSpot custom schema has a conflicting identity")
            custom_types[alias] = object_type
            names_by_type[object_type] = alias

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
                    # HubSpot auto-creates association definitions between a new
                    # custom object and internal object types the connector does
                    # not model (for example 0-18 communication, 0-116 postal
                    # mail, 0-51 conversation session, 0-4 engagement). There is
                    # no table to attach an association column to, so skip the
                    # edge instead of failing discovery for every table.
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
        """Gate a table read on a complete, discovered view of the schema.

        A failed custom-object discovery is cached for the connector instance.
        Reading a standard table anyway would use only the built-in
        association lists: columns a successful run adds (for example a
        contacts.<custom_object> column) would go missing, rows written in
        the degraded run would keep them empty, and a later healthy run only
        repairs rows that change again. Fail the read instead, naming the
        discovery failure so the pipeline error alone is debuggable.
        """
        supported_tables = self.list_tables()
        if table_name not in supported_tables:
            detail = (
                " Custom-object discovery failed earlier: "
                f"{self._custom_objects_failure}."
                if self._custom_objects_failure
                else ""
            )
            raise ValueError(
                f"Unsupported table: {table_name}. "
                f"Supported tables are: {supported_tables}.{detail}"
            )
        if self._custom_objects_failure is not None:
            raise RuntimeError(
                "HubSpot custom-object discovery failed earlier: "
                f"{self._custom_objects_failure}. Refusing to read "
                f"{table_name} with a schema that is missing custom "
                "association columns."
            )

    def _supports_deletes(self, table_name, table_options):
        enabled = self._get_object_config(table_name).get("supports_deletes", False)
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
            self._association_hydration(options),
            options.get("custom_object_deletes", "false"),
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
        association_hydration = self._association_hydration(table_options)

        # Use cdc_with_deletes only for tables that support archived queries
        supports_deletes = self._supports_deletes(table_name, table_options)
        ingestion_type = "cdc_with_deletes" if supports_deletes else "cdc"
        if self._association_sync_mode(table_options) == "full_refresh":
            ingestion_type = "snapshot"

        return {
            "primary_keys": config["primary_keys"],
            "cursor_field": config["cursor_field"],
            "cursor_property_field": config["cursor_property_field"],
            "property_names": property_names,
            "associations": associations,
            "association_value_mode": association_value_mode,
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

        if isinstance(properties, list):
            for prop in properties:
                prop_name = prop.get("name", "")
                prop_type = prop.get("type", "string")

                # Map HubSpot property types to Spark types
                spark_type = self._map_hubspot_type_to_spark(prop_type)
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
            resp = requests.get(url, headers=self.auth_header, timeout=60)
            if resp.status_code != 200:
                raise RuntimeError(
                    f"HubSpot Properties API error for {object_type}: "
                    f"{resp.status_code} {resp.text}"
                )

            properties = resp.json()
            if not isinstance(properties, list):
                # Master's v2 route returns a bare array of property dicts.
                raise RuntimeError(
                    f"Malformed HubSpot properties response for {object_type}"
                )
            return properties
        except Exception as e:
            # Re-raise (don't return an error dict): callers iterate this as a
            # list of property dicts, so a dict here turns a real API error into
            # an unrelated TypeError far downstream.
            raise RuntimeError(
                f"Failed to get object properties for {object_type}: {e}"
            ) from e

    def _map_hubspot_type_to_spark(self, hubspot_type: str) -> DataType:
        """
        Map HubSpot property types to Spark DataTypes
        Following the requirement: strings -> StringType, integers -> LongType
        """
        type_mapping = {
            "string": StringType(),
            "enumeration": StringType(),
            "bool": BooleanType(),  # Keep boolean as boolean for better data handling
            "number": LongType(),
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
        self._validate_supported_table(table_name)

        # Determine if this is an incremental read
        is_incremental = (
            start_offset is not None and start_offset.get("updatedAt") is not None
        )
        if self._association_sync_mode(table_options) == "full_refresh":
            is_incremental = False
            start_offset = {}

        return self._read_data(
            table_name,
            start_offset,
            incremental=is_incremental,
            table_options=table_options,
        )

    def read_table_deletes(
        self, table_name: str, start_offset: dict, table_options: Dict[str, str]
    ) -> (Iterator[dict], dict):
        """
        Read deleted (archived) records from HubSpot API.

        HubSpot uses "archived" status to represent deleted records. This method
        fetches all archived records and filters them client-side for incremental reads.

        Internally uses archivedAt for filtering, but copies it to updatedAt in the
        output records and offset for consistency with the normal read flow cursor.

        Args:
            table_name: Name of the table to read deleted records from
            start_offset: Dictionary containing cursor information for incremental reads
                         (uses 'updatedAt' key, which stores archivedAt values)
            table_options: Additional options for reading

        Returns:
            Tuple of (deleted_records, new_offset) where updatedAt contains archivedAt value
        """
        self._validate_supported_table(table_name)

        # Short-circuit once the cursor has caught up to the init-time cap,
        # so Trigger.AvailableNow can terminate.
        if (
            start_offset
            and start_offset.get("updatedAt", "") >= self._init_ts
        ):
            return [], start_offset

        # Get discovered properties (no associations needed for deletes)
        metadata = self.read_table_metadata(table_name, table_options)
        property_names = metadata.get("property_names", [])

        max_records = self._parse_max_records(table_options)

        all_records = []
        after = None
        # Use updatedAt from offset (which stores archivedAt values for delete flow)
        checkpoint = start_offset.get("updatedAt") if start_offset else None
        latest_archived = checkpoint

        while True:
            # Fetch archived records using the Objects API with archived=true
            records, after = self._fetch_full_refresh_batch(
                table_name, property_names, associations=[], after=after, archived=True
            )

            if not records:
                break

            # Filter client-side for incremental deletes based on archivedAt (from raw records)
            if checkpoint:
                records = [r for r in records if r.get("archivedAt", "") > checkpoint]

            # Transform records. Association columns stay [] on delete rows,
            # as on master.
            transformed_records = self._transform_records(
                records,
                table_name,
                metadata.get("associations", []),
                metadata.get("association_value_mode", "ids"),
            )

            # Copy archivedAt to updatedAt for consistency with normal flow cursor
            for i, transformed in enumerate(transformed_records):
                archived_at = records[i].get("archivedAt")
                if archived_at:
                    transformed["updatedAt"] = archived_at
                    if not latest_archived or archived_at > latest_archived:
                        latest_archived = archived_at

            all_records.extend(transformed_records)

            if not after:
                break

            # Stop if we've hit the per-microbatch record cap. The next
            # microbatch resumes from latest_archived via the cursor filter.
            if max_records is not None and len(all_records) >= max_records:
                break

            # Rate limiting
            time.sleep(0.1)

        # Cap the returned cursor at the init-time bound so the next call
        # eventually short-circuits.
        if latest_archived and latest_archived > self._init_ts:
            latest_archived = self._init_ts

        # Return offset with updatedAt key for consistency with normal flow
        offset = {"updatedAt": latest_archived} if latest_archived else {}
        return all_records, offset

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
        ):
            return [], start_offset

        # Get discovered properties and object configuration
        metadata = self.read_table_metadata(table_name, table_options)
        property_names = metadata.get("property_names", [])
        cursor_property_field = metadata.get("cursor_property_field")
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

        raw_records = []
        after = None
        checkpoint = start_offset.get("updatedAt") if start_offset else None
        latest_updated = checkpoint

        while True:
            if incremental:
                # Use search API for incremental reads
                records, after, updated_time = self._fetch_incremental_batch(
                    table_name,
                    property_names,
                    cursor_property_field,
                    start_offset,
                    after,
                )
                if updated_time and (
                    not latest_updated or updated_time > latest_updated
                ):
                    latest_updated = updated_time
            else:
                # Use objects API for full refresh
                records, after = self._fetch_full_refresh_batch(
                    table_name, property_names, embedded, after, archived=False
                )

            if not records:
                break

            raw_records.extend(records)

            # Update latest timestamp
            for record in records:
                updated_at = record.get("updatedAt")
                if updated_at and (not latest_updated or updated_at > latest_updated):
                    latest_updated = updated_at

            if not after:
                break

            # Stop if we've hit the per-microbatch record cap. The next
            # microbatch resumes from latest_updated via the cursor filter.
            if max_records is not None and len(raw_records) >= max_records:
                break

            # Rate limiting
            time.sleep(0.1)

        # Hydrate once per read, not once per page: the association batch-read
        # API accepts 1000 inputs per POST, so collecting parents across
        # 100-record pages cuts association POST volume by up to 10x. The
        # association reader still chunks and reconciles per parent.
        self._hydrate_associations(
            table_name, raw_records, hydrated, association_value_mode
        )
        # Transform records
        all_records = self._transform_records(
            raw_records, table_name, associations, association_value_mode
        )

        # Cap the returned cursor at the init-time bound so the next call
        # eventually short-circuits.
        if incremental and latest_updated and latest_updated > self._init_ts:
            latest_updated = self._init_ts

        offset = {"updatedAt": latest_updated} if latest_updated else {}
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
        url = f"{self.base_url}/crm/v3/objects/{api_type}?limit=100&archived={archived_param}"

        if after:
            url += f"&after={after}"
        if property_names:
            url += f"&properties={','.join(property_names)}"
        if associations:
            # Master's embedded associations (legacy mode only); complete
            # hydration reads them per parent instead.
            url += f"&associations={','.join(associations)}"

        resp = requests.get(url, headers=self.auth_header, timeout=60)
        if resp.status_code != 200:
            raise Exception(
                f"HubSpot API error for {table_name}: {resp.status_code} {resp.text}"
            )

        data = resp.json()
        records = data.get("results", [])
        next_after = data.get("paging", {}).get("next", {}).get("after")

        return records, next_after

    def _fetch_incremental_batch(
        self,
        table_name: str,
        property_names: List[str],
        cursor_property_field: str,
        start_offset: dict,
        after: str = None,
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

        search_body = {
            "filterGroups": [
                {
                    "filters": [
                        {
                            "propertyName": cursor_property_field,
                            "operator": "GTE",
                            "value": str(last_updated_ms),
                        }
                    ]
                }
            ],
            "sorts": [
                {"propertyName": cursor_property_field, "direction": "ASCENDING"}
            ],
            "limit": 100,
            "properties": property_names or [],
        }

        if after:
            search_body["after"] = after

        api_type = self._get_api_object_type(table_name)
        url = f"{self.base_url}/crm/v3/objects/{api_type}/search"
        resp = requests.post(url, headers=self.auth_header, json=search_body, timeout=60)

        if resp.status_code != 200:
            raise Exception(
                f"HubSpot API error for {table_name}: {resp.status_code} {resp.text}"
            )

        data = resp.json()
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
    ) -> List[Dict]:
        """Transform HubSpot records by flattening properties and associations"""
        return [
            self._transform_single_record(
                record, table_name, associations, association_value_mode
            )
            for record in records
        ]

    def _transform_single_record(
        self,
        record: Dict,
        table_name: str,
        associations: List[str] | None = None,
        association_value_mode: str = "ids",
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
            transformed_record["properties"] = self._sanitize_properties(record["properties"])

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

    def _sanitize_properties(self, properties: Dict) -> Dict:
        """Convert empty strings to None in properties dict.

        HubSpot API returns empty strings "" instead of null for many fields,
        which causes issues when parsing to typed schemas (e.g., LongType).
        """
        if not properties:
            return properties
        return {k: (None if v == "" else v) for k, v in properties.items()}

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
            url = f"{self.base_url}/crm/v3/objects/contacts?limit=1"
            resp = requests.get(url, headers=self.auth_header, timeout=60)

            if resp.status_code == 200:
                return {"status": "success", "message": "Connection successful"}
            else:
                return {
                    "status": "error",
                    "message": f"API error: {resp.status_code} {resp.text}",
                }
        except Exception as e:
            return {"status": "error", "message": f"Connection failed: {str(e)}"}
