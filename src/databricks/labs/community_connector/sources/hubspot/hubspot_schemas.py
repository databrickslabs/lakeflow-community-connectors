"""Custom-object schema validation and table-name allocation for HubSpot.

Pure helpers for custom-object discovery: they validate the schemas API
payload, give each custom object a table name that cannot collide with a
standard CRM table, and map the association edges HubSpot declares. The
connector owns the request and the cached discovery state.
"""

from typing import Dict, List


def _custom_table_alias(name, object_type, reserved, custom_types):
    alias = name.lower()
    if alias in reserved:
        alias = f"custom_{alias}"
    if alias in reserved or alias in custom_types:
        alias = f"{alias}_{object_type.replace('-', '_')}"
    if alias in reserved or alias in custom_types:
        raise RuntimeError("HubSpot custom schema has a conflicting identity")
    return alias


def _validated_custom_schemas(schemas, standard_types, names_by_type) -> list:
    """Return the custom schemas, rejecting malformed or conflicting ones.

    Standard object schemas are skipped. A custom schema needs a ``2-``
    objectTypeId and a name that is unique case-insensitively.
    """
    source_names = set()
    custom_schemas = []
    for schema in schemas:
        if not isinstance(schema, dict):
            raise RuntimeError("Malformed HubSpot custom schema")
        object_type = schema.get("objectTypeId")
        name = schema.get("name")
        if object_type in standard_types:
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
    return custom_schemas


def _allocate_custom_table_names(custom_schemas, names_by_type, reserved_names) -> dict:
    """Map each custom table name to its objectTypeId, naming each type in place.

    Reserve the plain names of custom schemas first so a schema that already
    owns a table name keeps it; only then hand out the prefixed aliases for
    names colliding with the standard CRM tables. ``names_by_type`` gains an
    entry per custom type.
    """
    custom_types = {}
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
    return custom_types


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
