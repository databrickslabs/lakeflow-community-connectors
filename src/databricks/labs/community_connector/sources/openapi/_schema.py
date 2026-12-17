"""Map OpenAPI 3.0 / 3.1 and Swagger 2.0 schemas to Spark types.

The mapping builds an intermediate ``SchemaNode`` tree first. The tree yields
the ``StructType`` the framework expects, and it also says which values must
be rewritten before they are returned: a field kept as ``StringType`` because
its shape varies is stored as JSON text, and a raw dict in such a field would
otherwise be stored as Python repr.

Mapping decisions:

* ``integer`` -> ``LongType`` (never ``IntegerType``, which can overflow).
* ``number`` -> ``DoubleType``; ``boolean`` -> ``BooleanType``.
* ``string`` with ``format: date-time`` -> ``TimestampType``; ``format: date``
  -> ``DateType``; any other string -> ``StringType``.
* ``object`` with declared properties -> ``StructType``; nothing is flattened.
* ``array`` -> ``ArrayType`` of the item schema.
* A free-form object (``additionalProperties`` only), a recursive reference
  beyond the depth limit, or a shape that is not one of the above -> JSON text
  in ``StringType``. ``MapType`` is avoided because it stringifies nested values.
* ``allOf`` merges the properties of its members. ``oneOf``/``anyOf`` merge
  the properties of object alternatives, or collapse to one node when every
  alternative maps to the same node. Anything else becomes JSON text.
* Every field is nullable.
"""

import json
import logging
from dataclasses import dataclass
from typing import Any, Optional

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DataType,
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from databricks.labs.community_connector.sources.openapi._refs import RefResolver

_LOG = logging.getLogger(__name__)

MAX_SCHEMA_DEPTH = 12
# Shared $ref subgraphs are expanded once per path through them, so the tree can
# grow exponentially with depth. Past this many object nodes per table, deeper
# objects are kept as JSON text, which keeps the schema build bounded.
MAX_SCHEMA_OBJECTS = 5000


@dataclass(frozen=True)
class SchemaNode:
    """One node of a mapped schema.

    ``kind`` is ``scalar``, ``json``, ``object`` or ``array``. ``fields`` is set
    for objects and ``item`` for arrays.
    """

    kind: str
    spark_type: DataType
    fields: tuple = ()
    item: Optional["SchemaNode"] = None

    @property
    def needs_rewrite(self) -> bool:
        """Whether values of this node must be visited before they are returned.

        Objects are always visited because an empty dict in a struct field is
        rejected by the framework; it has to become ``None``.
        """
        if self.kind in ("json", "object"):
            return True
        return self.kind == "array" and self.item is not None and self.item.needs_rewrite


_JSON_TEXT = SchemaNode("json", StringType())


def _scalar(spark_type: DataType) -> SchemaNode:
    return SchemaNode("scalar", spark_type)


def _object_node(fields: list[tuple[str, SchemaNode]]) -> SchemaNode:
    struct = StructType([StructField(name, node.spark_type, True) for name, node in fields])
    return SchemaNode("object", struct, fields=tuple(fields))


def _array_node(item: SchemaNode) -> SchemaNode:
    return SchemaNode("array", ArrayType(item.spark_type, True), item=item)


def add_string_column(node: SchemaNode, name: str) -> SchemaNode:
    """The object ``node`` with one more top-level, nullable string column."""
    return _object_node([*node.fields, (name, _scalar(StringType()))])


def _declared_type(schema: dict) -> Optional[str]:
    """The schema's ``type``, with ``null`` removed (OpenAPI 3.1 type arrays).

    Returns ``"multiple"`` when more than one non-null type is declared, which
    callers treat as an unknown shape.
    """
    declared = schema.get("type")
    if isinstance(declared, list):
        members = [member for member in declared if member != "null"]
        return members[0] if len(members) == 1 else "multiple"
    return declared if isinstance(declared, str) else None


def _is_string_literal(schema: dict) -> bool:
    """A schema pinned to one string (``const``) or to strings only (``enum``)."""
    if isinstance(schema.get("const"), str):
        return True
    enum = schema.get("enum")
    return isinstance(enum, list) and bool(enum) and all(isinstance(v, str) for v in enum)


def _string_node(schema: dict) -> SchemaNode:
    fmt = schema.get("format")
    if fmt == "date-time":
        return _scalar(TimestampType())
    if fmt == "date":
        return _scalar(DateType())
    return _scalar(StringType())


class SchemaBuilder:
    """Builds ``SchemaNode`` trees from schema objects in a resolved document."""

    def __init__(self, resolver: RefResolver) -> None:
        self._resolver = resolver
        self._objects_left = MAX_SCHEMA_OBJECTS
        self._budget_warned = False

    def build(self, schema: Any, base: str) -> SchemaNode:
        """Map ``schema`` (found in the document at ``base``) to a node."""
        self._objects_left = MAX_SCHEMA_OBJECTS
        self._budget_warned = False
        return self._build(schema, base, (), 0)

    def _take_object_budget(self) -> bool:
        """Charge one object node to the current build. False once the budget is spent.

        Plain objects and allOf/oneOf merges both count, because composed $ref chains
        are the usual way a shared subgraph grows.
        """
        if self._objects_left > 0:
            self._objects_left -= 1
            return True
        if not self._budget_warned:
            self._budget_warned = True
            _LOG.warning(
                "schema has more than %d object nodes; deeper objects are kept as JSON text",
                MAX_SCHEMA_OBJECTS,
            )
        return False

    def properties_of(self, schema: Any, base: str) -> Optional[dict[str, tuple[Any, str]]]:
        """Properties an object schema declares, including allOf and oneOf members.

        Returns ``name -> (subschema, base)``, or ``None`` if the schema is not
        object-like or declares no properties. Used to find the records array in
        a response envelope before the record schema is built.
        """
        acc: dict[str, list[tuple[Any, str, tuple]]] = {}
        if not self._collect(schema, base, (), 0, acc) or not acc:
            return None
        return {name: (entries[0][0], entries[0][1]) for name, entries in acc.items()}

    def is_null_schema(self, schema: Any, base: str) -> bool:
        target, _, _ = self._resolver.deref(schema, base)
        return isinstance(target, dict) and _declared_type(target) == "null"

    def _build(self, schema: Any, base: str, stack: tuple, depth: int) -> SchemaNode:
        if depth > MAX_SCHEMA_DEPTH or not isinstance(schema, dict):
            return _JSON_TEXT
        if "$ref" in schema:
            target, target_base, key = self._resolver.deref(schema, base)
            if key in stack:
                # A recursive type: the inner occurrence is kept as JSON text.
                return _JSON_TEXT
            return self._build(target, target_base, stack + (key,), depth + 1)
        if "allOf" in schema or "oneOf" in schema or "anyOf" in schema:
            return self._combine(schema, base, stack, depth)

        declared = _declared_type(schema)
        if declared == "object" or (declared is None and "properties" in schema):
            return self._object(schema, base, stack, depth)
        if declared == "array" or (declared is None and "items" in schema):
            items = schema.get("items")
            if isinstance(items, dict):
                return _array_node(self._build(items, base, stack, depth + 1))
            return _array_node(_JSON_TEXT)
        if declared == "string":
            return _string_node(schema)
        if declared == "integer":
            return _scalar(LongType())
        if declared == "number":
            return _scalar(DoubleType())
        if declared == "boolean":
            return _scalar(BooleanType())
        if declared is None and _is_string_literal(schema):
            return _scalar(StringType())
        return _JSON_TEXT

    def _object(self, schema: dict, base: str, stack: tuple, depth: int) -> SchemaNode:
        props = schema.get("properties")
        if not isinstance(props, dict) or not props:
            # A free-form map has no columns to declare, so it is kept as JSON text.
            return _JSON_TEXT
        if not self._take_object_budget():
            return _JSON_TEXT
        fields = [(name, self._build(sub, base, stack, depth + 1)) for name, sub in props.items()]
        return _object_node(fields)

    def _combine(self, schema: dict, base: str, stack: tuple, depth: int) -> SchemaNode:
        acc: dict[str, list[tuple[Any, str, tuple]]] = {}
        if self._collect(schema, base, stack, depth, acc) and acc:
            return self._object_from(acc, depth)
        if "allOf" in schema and len(schema["allOf"]) == 1 and "oneOf" not in schema:
            return self._build(schema["allOf"][0], base, stack, depth + 1)
        alternatives = schema.get("oneOf", schema.get("anyOf")) or []
        nodes = [
            self._build(alt, base, stack, depth + 1)
            for alt in alternatives
            if not self.is_null_schema(alt, base)
        ]
        if nodes and all(node == nodes[0] for node in nodes):
            return nodes[0]
        return _JSON_TEXT

    def _object_from(self, acc: dict, depth: int) -> SchemaNode:
        if not self._take_object_budget():
            return _JSON_TEXT
        fields = []
        for name, entries in acc.items():
            nodes = [self._build(sub, base, stack, depth + 1) for sub, base, stack in entries]
            # Conflicting definitions of one property are kept as JSON text.
            node = nodes[0] if all(other == nodes[0] for other in nodes) else _JSON_TEXT
            fields.append((name, node))
        return _object_node(fields)

    def _collect(
        self,
        schema: Any,
        base: str,
        stack: tuple,
        depth: int,
        acc: dict[str, list[tuple[Any, str, tuple]]],
    ) -> bool:
        """Merge the properties of an object-like schema into ``acc``.

        Returns False when the schema cannot be an object. A schema that is
        neutral (for example only a description) returns True and adds nothing.
        """
        if depth > MAX_SCHEMA_DEPTH or not isinstance(schema, dict):
            return False
        if "$ref" in schema:
            target, target_base, key = self._resolver.deref(schema, base)
            if key in stack:
                return False
            return self._collect(target, target_base, stack + (key,), depth + 1, acc)
        declared = _declared_type(schema)
        if declared not in (None, "object"):
            return False
        props = schema.get("properties")
        if isinstance(props, dict):
            for name, sub in props.items():
                acc.setdefault(name, []).append((sub, base, stack))
        for member in schema.get("allOf") or []:
            if not self._collect(member, base, stack, depth + 1, acc):
                return False
        for keyword in ("oneOf", "anyOf"):
            for alt in schema.get(keyword) or []:
                if self.is_null_schema(alt, base):
                    continue
                if not self._collect(alt, base, stack, depth + 1, acc):
                    return False
        return True


def normalize_record(node: SchemaNode, value: Any) -> Any:
    """Rewrite one raw value so the framework can store it under ``node``.

    * JSON-text nodes: a dict or list becomes JSON text. A string is kept as is.
    * Objects: an empty dict becomes ``None`` (the framework rejects ``{}``).
    * Everything else is returned unchanged, so raw parsed JSON reaches the
      framework and its type coercion applies.
    """
    if value is None:
        return None
    if node.kind == "json":
        if isinstance(value, str):
            return value
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    if node.kind == "object":
        if not isinstance(value, dict):
            return value
        if not value:
            return None
        for name, child in node.fields:
            if name in value:
                value[name] = normalize_record(child, value[name])
        return value
    if node.kind == "array" and isinstance(value, list) and node.needs_rewrite:
        return [normalize_record(node.item, item) for item in value]
    return value


__all__ = [
    "MAX_SCHEMA_DEPTH",
    "SchemaBuilder",
    "SchemaNode",
    "add_string_column",
    "normalize_record",
]
