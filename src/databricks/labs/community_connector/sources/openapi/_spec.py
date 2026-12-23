"""Read an OpenAPI 3.0 / 3.1 or Swagger 2.0 document into GET collection operations.

Only GET operations are listed. A GET operation becomes a table when its
success response is JSON and carries a collection: either a top-level array,
or an object with one array property (or one of the common envelope names
``data``, ``items``, ``results``, ``records``, ``value``). Other operations are
not listed.
"""

import re
from dataclasses import dataclass
from typing import Any, Optional
from urllib.parse import urljoin, urlsplit

from databricks.labs.community_connector.sources.openapi._refs import (
    Loader,
    RefResolver,
)
from databricks.labs.community_connector.sources.openapi._schema import (
    SchemaBuilder,
    SchemaNode,
)

# Envelope property names, in the order they are preferred when a response
# object holds several arrays.
RECORD_ARRAY_NAMES = ("data", "items", "results", "records", "value")

_PATH_PLACEHOLDER = re.compile(r"\{([^{}]+)\}")
_SERVER_VARIABLE = re.compile(r"\{([^{}]+)\}")


@dataclass(frozen=True)
class Operation:
    """A GET operation with its shared and own parameters merged."""

    method: str
    path: str
    operation_id: str
    parameters: tuple
    response_schema: Any
    response_base: str
    response_headers: frozenset


@dataclass(frozen=True)
class Collection:
    """A listable table: an operation plus where its records sit in the response."""

    name: str
    operation: Operation
    records_path: str
    node: SchemaNode


def path_placeholders(path: str) -> list[str]:
    """Names of the ``{placeholders}`` in a path template, in order."""
    return _PATH_PLACEHOLDER.findall(path)


class ApiSpec:
    """A parsed OpenAPI or Swagger document with ``$ref`` resolution."""

    def __init__(self, document: Any, document_url: str, loader: Loader) -> None:
        if not isinstance(document, dict):
            raise ValueError("the OpenAPI document must be a JSON or YAML object")
        self.version = _detect_version(document)
        self.document = document
        self.document_url = document_url
        self._resolver = RefResolver(document, document_url, loader)
        self.schemas = SchemaBuilder(self._resolver)
        self._operations: Optional[list[Operation]] = None
        self._collections: Optional[list[Collection]] = None

    def default_base_url(self) -> str:
        """The base URL from ``servers`` (OpenAPI 3) or host/schemes/basePath (Swagger 2)."""
        if self.version == "openapi3":
            url = "/"
            servers = self.document.get("servers") or []
            if servers and isinstance(servers[0], dict) and isinstance(servers[0].get("url"), str):
                url = _substitute_server_variables(servers[0])
        else:
            host = self.document.get("host")
            base_path = self.document.get("basePath") or "/"
            schemes = self.document.get("schemes") or []
            if "https" in schemes:
                scheme = "https"
            elif schemes:
                scheme = str(schemes[0])
            else:
                scheme = urlsplit(self.document_url).scheme or "https"
            url = f"{scheme}://{host}{base_path}" if host else str(base_path)
        return self._absolute(url).rstrip("/")

    def _absolute(self, url: str) -> str:
        if urlsplit(url).scheme in ("http", "https"):
            return url
        if urlsplit(self.document_url).scheme not in ("http", "https"):
            raise ValueError(
                f"the document's server URL {url!r} is relative and no spec_url is known; "
                "set the base_url connection option"
            )
        return urljoin(self.document_url, url)

    def operations(self) -> list[Operation]:
        """Every GET operation, ordered by path."""
        if self._operations is None:
            self._operations = self._read_operations()
        return self._operations

    def collections(self) -> list[Collection]:
        """Listable tables, with deterministic unique names."""
        if self._collections is None:
            found: list[tuple[Operation, str, SchemaNode]] = []
            for operation in self.operations():
                if operation.response_schema is None:
                    continue
                located = self.find_records(operation.response_schema, operation.response_base)
                if located is None or located[1] is None:
                    continue
                records_path, item, item_base = located
                node = self.schemas.build(item, item_base)
                if node.kind == "object" and node.fields:
                    found.append((operation, records_path, node))
            self._collections = [
                Collection(name, operation, records_path, node)
                for name, operation, records_path, node in _assign_names(found)
            ]
        return self._collections

    def record_node(self, operation: Operation, records_path: str = "") -> tuple[str, SchemaNode]:
        """Records path and object node for ``operation``.

        ``records_path`` (a dotted property path) overrides auto-detection.
        Raises ``ValueError`` when the records cannot be found or are not objects.
        """
        if operation.response_schema is None:
            raise ValueError(f"{operation.method} {operation.path} has no JSON success response")
        located = self.find_records(
            operation.response_schema, operation.response_base, records_path
        )
        if located is None or located[1] is None:
            raise ValueError(
                f"{operation.method} {operation.path} does not declare an array of records "
                "in its success response"
            )
        path, item, item_base = located
        node = self.schemas.build(item, item_base)
        if node.kind != "object" or not node.fields:
            raise ValueError(
                f"the records of {operation.method} {operation.path} are not objects "
                "with declared properties, so they cannot be read as a table"
            )
        return path, node

    def response_properties(self, operation: Operation) -> dict[str, tuple[Any, str]]:
        """Top-level properties of the success response (empty if none)."""
        if operation.response_schema is None:
            return {}
        return self.schemas.properties_of(operation.response_schema, operation.response_base) or {}

    def declared_type(self, schema: Any, base: str) -> Optional[str]:
        """The schema's JSON type, with ``null`` ignored. ``None`` when not declared."""
        target, _, _ = self._resolver.deref(schema, base)
        if not isinstance(target, dict):
            return None
        declared = target.get("type")
        if isinstance(declared, list):
            declared = next((t for t in declared if t != "null"), None)
        return declared if isinstance(declared, str) else None

    def find_records(
        self, schema: Any, base: str, records_path: str = ""
    ) -> Optional[tuple[str, Any, str]]:
        """Locate the records array in a response schema.

        Returns ``(records_path, item_schema, item_base)`` or ``None`` when auto
        detection finds no array. ``item_schema`` may be ``None`` if the array
        declares no items. An explicit ``records_path`` that does not name an
        array raises ``ValueError``.
        """
        if records_path:
            return self._descend(schema, base, records_path)
        target, target_base, _ = self._resolver.deref(schema, base)
        if not isinstance(target, dict):
            return None
        if self._is_array(target):
            return ("", *self._items_of(target, target_base))
        props = self.schemas.properties_of(target, target_base)
        if not props:
            return None
        arrays = self._array_names(props)
        if not arrays:
            # One level of nesting: an envelope such as {"result": {"items": [...]}}.
            nested = []
            for name, (sub, sub_base) in props.items():
                inner = self._nested_array(sub, sub_base)
                if inner is not None:
                    nested.append(f"{name}.{inner}")
            if len(nested) != 1:
                return None
            return self._descend(target, target_base, nested[0])
        chosen = self._pick_array(arrays)
        if chosen is None or not self._is_envelope(chosen, props):
            return None
        sub, sub_base = props[chosen]
        return (chosen, *self._items_of(sub, sub_base))

    def _is_envelope(self, chosen: str, props: dict) -> bool:
        """Whether ``chosen`` is the records array of a response, not one field of an entity.

        A conventional name (data, items, ...) is taken as the envelope. Otherwise
        the array is the envelope only when no sibling property is an object,
        so an entity such as a Pet with a ``category`` object is not listed as a
        collection of its ``tags``.
        """
        if chosen in RECORD_ARRAY_NAMES:
            return True
        for name, (sub, sub_base) in props.items():
            if name != chosen and self._is_object_schema(sub, sub_base):
                return False
        return True

    def _is_object_schema(self, schema: Any, base: str) -> bool:
        target, target_base, _ = self._resolver.deref(schema, base)
        if not isinstance(target, dict):
            return False
        if self.declared_type(target, target_base) == "object":
            return True
        return self.declared_type(target, target_base) is None and (
            "properties" in target or "allOf" in target
        )

    def _array_names(self, props: dict) -> list[str]:
        return [
            name for name, (sub, sub_base) in props.items() if self._is_array_schema(sub, sub_base)
        ]

    @staticmethod
    def _pick_array(arrays: list[str]) -> Optional[str]:
        if len(arrays) == 1:
            return arrays[0]
        preferred = [name for name in RECORD_ARRAY_NAMES if name in arrays]
        return preferred[0] if preferred else None

    def _nested_array(self, schema: Any, base: str) -> Optional[str]:
        """The single array property of a nested object, if it has exactly one."""
        target, target_base, _ = self._resolver.deref(schema, base)
        if not isinstance(target, dict) or self._is_array(target):
            return None
        props = self.schemas.properties_of(target, target_base)
        if not props:
            return None
        arrays = self._array_names(props)
        chosen = self._pick_array(arrays)
        if chosen is None or not self._is_envelope(chosen, props):
            return None
        return chosen

    def _descend(self, schema: Any, base: str, records_path: str) -> tuple[str, Any, str]:
        current, current_base = schema, base
        for part in records_path.split("."):
            current, current_base, _ = self._resolver.deref(current, current_base)
            props = (
                self.schemas.properties_of(current, current_base)
                if isinstance(current, dict)
                else None
            )
            if not props or part not in props:
                raise ValueError(
                    f"records_path {records_path!r} does not name a property of the response"
                )
            current, current_base = props[part]
        current, current_base, _ = self._resolver.deref(current, current_base)
        if not isinstance(current, dict) or not self._is_array(current):
            raise ValueError(f"records_path {records_path!r} does not name an array")
        return (records_path, *self._items_of(current, current_base))

    def _is_array_schema(self, schema: Any, base: str) -> bool:
        target, target_base, _ = self._resolver.deref(schema, base)
        return isinstance(target, dict) and self._is_array(target)

    @staticmethod
    def _is_array(schema: dict) -> bool:
        declared = schema.get("type")
        if isinstance(declared, list):
            declared = next((t for t in declared if t != "null"), None)
        return declared == "array" or (declared is None and "items" in schema)

    def _items_of(self, schema: Any, base: str) -> tuple[Any, str]:
        target, target_base, _ = self._resolver.deref(schema, base)
        items = target.get("items") if isinstance(target, dict) else None
        return (items if isinstance(items, dict) else None), target_base

    def _read_operations(self) -> list[Operation]:
        paths = self.document.get("paths") or {}
        if not isinstance(paths, dict):
            raise ValueError("'paths' must be an object")
        operations = []
        for path in sorted(paths):
            if not isinstance(path, str) or not path.startswith("/"):
                continue
            # A path item may itself be a $ref, for example to a file that splits a large spec.
            item, item_base, _ = self._resolver.deref(paths[path], self.document_url)
            if not isinstance(item, dict):
                continue
            op = item.get("get")
            if not isinstance(op, dict):
                continue
            parameters = self._merge_parameters(
                item.get("parameters") or [], op.get("parameters") or [], item_base
            )
            schema, schema_base, headers = self._json_success(op, item_base)
            operations.append(
                Operation(
                    method="GET",
                    path=path,
                    operation_id=str(op.get("operationId") or ""),
                    parameters=parameters,
                    response_schema=schema,
                    response_base=schema_base,
                    response_headers=headers,
                )
            )
        return operations

    def _merge_parameters(self, shared: list, own: list, base: str) -> tuple:
        merged: dict[tuple[str, str], dict] = {}
        for raw in list(shared) + list(own):
            param, _, _ = self._resolver.deref(raw, base)
            if isinstance(param, dict) and "name" in param and "in" in param:
                # An operation-level parameter overrides a path-level one with the same
                # name and location.
                merged[(str(param["name"]), str(param["in"]))] = param
        return tuple(merged.values())

    def _json_success(self, op: dict, base: str) -> tuple[Any, str, frozenset]:
        """Schema, base and header names of the success response, if it is JSON."""
        responses = op.get("responses")
        if not isinstance(responses, dict):
            return None, base, frozenset()
        code = _success_code(responses)
        if code is None:
            return None, base, frozenset()
        response, response_base, _ = self._resolver.deref(responses[code], base)
        if not isinstance(response, dict):
            return None, response_base, frozenset()
        headers = frozenset(str(name).lower() for name in (response.get("headers") or {}))
        if self.version == "openapi3":
            content = response.get("content")
            media = _json_media_type(content) if isinstance(content, dict) else None
            if media is None:
                return None, response_base, headers
            schema = content[media].get("schema") if isinstance(content[media], dict) else None
            return schema, response_base, headers
        produces = op.get("produces") or self.document.get("produces") or []
        if produces and not any("json" in str(p).lower() for p in produces):
            return None, response_base, headers
        return response.get("schema"), response_base, headers


def _detect_version(document: dict) -> str:
    openapi = document.get("openapi")
    if isinstance(openapi, str) and openapi.startswith(("3.0", "3.1")):
        return "openapi3"
    if str(document.get("swagger")) == "2.0":
        return "swagger2"
    raise ValueError(
        "the document is neither OpenAPI 3.0/3.1 (top-level 'openapi') nor "
        "Swagger 2.0 (top-level 'swagger': '2.0')"
    )


def _substitute_server_variables(server: dict) -> str:
    variables = server.get("variables") if isinstance(server.get("variables"), dict) else {}

    def replace(match: re.Match) -> str:
        variable = variables.get(match.group(1))
        if isinstance(variable, dict) and "default" in variable:
            return str(variable["default"])
        return match.group(0)

    return _SERVER_VARIABLE.sub(replace, str(server["url"]))


def _success_code(responses: dict) -> Optional[Any]:
    """Key of the success response: ``200``, else the first 2xx, else ``default``."""
    by_text = {str(key): key for key in responses}
    if "200" in by_text:
        return by_text["200"]
    twoxx = sorted(text for text in by_text if re.fullmatch(r"2(\d\d|XX)", text, re.IGNORECASE))
    if twoxx:
        return by_text[twoxx[0]]
    if "default" in by_text:
        return by_text["default"]
    return None


def _json_media_type(content: dict) -> Optional[str]:
    if "application/json" in content:
        return "application/json"
    candidates = sorted(key for key in content if "json" in str(key).lower())
    return candidates[0] if candidates else None


def _assign_names(
    found: list[tuple[Operation, str, SchemaNode]],
) -> list[tuple[str, Operation, str, SchemaNode]]:
    """Table names: the sanitized operationId, else ``<method>_<path>``.

    Operations are visited in path order. A name that collides (case-insensitively)
    with an earlier one falls back to ``<method>_<path>``, then gets a numeric suffix.
    """
    ordered = sorted(found, key=lambda entry: (entry[0].path, entry[0].method))
    used: set[str] = set()
    named: list[tuple[str, Operation, str, SchemaNode]] = []
    for operation, records_path, node in ordered:
        candidates = [
            _sanitize(operation.operation_id),
            _sanitize(f"{operation.method.lower()} {operation.path}"),
        ]
        name = next((c for c in candidates if c and c.lower() not in used), None)
        if name is None:
            base = candidates[-1] or operation.method.lower()
            index = 2
            name = f"{base}_{index}"
            while name.lower() in used:
                index += 1
                name = f"{base}_{index}"
        used.add(name.lower())
        named.append((name, operation, records_path, node))
    return named


def _sanitize(text: str) -> str:
    return re.sub(r"[^0-9A-Za-z]+", "_", text).strip("_")
