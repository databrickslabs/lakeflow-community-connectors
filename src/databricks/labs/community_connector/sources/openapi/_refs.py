"""Parse OpenAPI / Swagger documents and resolve ``$ref`` pointers.

Local references (``#/components/schemas/Pet``) resolve inside the document
they appear in. File references (``pets.yaml#/Pet``) resolve against the URL the
referring document was loaded from, and are fetched through the loader the
connector supplies. Only the spec_url origin is fetched: the document's author
must not be able to make the connector request other hosts.
"""

import json
from typing import Any, Callable, Optional
from urllib.parse import unquote, urljoin, urlsplit

import yaml

# Bounds that keep a malicious or broken document from looping forever.
MAX_REF_HOPS = 32
MAX_EXTERNAL_DOCUMENTS = 50

_DEFAULT_PORTS = {"http": 80, "https": 443}

RefKey = tuple[str, str]
Loader = Callable[[str], Any]


def origin_of(url: str) -> tuple[str, str, int]:
    """(scheme, host, port) of a URL, the unit that credentials are scoped to."""
    parts = urlsplit(url)
    scheme = parts.scheme.lower()
    port = parts.port or _DEFAULT_PORTS.get(scheme, -1)
    return scheme, (parts.hostname or "").lower(), port


def parse_document(text: str, label: str) -> Any:
    """Parse a JSON or YAML document. JSON is tried first."""
    try:
        return json.loads(text)
    except ValueError:
        pass
    # The libyaml loader parses several times faster than the pure-Python one, and
    # it is used on every table read, so it is preferred when it is installed.
    loader = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
    try:
        return yaml.load(text, Loader=loader)  # noqa: S506 - safe loader only
    except yaml.YAMLError as exc:
        raise ValueError(f"{label} is neither valid JSON nor valid YAML: {exc}") from None


class RefResolver:
    """Follows ``$ref`` chains across the root document and fetched documents."""

    def __init__(self, root: Any, root_url: str, loader: Loader) -> None:
        self._documents: dict[str, Any] = {root_url: root}
        self._loader = loader
        self._root_origin = origin_of(root_url) if urlsplit(root_url).scheme else None

    def deref(self, node: Any, base: str) -> tuple[Any, str, Optional[RefKey]]:
        """Follow ``$ref`` until a node without one.

        Returns ``(target, base_url_of_target, key)``. ``key`` identifies the
        final referenced location, or is ``None`` when ``node`` was not a
        reference. Callers use it to detect recursive schemas.
        """
        key: Optional[RefKey] = None
        hops = 0
        while isinstance(node, dict) and isinstance(node.get("$ref"), str):
            hops += 1
            if hops > MAX_REF_HOPS:
                raise ValueError(f"$ref chain longer than {MAX_REF_HOPS} hops")
            node, base, key = self._lookup(node["$ref"], base)
        return node, base, key

    def _lookup(self, ref: str, base: str) -> tuple[Any, str, RefKey]:
        url_part, _, fragment = ref.partition("#")
        doc_url = urljoin(base, url_part) if url_part else base
        document = self._document(doc_url, ref)
        return _pointer(document, fragment, ref), doc_url, (doc_url, fragment)

    def _document(self, url: str, ref: str) -> Any:
        if url in self._documents:
            return self._documents[url]
        if urlsplit(url).scheme not in ("http", "https"):
            raise ValueError(
                f"cannot resolve $ref {ref!r}: the referring document has no http(s) "
                "URL. Pass spec_url so relative references can be fetched."
            )
        if self._root_origin is None:
            raise ValueError(
                f"cannot resolve $ref {ref!r}: spec_json has no URL, so no external document "
                "is fetched. Pass spec_url, or inline the referenced schema."
            )
        if origin_of(url) != self._root_origin:
            raise ValueError(
                f"cannot resolve $ref {ref!r}: it points to another host; external documents "
                "are fetched only from the spec_url host"
            )
        if len(self._documents) > MAX_EXTERNAL_DOCUMENTS:
            raise ValueError(f"more than {MAX_EXTERNAL_DOCUMENTS} external documents referenced")
        document = self._loader(url)
        self._documents[url] = document
        return document


def _pointer(document: Any, fragment: str, ref: str) -> Any:
    if fragment == "":
        return document
    if not fragment.startswith("/"):
        raise ValueError(f"unsupported $ref fragment in {ref!r}")
    node = document
    for raw in fragment[1:].split("/"):
        # RFC 6901: unescape ~1 before ~0.
        token = unquote(raw).replace("~1", "/").replace("~0", "~")
        if isinstance(node, dict) and token in node:
            node = node[token]
        elif isinstance(node, list) and token.isdigit() and int(token) < len(node):
            node = node[int(token)]
        else:
            raise ValueError(f"$ref {ref!r} points to a location that does not exist")
    return node
