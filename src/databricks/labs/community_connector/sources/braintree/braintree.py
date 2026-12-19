"""Braintree connector.

GraphQL API: transactions, refunds, disputes, customers, payment_methods.
Legacy gateway REST API (XML): subscriptions, merchant_accounts.
"""

import random
import re
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from typing import Iterator, Optional
from xml.sax.saxutils import escape

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.braintree.braintree_schemas import (
    SEARCH_FIELDS,
    SELECTIONS,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

GRAPHQL_HOSTS = {
    "sandbox": "https://payments.sandbox.braintree-api.com/graphql",
    "production": "https://payments.braintree-api.com/graphql",
}
REST_HOSTS = {
    "sandbox": "https://api.sandbox.braintreegateway.com:443/merchants",
    "production": "https://api.braintreegateway.com:443/merchants",
}
GRAPHQL_VERSION = "2019-01-01"
REST_API_VERSION = "6"

REQUEST_TIMEOUT = 60
MAX_RETRIES = 5
INITIAL_BACKOFF = 1.0
MAX_BACKOFF = 60.0
MAX_ERROR_BODY = 300
PAGE_SIZE = 50
NESTED_PAGE_SIZE = 50

DEFAULT_WINDOW_SECONDS = 86400
DEFAULT_START_LOOKBACK_DAYS = 365
DEFAULT_LOOKBACK_SECONDS = {
    "transactions": 7 * 86400,
    "refunds": 7 * 86400,
    "disputes": 120 * 86400,
}
INCREMENTAL_TABLES = tuple(DEFAULT_LOOKBACK_SECONDS)

_PAYMENT_METHODS_QUERY = (
    "query($input: CustomerSearchInput!, $first: Int, $after: String, $pmFirst: Int) { "
    "customers(input: $input, first: $first, after: $after) { "
    "pageInfo { hasNextPage endCursor } edges { node { id legacyId "
    "paymentMethods(first: $pmFirst) { pageInfo { hasNextPage endCursor } "
    f"edges {{ node {{ {SELECTIONS['payment_methods']} }} }} }} }} }} }} }}"
)
_CUSTOMER_PAYMENT_METHODS_QUERY = (
    "query($id: ID!, $first: Int, $after: String) { node(id: $id) { ... on Customer { "
    "paymentMethods(first: $first, after: $after) { pageInfo { hasNextPage endCursor } "
    f"edges {{ node {{ {SELECTIONS['payment_methods']} }} }} }} }} }} }}"
)


def _parse_ts(value: str) -> datetime:
    """Parse an ISO-8601 timestamp (``Z`` or numeric offset) into an aware UTC datetime."""
    text = str(value).strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as e:
        raise ValueError(f"Invalid timestamp {value!r}; expected ISO-8601") from e
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _positive_int(options: dict, name: str, default: Optional[int]) -> Optional[int]:
    raw = options.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        parsed = int(raw)
    except (TypeError, ValueError) as e:
        raise ValueError(f"Table option '{name}' must be an integer, got {raw!r}") from e
    if parsed <= 0:
        raise ValueError(f"Table option '{name}' must be positive, got {parsed}")
    return parsed


def _snake(tag: str) -> str:
    return tag.replace("-", "_")


def _xml_value(elem: ET.Element):  # pylint: disable=too-many-return-statements
    """Convert a gateway XML element to a plain Python value."""
    if elem.get("nil") == "true":
        return None
    kind = elem.get("type")
    children = list(elem)
    if kind == "array":
        return [_xml_value(child) for child in children]
    if children:
        return {_snake(child.tag): _xml_value(child) for child in children}
    text = elem.text.strip() if elem.text else ""
    if text == "":
        return None
    if kind == "integer":
        return int(text)
    if kind == "boolean":
        return text == "true"
    return text


def _xml_items(root: ET.Element, tag: str) -> list:
    return [_xml_value(child) for child in root if child.tag == tag]


class BraintreeLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for Braintree."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        for key in ("merchant_id", "public_key", "private_key", "environment"):
            if not options.get(key):
                raise ValueError(f"Missing required connection option '{key}'")
        environment = options["environment"].strip().lower()
        if environment not in GRAPHQL_HOSTS:
            raise ValueError(
                f"Invalid environment {options['environment']!r}; expected Sandbox or Production"
            )
        self._graphql_url = GRAPHQL_HOSTS[environment]
        self._rest_base = f"{REST_HOSTS[environment]}/{options['merchant_id']}"
        self._auth = (options["public_key"], options["private_key"])
        self._start_date = (
            _parse_ts(options["start_date"]) if options.get("start_date") else None
        )
        # Cap incremental reads at init time so a trigger never chases new data.
        self._init_ts = datetime.now(timezone.utc)

    # ------------------------------------------------------------------
    # Interface
    # ------------------------------------------------------------------

    def list_tables(self) -> list[str]:
        return list(TABLE_SCHEMAS)

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        self._validate_table(table_name)
        return TABLE_SCHEMAS[table_name]

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        self._validate_table(table_name)
        return dict(TABLE_METADATA[table_name])

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        self._validate_table(table_name)
        if table_name in INCREMENTAL_TABLES:
            return self._read_incremental(table_name, start_offset, table_options)
        # Snapshot tables drain everything in one call and ignore start_offset.
        if table_name == "customers":
            return self._iter_nodes("customers", {}), None
        if table_name == "payment_methods":
            return self._iter_payment_methods(), None
        if table_name == "subscriptions":
            return self._iter_subscriptions(), None
        return self._iter_merchant_accounts(), None

    def _validate_table(self, table_name: str) -> None:
        if table_name not in TABLE_SCHEMAS:
            raise ValueError(f"Unsupported table: {table_name!r}")

    # ------------------------------------------------------------------
    # HTTP
    # ------------------------------------------------------------------

    def _send(self, method: str, url: str, **kwargs) -> requests.Response:
        """Send a request, retrying only transient failures with bounded backoff."""
        backoff = INITIAL_BACKOFF
        for attempt in range(MAX_RETRIES + 1):
            retry_after = None
            try:
                resp = requests.request(
                    method, url, auth=self._auth, timeout=REQUEST_TIMEOUT, **kwargs
                )
            except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
                if attempt == MAX_RETRIES:
                    raise RuntimeError(
                        f"Braintree request failed after {MAX_RETRIES} retries: {e}"
                    ) from e
            else:
                if resp.status_code < 400:
                    return resp
                if resp.status_code != 429 and resp.status_code < 500:
                    raise RuntimeError(
                        f"Braintree API error {resp.status_code}: "
                        f"{resp.text[:MAX_ERROR_BODY]}"
                    )
                if attempt == MAX_RETRIES:
                    raise RuntimeError(
                        f"Braintree API error {resp.status_code} after {MAX_RETRIES} "
                        f"retries: {resp.text[:MAX_ERROR_BODY]}"
                    )
                retry_after = resp.headers.get("Retry-After")
            if retry_after is not None and re.fullmatch(r"\d+(\.\d+)?", retry_after.strip()):
                delay = min(float(retry_after), MAX_BACKOFF)
            else:
                delay = min(backoff, MAX_BACKOFF) * random.uniform(0.5, 1.5)
            time.sleep(delay)
            backoff *= 2
        raise RuntimeError("unreachable")  # pragma: no cover

    def _graphql(self, query: str, variables: dict) -> dict:
        resp = self._send(
            "POST",
            self._graphql_url,
            json={"query": query, "variables": variables},
            headers={
                "Braintree-Version": GRAPHQL_VERSION,
                "Content-Type": "application/json",
            },
        )
        try:
            body = resp.json()
        except ValueError as e:
            raise RuntimeError(
                f"Braintree GraphQL returned invalid JSON: {resp.text[:MAX_ERROR_BODY]}"
            ) from e
        if body.get("errors"):
            raise RuntimeError(
                f"Braintree GraphQL errors: {str(body['errors'])[:MAX_ERROR_BODY]}"
            )
        return body["data"]

    def _rest(self, method: str, path: str, body: Optional[str] = None, params=None) -> ET.Element:
        resp = self._send(
            method,
            f"{self._rest_base}/{path}",
            data=body.encode("utf-8") if body is not None else None,
            params=params,
            headers={
                "X-ApiVersion": REST_API_VERSION,
                "Accept": "application/xml",
                "Content-Type": "application/xml",
            },
        )
        try:
            return ET.fromstring(resp.content)
        except ET.ParseError as e:
            raise RuntimeError(
                f"Braintree REST returned invalid XML: {resp.text[:MAX_ERROR_BODY]}"
            ) from e

    # ------------------------------------------------------------------
    # GraphQL reads
    # ------------------------------------------------------------------

    def _iter_nodes(self, table_name: str, search_input: dict) -> Iterator[dict]:
        field, input_type = SEARCH_FIELDS[table_name]
        query = (
            f"query($input: {input_type}!, $first: Int, $after: String) {{ "
            f"{field}(input: $input, first: $first, after: $after) {{ "
            "pageInfo { hasNextPage endCursor } edges { node { "
            f"{SELECTIONS[table_name]} }} }} }} }}"
        )
        after = None
        while True:
            data = self._graphql(
                query, {"input": search_input, "first": PAGE_SIZE, "after": after}
            )
            connection = data[field]
            for edge in connection["edges"]:
                yield edge["node"]
            page_info = connection["pageInfo"]
            if not page_info["hasNextPage"]:
                return
            after = page_info["endCursor"]

    def _iter_payment_methods(self) -> Iterator[dict]:
        after = None
        while True:
            data = self._graphql(
                _PAYMENT_METHODS_QUERY,
                {"input": {}, "first": PAGE_SIZE, "after": after, "pmFirst": NESTED_PAGE_SIZE},
            )
            connection = data["customers"]
            for edge in connection["edges"]:
                customer = edge["node"]
                methods = customer["paymentMethods"]
                for method_edge in methods["edges"]:
                    yield {**method_edge["node"], "customer_id": customer["id"]}
                if methods["pageInfo"]["hasNextPage"]:
                    yield from self._remaining_payment_methods(
                        customer["id"], methods["pageInfo"]["endCursor"]
                    )
            page_info = connection["pageInfo"]
            if not page_info["hasNextPage"]:
                return
            after = page_info["endCursor"]

    def _remaining_payment_methods(self, customer_id: str, after: str) -> Iterator[dict]:
        while True:
            data = self._graphql(
                _CUSTOMER_PAYMENT_METHODS_QUERY,
                {"id": customer_id, "first": NESTED_PAGE_SIZE, "after": after},
            )
            methods = data["node"]["paymentMethods"]
            for edge in methods["edges"]:
                yield {**edge["node"], "customer_id": customer_id}
            if not methods["pageInfo"]["hasNextPage"]:
                return
            after = methods["pageInfo"]["endCursor"]

    # ------------------------------------------------------------------
    # REST reads
    # ------------------------------------------------------------------

    def _iter_subscriptions(self) -> Iterator[dict]:
        search = self._rest("POST", "subscriptions/advanced_search_ids", "<search/>")
        ids_elem = search.find("ids")
        ids = _xml_value(ids_elem) if ids_elem is not None else []
        page_size_elem = search.find("page-size")
        page_size = (
            int(page_size_elem.text) if page_size_elem is not None and page_size_elem.text else 50
        )
        for start in range(0, len(ids or []), page_size):
            items = "".join(f"<item>{escape(i)}</item>" for i in ids[start : start + page_size])
            body = f'<search><ids type="array">{items}</ids></search>'
            root = self._rest("POST", "subscriptions/advanced_search", body)
            for subscription in _xml_items(root, "subscription"):
                # Nested transactions live in the transactions table.
                subscription.pop("transactions", None)
                yield subscription

    def _iter_merchant_accounts(self) -> Iterator[dict]:
        page = 1
        while True:
            root = self._rest("GET", "merchant_accounts", params={"page": page})
            yield from _xml_items(root, "merchant-account")
            total = root.find("total-items")
            size = root.find("page-size")
            if total is None or size is None or not total.text or not size.text:
                return
            if page * int(size.text) >= int(total.text):
                return
            page += 1

    # ------------------------------------------------------------------
    # Incremental reads (sliding window over the search timestamp)
    # ------------------------------------------------------------------

    def _read_incremental(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        window = timedelta(
            seconds=_positive_int(table_options, "window_seconds", DEFAULT_WINDOW_SECONDS)
        )
        lookback = timedelta(
            seconds=_positive_int(
                table_options, "lookback_seconds", DEFAULT_LOOKBACK_SECONDS[table_name]
            )
        )

        prior = start_offset.get("cursor") if start_offset else None
        if prior:
            cursor = _parse_ts(prior)
        else:
            cursor = self._start_date or self._init_ts - timedelta(
                days=DEFAULT_START_LOOKBACK_DAYS
            )
        if cursor >= self._init_ts:
            return iter([]), start_offset

        # Re-read the lookback range once per trigger, not on every batch.
        apply_lookback = bool(prior) and start_offset.get("trigger") != self._init_ts.isoformat()

        # One window per call, streamed page by page, so memory stays bounded by a
        # single GraphQL page. The lookback range is folded into this window's query.
        since = cursor - lookback if apply_lookback else cursor
        until = min(cursor + window, self._init_ts)
        nodes = self._iter_nodes(table_name, self._search_input(table_name, since, until))
        return nodes, {"cursor": until.isoformat(), "trigger": self._init_ts.isoformat()}

    @staticmethod
    def _search_input(table_name: str, since: datetime, until: datetime) -> dict:
        if table_name == "disputes":
            return {
                "receivedDate": {
                    "greaterThanOrEqualTo": since.date().isoformat(),
                    "lessThanOrEqualTo": until.date().isoformat(),
                }
            }
        return {
            "createdAt": {
                "greaterThanOrEqualTo": since.isoformat(),
                "lessThanOrEqualTo": until.isoformat(),
            }
        }
