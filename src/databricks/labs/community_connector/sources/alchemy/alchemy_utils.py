"""Utility functions for the Alchemy connector.

Centralises:
- exponential-backoff retry on 429 / 5xx gateway errors and connection
  failures, logging each retry without the URL (it carries the API key).
- POST / GET wrappers that always set a connection + read timeout.
- Response-shape normalisation (e.g. ``openSeaMetadata`` →
  ``openseaMetadata``) so the static schema doesn't have to track
  Alchemy's casing inconsistencies across API families.
"""

import logging
import random
import re
import time
from typing import Any

import requests

from databricks.labs.community_connector.sources.alchemy.alchemy_schemas import (
    INITIAL_BACKOFF,
    MAX_RETRIES,
    MAX_RETRY_WAIT_SECONDS,
    NATIVE_TOKEN_SENTINEL,
    REQUEST_CONNECT_TIMEOUT,
    REQUEST_READ_TIMEOUT,
    RETRIABLE_STATUS_CODES,
)


_LOG = logging.getLogger(__name__)


# --------------------------------------------------------------------------- #
# HTTP
# --------------------------------------------------------------------------- #

_TIMEOUT = (REQUEST_CONNECT_TIMEOUT, REQUEST_READ_TIMEOUT)

# Statuses that mean the API key is wrong or lacks access.
AUTH_ERROR_STATUS_CODES: frozenset[int] = frozenset({401, 403})


# Alchemy puts the API key in the URL path, always as the segment after
# the API version (``/data/v1/{key}/``, ``/prices/v1/{key}/``,
# ``/nft/v3/{key}/``).  Anything that might reach logs or exception
# messages is scrubbed with this pattern first.
# The Prices and Portfolio APIs take the key as the path segment after
# ``/v1/``; NFT v3 sends it in a header, so its paths are left alone.
_KEY_SEGMENT = re.compile(r"(/(?:prices|data)/v\d+/)([^/?#]+)")
_REDACTED = "<redacted>"


def redact_url(url: str) -> str:
    """Return ``url`` with the API-key path segment replaced."""
    return _KEY_SEGMENT.sub(rf"\g<1>{_REDACTED}", url) if url else url


def _scrub(text: str, url: str) -> str:
    """Remove the API key embedded in ``url`` from ``text``."""
    match = _KEY_SEGMENT.search(url or "")
    if not match or not text:
        return text
    return text.replace(match.group(2), _REDACTED)


def _retry_wait(resp: requests.Response | None, backoff: float) -> float:
    """Seconds to wait before retrying.

    Honours ``Retry-After`` (Alchemy returns it on 429) when parseable,
    otherwise uses exponential backoff, plus jitter to avoid the
    thundering herd Alchemy calls out in their docs.
    """
    retry_after = resp.headers.get("Retry-After") if resp is not None else None
    try:
        wait = float(retry_after) if retry_after else backoff
    except (TypeError, ValueError):
        wait = backoff
    return min(wait + random.uniform(0, 1), MAX_RETRY_WAIT_SECONDS)


def request_with_retry(
    session: requests.Session,
    method: str,
    url: str,
    *,
    label: str = "request",
    params: dict[str, Any] | None = None,
    json_body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
) -> requests.Response:
    """Issue a request, retrying retriable statuses and connection errors.

    Each retry is logged at WARNING with the table label only — never
    the URL, which carries the API key.  Raises ``RuntimeError``
    (without the original exception attached, whose message contains
    the URL) when the request keeps failing at the network level.
    """
    if method not in ("GET", "POST"):
        raise ValueError(f"Unsupported HTTP method: {method}")
    backoff = INITIAL_BACKOFF
    for attempt in range(1, MAX_RETRIES + 1):
        failure: str
        resp: requests.Response | None = None
        try:
            if method == "GET":
                resp = session.get(url, params=params, headers=headers, timeout=_TIMEOUT)
            else:
                resp = session.post(
                    url, params=params, json=json_body, headers=headers, timeout=_TIMEOUT
                )
        except requests.RequestException as exc:
            failure = type(exc).__name__
        else:
            if resp.status_code not in RETRIABLE_STATUS_CODES:
                return resp
            failure = f"HTTP {resp.status_code}"
        if attempt == MAX_RETRIES:
            if resp is not None:
                return resp
            break
        wait = _retry_wait(resp, backoff)
        _LOG.warning(
            "Alchemy %s request failed (%s); retry %d/%d in %.1fs",
            label,
            failure,
            attempt,
            MAX_RETRIES - 1,
            wait,
        )
        time.sleep(wait)
        backoff *= 2
    # Raised outside the ``except`` block so no exception context (whose
    # message includes the URL) is chained onto this error.
    raise RuntimeError(
        f"Alchemy {label} request failed after {MAX_RETRIES} attempts ({failure}); "
        f"endpoint {redact_url(url)}"
    )


def api_call(
    session: requests.Session,
    method: str,
    url: str,
    label: str,
    *,
    params: dict[str, Any] | None = None,
    json_body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Issue a request and return the decoded JSON body.

    Raises ``RuntimeError`` on any non-2xx status with the response
    body included for debugging, after removing the API key from it.
    """
    resp = request_with_retry(
        session, method, url, label=label, params=params, json_body=json_body, headers=headers
    )
    if resp.status_code in AUTH_ERROR_STATUS_CODES:
        body = _scrub(resp.text[:500], url)
        raise RuntimeError(
            f"Alchemy rejected the credentials for {label} ({resp.status_code}). "
            "Check the 'api_key' connection option, and that the app has this "
            f"API and network enabled. Response: {body}"
        )
    if resp.status_code >= 400:
        body = _scrub(resp.text[:500], url)
        raise RuntimeError(f"Alchemy API error for {label}: {resp.status_code} {body}")
    try:
        return resp.json()
    except ValueError as exc:
        body = _scrub(resp.text[:200], url)
        raise RuntimeError(f"Alchemy API returned non-JSON for {label}: {body!r}") from exc


# --------------------------------------------------------------------------- #
# Table option parsing
# --------------------------------------------------------------------------- #


def parse_int_option(table_options: dict[str, str], key: str, default: int) -> int:
    """Parse a positive whole-number table option, or ``default`` when absent.

    A value that is present but not a positive whole number (for
    example ``50k`` or ``0``) raises ``ValueError`` naming the option,
    rather than being replaced by the default.
    """
    raw = table_options.get(key)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        value = int(str(raw).strip())
    except ValueError:
        value = 0
    if value < 1:
        raise ValueError(f"Table option '{key}' must be a positive whole number, got {raw!r}")
    return value


def parse_max_records(table_options: dict[str, str]) -> int | None:
    """Parse the optional ``max_records_per_batch`` cap (``None`` when absent).

    Callers apply their own default; a bad value raises ``ValueError``.
    """
    if table_options.get("max_records_per_batch") in (None, ""):
        return None
    return parse_int_option(table_options, "max_records_per_batch", 0)


def parse_networks(default_network: str) -> list[str]:
    """Return the list of networks the connector will hit for one call.

    ``network`` is a connection-level parameter on this connector —
    Databricks strips any table-level override before the framework
    hands us ``table_options`` — so the list is always a single
    element: the connection-level default.
    """
    return [default_network]


def parse_csv_option(table_options: dict[str, str], key: str) -> list[str]:
    """Parse a comma-separated option (e.g. ``symbols=ETH,BTC``)."""
    raw = table_options.get(key, "")
    if not raw:
        return []
    return [v.strip() for v in raw.split(",") if v.strip()]


def require_option(table_options: dict[str, str], key: str, table_name: str) -> str:
    """Return a required table option, raising ``ValueError`` if missing."""
    value = table_options.get(key)
    if not value:
        raise ValueError(f"Table '{table_name}' requires table_options['{key}']")
    return value


# --------------------------------------------------------------------------- #
# Response normalisation
# --------------------------------------------------------------------------- #


def normalise_contract(contract: dict[str, Any] | None) -> dict[str, Any] | None:
    """Normalise NFT contract metadata across endpoints.

    Live responses (2026-12-09) use ``openSeaMetadata`` on every NFT
    endpoint (``getNFTsForOwner``, ``getNFTMetadata``,
    ``getContractMetadata``, Portfolio ``assets/nfts/contracts/by-address``);
    the lowercase ``openseaMetadata`` is tolerated too.  Normalise to the
    lowercase form, which is the schema's column name.
    """
    if not contract:
        return contract
    out = dict(contract)
    if "openSeaMetadata" in out and "openseaMetadata" not in out:
        out["openseaMetadata"] = out.pop("openSeaMetadata")
    elif "openSeaMetadata" in out:
        # Both present — drop the camelCase variant; the lowercase one
        # is canonical for our schema.
        out.pop("openSeaMetadata")
    return out


def normalise_native_token_address(token_address: Any) -> str:
    """Replace null tokenAddress with the ``NATIVE`` sentinel.

    Keeps the primary key non-null and joinable.  See
    ``alchemy_api_doc.md`` for the rationale.
    """
    if token_address is None or token_address == "":
        return NATIVE_TOKEN_SENTINEL
    return token_address


def stringify_metadata_map(metadata: Any) -> dict[str, str] | None:
    """Coerce an open-ended NFT ``raw.metadata`` dict into ``str → str``.

    The Spark schema declares the field as ``MapType(StringType,
    StringType)`` to tolerate the per-collection variation in metadata
    layout.  Non-string values are JSON-serialised inline.
    """
    if metadata is None:
        return None
    if not isinstance(metadata, dict):
        # Some contracts return a string blob; preserve it as a single
        # ``__raw__`` entry rather than dropping it.
        return {"__raw__": str(metadata)}

    import json

    out: dict[str, str] = {}
    for k, v in metadata.items():
        if v is None:
            out[str(k)] = ""
        elif isinstance(v, str):
            out[str(k)] = v
        else:
            try:
                out[str(k)] = json.dumps(v, default=str)
            except (TypeError, ValueError):
                out[str(k)] = str(v)
    return out


def normalise_nft_record(record: dict[str, Any]) -> dict[str, Any]:
    """Apply normalisation common to all NFT-shaped records.

    - Lowercase ``openSeaMetadata`` on the embedded contract.
    - Coerce ``raw.metadata`` to a string map.
    - Lift ``contract.address`` to a top-level ``contract_address`` field
      so it can be used as a primary key. The ingestion framework treats
      ``primary_keys`` entries as flat top-level column names and does
      not walk nested structs.
    """
    if not record:
        return record
    out = dict(record)
    if "contract" in out:
        contract = normalise_contract(out.get("contract"))
        out["contract"] = contract
        if isinstance(contract, dict) and contract.get("address"):
            out["contract_address"] = contract["address"]
    raw = out.get("raw")
    if isinstance(raw, dict):
        new_raw = dict(raw)
        new_raw["metadata"] = stringify_metadata_map(raw.get("metadata"))
        out["raw"] = new_raw
    return out
