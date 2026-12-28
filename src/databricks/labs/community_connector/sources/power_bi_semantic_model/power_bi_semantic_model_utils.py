"""HTTP/auth plumbing and small helpers for the Power BI connector.

Spark ships the connector to executors for partitioned reads, so the client
must stay picklable: its ``requests.Session`` is created on first use and left
out of the pickled state.
"""

import hashlib
import json
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import requests

from databricks.labs.community_connector.sources.power_bi_semantic_model.power_bi_semantic_model_schemas import (  # noqa: E501  pylint: disable=line-too-long
    ACCESS_DENIED_STATUS_CODES,
    DAX_COLUMN_TYPES,
    DAX_RESERVED_COLUMN_NAMES,
    DEFAULT_TIMEOUT_SECONDS,
    ENTRA_LOGIN_BASE,
    INITIAL_BACKOFF_SECONDS,
    MAX_RETRIES,
    POWER_BI_SCOPE,
    RETRIABLE_STATUS_CODES,
)

logger = logging.getLogger(__name__)


class PowerBiApiError(RuntimeError):
    """Raised for any non-retriable API failure."""


class PowerBiAccessDenied(PowerBiApiError):
    """Raised when a call is rejected with 401/403 after a token refresh.

    ``status_code`` carries the HTTP status so callers can log it.
    """

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class PowerBiAdminAccessDenied(PowerBiAccessDenied):
    """Raised when an ``/admin/*`` call is rejected with 401/403.

    Signals that the caller has not been enabled for the Power BI Admin APIs.
    Never handled by reading the membership-scoped endpoints instead: that
    would shrink a snapshot and delete rows from the target.
    """


class PowerBiClient:
    """Minimal Power BI REST client with Entra ID auth.

    Supports the two auth methods Power BI's own docs describe:

    - ``service_principal`` — OAuth 2.0 client-credentials (app-only), via
      ``client_secret``. Preferred: no user account required, works with
      MFA-enforced tenants.
    - ``user`` — the classic "master user" pattern, via Entra ID's Resource
      Owner Password Credentials (ROPC) grant (``username``/``password``).
      Microsoft treats ROPC as legacy and it does not support interactive
      challenges, so the account must not have MFA enabled.

    ``client_secret`` takes precedence when both are present.
    """

    def __init__(
        self,
        tenant_id: str,
        client_id: str,
        client_secret: str | None = None,
        username: str | None = None,
        password: str | None = None,
        timeout: int = DEFAULT_TIMEOUT_SECONDS,
        login_base: str = ENTRA_LOGIN_BASE,
    ) -> None:
        self.tenant_id = tenant_id
        self.client_id = client_id
        self.client_secret = client_secret
        self.username = username
        self.password = password
        self.timeout = timeout
        self.login_base = login_base.rstrip("/")
        self._access_token: str | None = None
        self._token_expiry: datetime | None = None
        self._session: requests.Session | None = None

    def __getstate__(self) -> dict:
        """Leave the session out; each process opens its own connections."""
        return {**self.__dict__, "_session": None}

    # -- auth ------------------------------------------------------------

    def get_access_token(self) -> str:
        """Return a cached bearer token, minting a new one when near expiry."""
        if not (self.tenant_id and self.client_id):
            raise ValueError(
                "Power BI connector requires connection options 'tenant_id' "
                "and 'client_id', plus either 'client_secret' "
                "(service_principal) or 'username'+'password' (user)."
            )
        if not (self.client_secret or (self.username and self.password)):
            raise ValueError(
                "Power BI connector requires either 'client_secret' "
                "(service_principal, Entra ID app-only auth) or "
                "'username'+'password' (user, Entra ID ROPC auth)."
            )

        if (
            self._access_token
            and self._token_expiry
            and datetime.now(timezone.utc) < self._token_expiry
        ):
            return self._access_token

        token_url = f"{self.login_base}/{self.tenant_id}/oauth2/v2.0/token"
        if self.client_secret:
            payload = {
                "grant_type": "client_credentials",
                "client_id": self.client_id,
                "client_secret": self.client_secret,
                # ``.default`` mints a token for the Power BI resource using
                # the application permissions granted in the Power BI Admin
                # Portal.
                "scope": POWER_BI_SCOPE,
            }
        else:
            payload = {
                "grant_type": "password",
                "client_id": self.client_id,
                "username": self.username,
                "password": self.password,
                "scope": POWER_BI_SCOPE,
            }

        resp = self._post_token(token_url, payload)
        if resp.status_code != 200:
            tenant_preview = (
                f"{self.tenant_id[:8]}..." if len(self.tenant_id or "") > 8 else "unset"
            )
            raise PowerBiApiError(
                f"Entra ID token request failed with status {resp.status_code}. "
                f"tenant_id (first 8 chars): {tenant_preview}. "
                f"Response: {resp.text[:500]}"
            )

        body = resp.json()
        self._access_token = body["access_token"]
        expires_in = int(body.get("expires_in", 3600))
        # Refresh 5 minutes early so long partitions never run out mid-read.
        self._token_expiry = datetime.now(timezone.utc) + timedelta(
            seconds=max(60, expires_in - 300)
        )
        return self._access_token

    def _post_token(self, token_url: str, payload: dict) -> Any:
        """POST to the Entra ID token endpoint, retrying 429/5xx and network errors."""
        backoff = INITIAL_BACKOFF_SECONDS
        for attempt in range(MAX_RETRIES):
            last = attempt == MAX_RETRIES - 1
            try:
                resp = requests.post(token_url, data=payload, timeout=self.timeout)
            except requests.RequestException as exc:
                if last:
                    raise PowerBiApiError(f"Entra ID token request failed: {exc}") from exc
                time.sleep(backoff)
                backoff *= 2
                continue
            if resp.status_code in RETRIABLE_STATUS_CODES and not last:
                time.sleep(_retry_delay(resp, backoff))
                backoff *= 2
                continue
            return resp
        raise PowerBiApiError("Entra ID token request failed")  # pragma: no cover

    # -- requests --------------------------------------------------------

    def get(self, url: str, params: dict | None = None) -> dict:
        return self._request("GET", url, params=params)

    def post(
        self,
        url: str,
        params: dict | None = None,
        json_body: dict | None = None,
        max_response_bytes: int | None = None,
    ) -> dict:
        """POST; raise if the response body reaches ``max_response_bytes``."""
        return self._request(
            "POST", url, params=params, json_body=json_body, max_response_bytes=max_response_bytes
        )

    def _request(
        self,
        method: str,
        url: str,
        params: dict | None = None,
        json_body: dict | None = None,
        max_response_bytes: int | None = None,
    ) -> dict:
        """Issue a request, honouring ``Retry-After`` and backing off on 5xx.

        Up to ``MAX_RETRIES`` attempts for network errors, 429 and 5xx. A 401
        gets one extra attempt with a freshly minted token, which does not
        count against that budget.
        """
        backoff = INITIAL_BACKOFF_SECONDS
        attempt = 0
        reauthenticated = False
        if self._session is None:
            self._session = requests.Session()

        while True:
            attempt += 1
            final = attempt >= MAX_RETRIES
            headers = {
                "Authorization": f"Bearer {self.get_access_token()}",
                "Content-Type": "application/json",
            }
            try:
                resp = self._session.request(
                    method,
                    url,
                    params=params,
                    json=json_body,
                    headers=headers,
                    timeout=self.timeout,
                )
            except requests.RequestException as exc:
                if final:
                    raise PowerBiApiError(
                        f"{method} {url} failed after {MAX_RETRIES} attempts: {exc}"
                    ) from exc
                time.sleep(backoff)
                backoff *= 2
                continue

            if 200 <= resp.status_code < 300:
                if max_response_bytes is not None and len(resp.content) >= max_response_bytes:
                    raise PowerBiApiError(
                        f"{url} returned {len(resp.content)} bytes, which reaches the "
                        f"{max_response_bytes} byte limit of the API, so the result is "
                        f"probably cut off. Request less data."
                    )
                return _decode_json(resp)

            if resp.status_code == 401 and not reauthenticated:
                # A 401 usually means the cached token expired or was revoked:
                # mint a new one and try once more before calling it a denial.
                self._access_token = None
                self._token_expiry = None
                reauthenticated = True
                attempt -= 1
                continue

            if resp.status_code in ACCESS_DENIED_STATUS_CODES:
                denied_cls = PowerBiAdminAccessDenied if "/admin/" in url else PowerBiAccessDenied
                raise denied_cls(
                    f"{method} {url} was rejected with {resp.status_code}. "
                    f"Verify that 'Allow service principals to use Power BI APIs' "
                    f"is enabled for this app and that it can access this resource; "
                    f"for /admin endpoints, that the Admin API tenant settings are "
                    f"on. To read 'workspaces' and 'datasets' for member workspaces "
                    f"only, set 'use_admin_api' to 'false'. "
                    f"Response: {resp.text[:300]}",
                    status_code=resp.status_code,
                )

            if resp.status_code in RETRIABLE_STATUS_CODES and not final:
                time.sleep(_retry_delay(resp, backoff))
                backoff *= 2
                continue

            retried = resp.status_code in RETRIABLE_STATUS_CODES
            suffix = f" after {MAX_RETRIES} attempts" if retried else ""
            raise PowerBiApiError(
                f"{method} {url} failed{suffix} with status {resp.status_code}: {resp.text[:500]}"
            )


def _retry_delay(resp: Any, backoff: float) -> float:
    """Seconds to wait before retrying: ``Retry-After`` if present, else ``backoff``."""
    retry_after = resp.headers.get("Retry-After")
    try:
        delay = int(retry_after) if retry_after else backoff
    except (TypeError, ValueError):
        delay = backoff
    return min(delay, 300)


def _decode_json(resp: Any) -> dict:
    """Return the response body as a dict; ``{}`` for empty bodies.

    Raises ``PowerBiApiError`` when a non-empty body is not JSON, so it is
    never mistaken for an empty result.
    """
    if not resp.content:
        return {}
    try:
        body = resp.json()
    except ValueError:
        raise PowerBiApiError(
            f"{resp.url} returned status {resp.status_code} with a body that is not JSON."
        ) from None
    return body if isinstance(body, dict) else {"value": body}


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def utc_now_iso() -> str:
    """The current time in the canonical cursor representation."""
    return to_iso(datetime.now(timezone.utc))


def to_iso(value: datetime) -> str:
    """``2026-08-16T12:34:56.789Z`` — the canonical cursor representation."""
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_iso(value: str | None) -> datetime | None:
    """Parse an ISO-8601 timestamp (with or without a trailing ``Z``).

    Returns ``None`` when the value is missing or unparseable so callers can
    decide how to treat records with no usable cursor instead of blowing up.
    """
    if not value:
        return None
    text = str(value)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def parse_int_option(
    table_options: dict, key: str, default: int, minimum: int = 1, maximum: int | None = None
) -> int:
    """Read an int option, clamping it into ``[minimum, maximum]``.

    Raises ``ValueError`` naming the option when the value is not an integer.
    """
    raw = table_options.get(key)
    try:
        value = int(raw) if raw is not None and raw != "" else default
    except (TypeError, ValueError):
        raise ValueError(f"Option '{key}' must be an integer, got {raw!r}.") from None
    value = max(minimum, value)
    if maximum is not None:
        value = min(maximum, value)
    return value


def parse_bool_option(table_options: dict, key: str, default: bool) -> bool:
    raw = table_options.get(key)
    if raw is None or raw == "":
        return default
    return str(raw).strip().lower() in ("1", "true", "yes", "y", "on")


def parse_csv_option(table_options: dict, key: str) -> list[str]:
    """Split a comma-separated table option into a list of trimmed values."""
    raw = table_options.get(key)
    if not raw:
        return []
    return [part.strip() for part in str(raw).split(",") if part.strip()]


def chunked(items: list, size: int) -> list[list]:
    """Split ``items`` into consecutive chunks of at most ``size`` elements."""
    if size <= 0:
        size = 1
    return [items[i : i + size] for i in range(0, len(items), size)]


def json_encode(value: Any) -> str | None:
    """JSON-encode dict/list values; pass strings through untouched."""
    if value is None:
        return None
    if isinstance(value, str):
        return value
    try:
        return json.dumps(value, ensure_ascii=False)
    except (TypeError, ValueError):
        return str(value)


def parse_dax_columns_option(table_options: dict) -> list[dict]:
    """Parse and validate the ``dax_columns`` table option.

    The option is a JSON array of entries describing the columns the
    configured DAX query returns::

        [{"dax": "Sales[Region]",  "name": "region",       "type": "string"},
         {"dax": "[Total Amount]", "name": "total_amount", "type": "double"}]

    ``dax`` is the key as it appears in the API response; ``name`` is the Spark
    column to land it in.  They are kept separate because DAX column names carry
    brackets and spaces that make poor Delta identifiers.  ``name`` defaults to
    ``dax`` when omitted and ``type`` defaults to ``string``.

    Returns ``[]`` when the option is absent, which selects the map-based
    fallback schema.  Raises ``ValueError`` on a malformed entry — a typo here
    would otherwise surface as a silently all-null column.
    """
    raw = table_options.get("dax_columns")
    if raw is None or not str(raw).strip():
        return []

    try:
        entries = json.loads(str(raw))
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"Table option 'dax_columns' is not valid JSON: {exc}. Expected a "
            'JSON array like [{"dax": "Sales[Region]", "name": "region", '
            '"type": "string"}].'
        ) from exc

    if not isinstance(entries, list):
        raise ValueError(
            "Table option 'dax_columns' must be a JSON array of column objects, "
            f"got {type(entries).__name__}."
        )

    specs: list[dict] = []
    seen: set[str] = set()
    for index, entry in enumerate(entries):
        if not isinstance(entry, dict):
            raise ValueError(
                f"Entry {index} of 'dax_columns' must be an object, got {type(entry).__name__}."
            )

        dax_name = str(entry.get("dax") or "").strip()
        if not dax_name:
            raise ValueError(
                f"Entry {index} of 'dax_columns' is missing the required 'dax' "
                "key (the column name as returned by the API)."
            )

        column_name = str(entry.get("name") or dax_name).strip()
        if column_name in DAX_RESERVED_COLUMN_NAMES:
            raise ValueError(
                f"'dax_columns' entry {index} uses reserved column name "
                f"'{column_name}'. Reserved names: "
                f"{sorted(DAX_RESERVED_COLUMN_NAMES)}."
            )
        if column_name in seen:
            raise ValueError(f"'dax_columns' declares column '{column_name}' more than once.")
        seen.add(column_name)

        type_name = str(entry.get("type") or "string").strip().lower()
        if type_name not in DAX_COLUMN_TYPES:
            raise ValueError(
                f"'dax_columns' entry {index} has unsupported type "
                f"'{type_name}'. Supported: {sorted(DAX_COLUMN_TYPES)}."
            )

        specs.append({"dax": dax_name, "name": column_name, "type": type_name})
    return specs


def query_fingerprint(query: str) -> str:
    """Stable short identity for a configured DAX query string.

    Whitespace-insensitive so reformatting a query does not orphan the rows it
    already produced, but any change to the query's actual text does.
    """
    normalised = " ".join(str(query).split())
    return hashlib.sha256(normalised.encode("utf-8")).hexdigest()[:16]


def stringify(value: Any) -> str | None:
    """Render a DAX cell value for the string-typed ``columns`` map."""
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        # str(True) is "True"; JSON's "true" round-trips better.
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    return json_encode(value)


def none_if_empty(value: Any) -> Any:
    """Normalise ``{}`` to ``None``.

    The framework's ``parse_value`` rejects an empty dict for a StructType
    field, so any struct-shaped column has to be nulled out explicitly.
    """
    if isinstance(value, dict) and not value:
        return None
    return value
