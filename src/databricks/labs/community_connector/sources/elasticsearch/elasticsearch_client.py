"""HTTP client and authentication for the Elasticsearch connector."""

import base64
import logging
from typing import Any

import requests
from requests.adapters import HTTPAdapter, Retry

# (connect, read) timeouts in seconds for every request.
DEFAULT_TIMEOUT = (10.0, 60.0)
RETRIABLE_STATUS_CODES = (429, 500, 502, 503, 504)
# Longest wait honoured from a Retry-After header before retrying.
MAX_RETRY_AFTER_SECONDS = 60.0


logger = logging.getLogger(__name__)


class _CappedRetry(Retry):
    """``Retry`` that waits at most ``MAX_RETRY_AFTER_SECONDS`` for a ``Retry-After``
    and logs every retry, so a cluster under load shows up in the pipeline log."""

    def get_retry_after(self, response: Any) -> float | None:
        seconds = super().get_retry_after(response)
        return None if seconds is None else min(seconds, MAX_RETRY_AFTER_SECONDS)

    def increment(self, method=None, url=None, response=None, error=None, *args, **kwargs):
        retry = super().increment(method, url, response, error, *args, **kwargs)
        cause = f"HTTP {response.status}" if response is not None else type(error).__name__
        logger.warning(
            "Retrying Elasticsearch %s %s after %s (%d retries left)",
            method, (url or "").split("?")[0], cause, retry.total or 0,
        )
        return retry


class ElasticsearchAuth:
    """Builds the ``Authorization`` header for one authentication method."""

    kind: str = ""
    keys: tuple[str, ...] = ()

    def __init__(self, **credentials: str) -> None:
        self._credentials = credentials

    def headers(self) -> dict[str, str]:
        raise NotImplementedError


class ApiKeyAuth(ElasticsearchAuth):
    """``Authorization: ApiKey <base64(id:api_key)>`` (the ``encoded`` API key value)."""

    kind = "API_KEY"
    keys = ("api_key",)

    def headers(self) -> dict[str, str]:
        return {"Authorization": f"ApiKey {self._credentials['api_key']}"}


class BearerAuth(ElasticsearchAuth):
    """``Authorization: Bearer <token>`` (service account or OAuth/OIDC access token)."""

    kind = "BEARER"
    keys = ("token",)

    def headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._credentials['token']}"}


class BasicAuth(ElasticsearchAuth):
    """HTTP Basic authentication with a native or realm user."""

    kind = "BASIC"
    keys = ("username", "password")

    def headers(self) -> dict[str, str]:
        raw = f"{self._credentials['username']}:{self._credentials['password']}"
        return {"Authorization": f"Basic {base64.b64encode(raw.encode()).decode()}"}


AUTH_METHODS: tuple[type[ElasticsearchAuth], ...] = (ApiKeyAuth, BearerAuth, BasicAuth)


def build_auth(options: dict[str, str]) -> ElasticsearchAuth:
    """Pick the auth method from ``authentication`` or from the credentials supplied.

    ``authentication`` (``API_KEY`` / ``BEARER`` / ``BASIC``) is optional. Without it,
    the first method whose credentials are all present is used.
    """
    requested = (options.get("authentication") or "").strip().upper()
    if requested:
        method = next((m for m in AUTH_METHODS if m.kind == requested), None)
        if method is None:
            supported = ", ".join(m.kind for m in AUTH_METHODS)
            raise ValueError(
                f"Unsupported authentication '{requested}'. Supported: {supported}."
            )
    else:
        method = next(
            (m for m in AUTH_METHODS if all(options.get(k) for k in m.keys)), None
        )
        if method is None:
            raise ValueError(
                "Missing credentials: provide 'api_key', 'token', or 'username' and 'password'."
            )

    missing = [k for k in method.keys if not options.get(k)]
    if missing:
        raise ValueError(
            f"Missing required option(s) for {method.kind} authentication: {', '.join(missing)}"
        )
    return method(**{k: options[k] for k in method.keys})


class ElasticsearchClient:
    """Thin JSON client over a ``requests.Session`` with retry/backoff on transient errors."""

    def __init__(
        self,
        endpoint: str,
        auth: ElasticsearchAuth,
        verify_ssl: bool = True,
        timeout: tuple[float, float] = DEFAULT_TIMEOUT,
        max_retries: int = 5,
        backoff_factor: float = 2.0,
    ) -> None:
        self._endpoint = endpoint.rstrip("/")
        self._auth = auth
        self._verify_ssl = verify_ssl
        self._timeout = timeout
        self._max_retries = max_retries
        self._backoff_factor = backoff_factor
        self._session: requests.Session | None = None

    @property
    def session(self) -> requests.Session:
        # Created lazily so the connector instance stays picklable until first use.
        if self._session is None:
            retry = _CappedRetry(
                total=self._max_retries,
                connect=self._max_retries,
                read=self._max_retries,
                status=self._max_retries,
                backoff_factor=self._backoff_factor,
                status_forcelist=RETRIABLE_STATUS_CODES,
                allowed_methods=frozenset(["GET", "POST", "DELETE"]),
                respect_retry_after_header=True,
                raise_on_status=False,
            )
            session = requests.Session()
            adapter = HTTPAdapter(max_retries=retry)
            for prefix in list(session.adapters):
                session.mount(prefix, adapter)
            session.headers.update({"Content-Type": "application/json"})
            session.headers.update(self._auth.headers())
            self._session = session
        return self._session

    def __getstate__(self) -> dict:
        state = self.__dict__.copy()
        state["_session"] = None
        return state

    def request(
        self,
        method: str,
        path: str,
        params: dict | None = None,
        body: dict | None = None,
    ) -> Any:
        resp = self.session.request(
            method,
            f"{self._endpoint}{path}",
            params=params,
            json=body,
            verify=self._verify_ssl,
            timeout=self._timeout,
        )
        if resp.status_code >= 400:
            raise requests.HTTPError(
                f"Elasticsearch {method} {path} failed with HTTP {resp.status_code}: "
                f"{_error_reason(resp)}{auth_hint(resp.status_code, self._auth)}",
                response=resp,
            )
        try:
            return resp.json()
        except ValueError as exc:
            raise RuntimeError(
                f"Elasticsearch {method} {path} returned HTTP {resp.status_code} with a body "
                "that is not JSON"
            ) from exc

    def get(self, path: str, params: dict | None = None) -> Any:
        return self.request("GET", path, params=params)

    def post(self, path: str, body: dict | None = None, params: dict | None = None) -> Any:
        return self.request("POST", path, params=params, body=body)

    def delete(self, path: str, body: dict | None = None) -> Any:
        return self.request("DELETE", path, body=body)


def auth_hint(status_code: int, auth: ElasticsearchAuth) -> str:
    """Point 401/403 errors at the connection options to check."""
    options = " and ".join(f"'{k}'" for k in auth.keys)
    if status_code == 401:
        return (
            f" (authentication failed: check {options} of the {auth.kind} credentials;"
            " the key or token may be expired or revoked)"
        )
    if status_code == 403:
        return (
            f" (the {auth.kind} credentials from {options} lack privileges: grant 'read'"
            " and 'view_index_metadata' on the index, alias or data stream)"
        )
    return ""


def _error_reason(resp: requests.Response) -> str:
    """Extract Elasticsearch's ``error.reason`` without echoing request data."""
    try:
        body = resp.json()
    except ValueError:
        return resp.reason or ""
    err = body.get("error") if isinstance(body, dict) else None
    if isinstance(err, dict):
        return f"{err.get('type', '')}: {err.get('reason', '')}".strip(": ")
    return str(err or resp.reason or "")
