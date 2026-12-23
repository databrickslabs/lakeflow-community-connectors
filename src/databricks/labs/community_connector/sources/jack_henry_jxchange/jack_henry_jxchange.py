"""Jack Henry jXchange (SOAP/XML) connector for GL accounts and GL history."""

import base64
import binascii
import hashlib
import json
import random
import re
import time
import uuid
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta, timezone
from typing import Iterator
from xml.sax.saxutils import escape

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.jack_henry_jxchange.jack_henry_jxchange_schemas import (  # pylint: disable=line-too-long
    ACCOUNT_KEY,
    DEFAULT_SCOPE,
    SOAP_ACTION_PREFIX,
    SOAP_NS,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)


_SHA256_DIGEST_INFO = bytes.fromhex("3031300d060960864801650304020105000420")


def _der_read(data: bytes, pos: int):
    """Read one DER element at ``pos``; return (tag, content_start, content_end)."""
    tag = data[pos]
    length = data[pos + 1]
    pos += 2
    if length & 0x80:
        n = length & 0x7F
        length = int.from_bytes(data[pos : pos + n], "big")
        pos += n
    if pos + length > len(data):
        raise ValueError("truncated DER data")
    return tag, pos, pos + length


def _rsa_numbers(pem: str):
    """Return (modulus, private exponent) from an unencrypted PKCS#1 or PKCS#8 RSA PEM key."""
    match = re.search(r"-----BEGIN (RSA )?PRIVATE KEY-----(.*?)-----END", pem, re.S)
    if not match:
        raise ValueError("not an unencrypted PEM RSA private key")
    try:
        der = base64.b64decode("".join(match.group(2).split()), validate=True)
        _, start, _ = _der_read(der, 0)  # outer SEQUENCE
        if not match.group(1):  # PKCS#8: version, algorithm, OCTET STRING(PKCS#1)
            _, _, end = _der_read(der, start)  # version
            _, _, end = _der_read(der, end)  # algorithm identifier
            _, start, _ = _der_read(der, end)  # octet string
            der = der[start:]
            _, start, _ = _der_read(der, 0)
        ints = []
        pos = start
        for _ in range(4):  # version, modulus, public exponent, private exponent
            _, c_start, c_end = _der_read(der, pos)
            ints.append(int.from_bytes(der[c_start:c_end], "big"))
            pos = c_end
    except (binascii.Error, IndexError) as e:
        raise ValueError("malformed RSA private key") from e
    return ints[1], ints[3]


def _b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _sign_rs256(claims: dict, pem: str, headers: dict = None) -> str:
    """Build a compact RS256 JWT signed with an unencrypted RSA PEM private key."""
    modulus, exponent = _rsa_numbers(pem)
    header = {"alg": "RS256", "typ": "JWT", **(headers or {})}
    signing_input = ".".join(
        _b64url(json.dumps(part, separators=(",", ":")).encode()) for part in (header, claims)
    )
    size = (modulus.bit_length() + 7) // 8
    digest = _SHA256_DIGEST_INFO + hashlib.sha256(signing_input.encode("ascii")).digest()
    if size < len(digest) + 11:
        raise ValueError("RSA key is too small for RS256")
    padded = b"\x00\x01" + b"\xff" * (size - len(digest) - 3) + b"\x00" + digest
    signature = pow(int.from_bytes(padded, "big"), exponent, modulus).to_bytes(size, "big")
    return f"{signing_input}.{_b64url(signature)}"


_TIMEOUT = 60
_MAX_RETRIES = 5
_INITIAL_BACKOFF = 1.0
_MAX_BACKOFF = 60.0
_MAX_ERROR_BODY = 300
_DEFAULT_PREFIXES = "0,1,2,3,4,5,6,7,8,9"
_MEMO_POST_VALUES = ("Excl", "Only", "True")


def _local(tag: str) -> str:
    """Strip the XML namespace from a tag."""
    return tag.rsplit("}", 1)[-1]


def _truncate(text: str) -> str:
    return text[:_MAX_ERROR_BODY]


def _parse_date(value: str, name: str) -> date:
    try:
        return date.fromisoformat(str(value).strip()[:10])
    except ValueError as e:
        raise ValueError(f"'{name}' must be a YYYY-MM-DD date, got {value!r}") from e


def _positive_int(options: dict, name: str, default: int | None, minimum: int = 1) -> int | None:
    raw = options.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        value = int(raw)
    except ValueError as e:
        raise ValueError(f"Table option '{name}' must be an integer, got {raw!r}") from e
    if value < minimum:
        raise ValueError(f"Table option '{name}' must be >= {minimum}, got {value}")
    return value


class JackHenryJxchangeLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for Jack Henry jXchange GL services."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        for name in ("soap_url", "token_url", "client_id", "private_key", "inst_rt_id"):
            if not options.get(name):
                raise ValueError(f"Missing required connection option '{name}'")
        self._soap_url = options["soap_url"]
        self._token_url = options["token_url"]
        self._client_id = options["client_id"]
        self._private_key = options["private_key"]
        self._inst_rt_id = options["inst_rt_id"]
        self._inst_env = options.get("inst_env") or "PROD"
        self._consumer_name = options.get("consumer_name") or ""
        self._consumer_prod = options.get("consumer_prod") or ""
        self._audience = options.get("jwt_audience") or self._token_url
        self._key_id = options.get("key_id")
        self._scope = options.get("scope") or DEFAULT_SCOPE

        self._token: str | None = None
        self._token_expiry = 0.0
        # Cap incremental reads at the init-time date so a trigger terminates.
        self._init_date = datetime.now(timezone.utc).date()
        self._lookback_applied = False
        self._accounts: list[dict] | None = None

    # ------------------------------------------------------------------
    # LakeflowConnect interface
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
        if table_name == "gl_accounts":
            return iter(self._list_accounts(table_options)), {}
        return self._read_history(start_offset, table_options)

    # ------------------------------------------------------------------
    # Table readers
    # ------------------------------------------------------------------

    def _validate_table(self, table_name: str) -> None:
        if table_name not in TABLE_SCHEMAS:
            raise ValueError(
                f"Table '{table_name}' is not supported. Supported tables: {self.list_tables()}"
            )

    def _prefixes(self, table_options: dict) -> list[str]:
        raw = table_options.get("acct_id_prefixes") or _DEFAULT_PREFIXES
        prefixes = [p.strip() for p in raw.split(",") if p.strip()]
        if not prefixes:
            raise ValueError("Table option 'acct_id_prefixes' has no prefixes")
        return prefixes

    def _list_accounts(self, table_options: dict) -> list[dict]:
        """Enumerate GL accounts by AcctId prefix (GLAcctSrch needs a filter)."""
        page_size = _positive_int(table_options, "page_size", 100)
        seen: set[tuple] = set()
        accounts: list[dict] = []
        for prefix in self._prefixes(table_options):
            filters = f'<AcctId SrchType="StartsWith">{escape(prefix)}</AcctId>'
            for rec in self._search("GLAcctSrch", "GLAcctSrchRec", filters, page_size):
                key = tuple(rec.get(k) for k in ACCOUNT_KEY)
                if key not in seen:
                    seen.add(key)
                    accounts.append(rec)
        return accounts

    def _read_history(
        self, start_offset: dict, table_options: dict
    ) -> tuple[Iterator[dict], dict]:
        """Read one PostDt window of GL history for every account.

        GLHistSrch returns newest-first, so each window is drained completely and
        the cursor advances to the window end. ``window_days`` bounds the window.
        The optional ``max_records_per_batch`` makes the read fetch the window one
        PostDt day at a time (the first request also covers the lookback days) and
        stop after the first day whose rows reach the cap; the cursor moves to that
        day, so a batch is cut only where PostDt changes, later days are fetched by
        the next call, and nothing beyond the cap is downloaded or buffered. Records
        are deduplicated downstream on the primary key, which makes the lookback
        re-read safe.
        """
        cursor = None
        if start_offset and start_offset.get("cursor"):
            cursor = _parse_date(start_offset["cursor"], "cursor")
        if cursor is not None and cursor >= self._init_date:
            return iter([]), start_offset

        window_days = _positive_int(table_options, "window_days", 31)
        lookback_days = _positive_int(table_options, "lookback_days", 3, minimum=0)
        if cursor is None:
            if not table_options.get("start_date"):
                raise ValueError("Table option 'start_date' (YYYY-MM-DD) is required")
            base = _parse_date(table_options["start_date"], "start_date")
            if base > self._init_date:
                return iter([]), start_offset or {}
            window_start = base
        else:
            base = cursor + timedelta(days=1)
            window_start = base
            if not self._lookback_applied:
                window_start = base - timedelta(days=lookback_days)
        self._lookback_applied = True
        window_end = min(base + timedelta(days=window_days - 1), self._init_date)

        memo = table_options.get("memo_post_inc") or "Excl"
        if memo not in _MEMO_POST_VALUES:
            raise ValueError(
                f"Table option 'memo_post_inc' must be one of {_MEMO_POST_VALUES}, got {memo!r}"
            )
        page_size = _positive_int(table_options, "page_size", 100)
        max_records = _positive_int(table_options, "max_records_per_batch", None)

        if self._accounts is None:
            self._accounts = self._list_accounts(table_options)

        if max_records is None:
            chunks = [(window_start, window_end)]
        else:
            # The first chunk covers the lookback days plus the first new day; after
            # that one day per chunk, so a cap stops fetching at a PostDt boundary.
            chunks = [(window_start, base)] + [
                (base + timedelta(days=i), base + timedelta(days=i))
                for i in range(1, (window_end - base).days + 1)
            ]

        records: list[dict] = []
        cursor_day = window_end
        for chunk_start, chunk_end in chunks:
            for account in self._accounts:
                filters = "".join(
                    f"<{k}>{escape(str(account[k]))}</{k}>"
                    for k in ACCOUNT_KEY
                    if account.get(k) is not None
                )
                if table_options.get("batch_num"):
                    filters += f"<BatchNum>{escape(str(table_options['batch_num']))}</BatchNum>"
                filters += (
                    f"<StartDt>{chunk_start.isoformat()}</StartDt>"
                    f"<EndDt>{chunk_end.isoformat()}</EndDt>"
                    f"<MemoPostInc>{memo}</MemoPostInc><SrtMthd>PostDt</SrtMthd>"
                )
                records.extend(self._search("GLHistSrch", "GLHistSrchRec", filters, page_size))
            if max_records is not None and len(records) >= max_records:
                cursor_day = chunk_end
                break
        return iter(records), {"cursor": cursor_day.isoformat()}

    # ------------------------------------------------------------------
    # SOAP plumbing
    # ------------------------------------------------------------------

    def _search(
        self, action: str, rec_tag: str, filters_xml: str, page_size: int
    ) -> Iterator[dict]:
        """Page through a jXchange search service using MaxRec/Cursor."""
        schema_fields = {
            "GLAcctSrchRec": TABLE_SCHEMAS["gl_accounts"].fieldNames(),
            "GLHistSrchRec": TABLE_SCHEMAS["gl_account_history"].fieldNames(),
        }[rec_tag]
        cursor = ""
        while True:
            root = self._call(action, filters_xml, page_size, cursor)
            for elem in root.iter():
                if _local(elem.tag) == rec_tag:
                    yield self._to_record(elem, schema_fields)
            more, next_cursor = self._paging(root)
            if not more:
                return
            if not next_cursor or next_cursor == cursor:
                raise RuntimeError(
                    f"{action} reported MoreRec=true but returned no new Cursor"
                )
            cursor = next_cursor

    @staticmethod
    def _to_record(elem: ET.Element, fields: list[str]) -> dict:
        record: dict = {name: None for name in fields}
        for child in elem:
            name = _local(child.tag)
            if name == "TrnDescArray":
                remarks = [
                    {"Rmk": (rmk.text or "").strip() or None}
                    for info in child
                    for rmk in info
                    if _local(rmk.tag) == "Rmk"
                ]
                record[name] = remarks
            elif name in record and len(child) == 0:
                record[name] = (child.text or "").strip() or None
        return record

    @staticmethod
    def _paging(root: ET.Element) -> tuple[bool, str]:
        for elem in root.iter():
            if _local(elem.tag) == "SrchMsgRsHdr":
                values = {_local(c.tag): (c.text or "").strip() for c in elem}
                return values.get("MoreRec", "").lower() == "true", values.get("Cursor", "")
        return False, ""

    def _envelope(self, action: str, filters_xml: str, page_size: int, cursor: str) -> bytes:
        header = (
            f"<jXLogTrackingId>{uuid.uuid4()}</jXLogTrackingId>"
            f"<InstRtId>{escape(self._inst_rt_id)}</InstRtId>"
            f"<InstEnv>{escape(self._inst_env)}</InstEnv>"
            f"<ValidConsmName>{escape(self._consumer_name)}</ValidConsmName>"
            f"<ValidConsmProd>{escape(self._consumer_prod)}</ValidConsmProd>"
        )
        xml = (
            '<SOAP-ENV:Envelope xmlns:SOAP-ENV="http://schemas.xmlsoap.org/soap/envelope/">'
            f'<SOAP-ENV:Body><{action} xmlns="{SOAP_NS}"><SrchMsgRqHdr>'
            f"<jXchangeHdr>{header}</jXchangeHdr>"
            f"<MaxRec>{page_size}</MaxRec><Cursor>{escape(cursor)}</Cursor>"
            f"</SrchMsgRqHdr>{filters_xml}</{action}></SOAP-ENV:Body></SOAP-ENV:Envelope>"
        )
        return xml.encode("utf-8")

    def _call(self, action: str, filters_xml: str, page_size: int, cursor: str) -> ET.Element:
        body = self._envelope(action, filters_xml, page_size, cursor)
        resp = self._post(action, body)
        try:
            root = ET.fromstring(resp.content)
        except ET.ParseError as e:
            raise RuntimeError(
                f"{action} returned invalid XML: {_truncate(resp.text)}"
            ) from e
        for elem in root.iter():
            if _local(elem.tag) == "Fault":
                fault = " ".join((t or "").strip() for t in elem.itertext())
                raise RuntimeError(f"{action} SOAP fault: {_truncate(fault)}")
        for elem in root.iter():
            values = {_local(c.tag): (c.text or "").strip() for c in elem if len(c) == 0}
            if values.get("ErrCat", "").lower() == "error":
                raise RuntimeError(
                    f"{action} failed: {values.get('ErrCode', '')} "
                    f"{_truncate(values.get('ErrDesc', ''))}"
                )
        return root

    def _post(self, action: str, body: bytes) -> requests.Response:
        """POST a SOAP envelope.

        Connection errors, timeouts, 429 and 5xx are retried up to ``_MAX_RETRIES`` (5)
        times, sleeping for a numeric Retry-After or else exponential backoff with
        jitter. A 401 clears the cached token and retries once with a fresh token
        without using the retry budget. Other 4xx fail immediately.
        """
        refreshed = False
        attempt = 0
        while True:
            headers = {
                "Content-Type": "text/xml; charset=utf-8",
                "SOAPAction": f'"{SOAP_ACTION_PREFIX}{action}"',
                "Authorization": f"Bearer {self._get_token()}",
            }
            try:
                resp = requests.post(
                    self._soap_url, data=body, headers=headers, timeout=_TIMEOUT
                )
            except (requests.ConnectionError, requests.Timeout) as e:
                if attempt >= _MAX_RETRIES:
                    raise RuntimeError(f"{action} failed after retries: {e}") from e
                self._sleep(attempt, None)
                attempt += 1
                continue

            if resp.status_code == 401 and not refreshed:
                refreshed = True
                self._token = None
                continue
            if resp.status_code == 429 or resp.status_code >= 500:
                if attempt >= _MAX_RETRIES:
                    raise RuntimeError(
                        f"{action} failed with HTTP {resp.status_code}: {_truncate(resp.text)}"
                    )
                self._sleep(attempt, resp.headers.get("Retry-After"))
                attempt += 1
                continue
            if resp.status_code >= 400:
                raise RuntimeError(
                    f"{action} failed with HTTP {resp.status_code}: {_truncate(resp.text)}"
                )
            return resp

    @staticmethod
    def _sleep(attempt: int, retry_after: str | None) -> None:
        """Sleep for a numeric Retry-After as given, else exponential backoff with jitter."""
        delay = None
        if retry_after is not None:
            try:
                delay = max(float(retry_after), 0.0)
            except ValueError:
                delay = None
        if delay is None:
            delay = min(_INITIAL_BACKOFF * (2**attempt), _MAX_BACKOFF)
            delay += random.uniform(0, delay / 2)
        time.sleep(delay)

    # ------------------------------------------------------------------
    # OAuth 2.0 client credentials with signed JWT assertion
    # ------------------------------------------------------------------

    def _get_token(self) -> str:
        if self._token and time.time() < self._token_expiry - 30:
            return self._token
        now = int(time.time())
        claims = {
            "iss": self._client_id,
            "sub": self._client_id,
            "aud": self._audience,
            "iat": now,
            "exp": now + 300,
            "jti": str(uuid.uuid4()),
        }
        headers = {"kid": self._key_id} if self._key_id else None
        try:
            assertion = _sign_rs256(claims, self._private_key, headers)
        except ValueError as e:
            raise ValueError("Could not sign the JWT assertion with 'private_key'") from e
        data = {
            "grant_type": "client_credentials",
            "client_assertion_type": "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
            "client_assertion": assertion,
            "scope": self._scope,
        }
        attempt = 0
        while True:
            try:
                resp = requests.post(self._token_url, data=data, timeout=_TIMEOUT)
            except (requests.ConnectionError, requests.Timeout) as e:
                if attempt >= _MAX_RETRIES:
                    raise RuntimeError(f"Token request failed after retries: {e}") from e
                self._sleep(attempt, None)
                attempt += 1
                continue
            if resp.status_code == 429 or resp.status_code >= 500:
                if attempt >= _MAX_RETRIES:
                    raise RuntimeError(
                        f"Token request failed with HTTP {resp.status_code}"
                    )
                self._sleep(attempt, resp.headers.get("Retry-After"))
                attempt += 1
                continue
            break
        if resp.status_code != 200:
            raise RuntimeError(f"Token request failed with HTTP {resp.status_code}")
        try:
            payload = resp.json()
            self._token = payload["access_token"]
            self._token_expiry = time.time() + float(payload.get("expires_in", 300))
        except (ValueError, KeyError) as e:
            raise RuntimeError("Token response did not contain an access_token") from e
        return self._token
