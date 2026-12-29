"""DigitalOcean connector (read-only snapshot tables)."""

import random
import time
from typing import Iterator

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.digitalocean.digitalocean_schemas import TABLES

BASE_URL = "https://api.digitalocean.com"
PER_PAGE = 200
TIMEOUT = 30
MAX_RETRIES = 5
INITIAL_BACKOFF = 1.0
MAX_BACKOFF = 60.0
ERROR_BODY_LIMIT = 300


class DigitaloceanLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for the DigitalOcean v2 API."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        token = options.get("api_token")
        if not token:
            raise ValueError("DigitalOcean connector requires the 'api_token' option")
        self._headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}

    def list_tables(self) -> list[str]:
        return list(TABLES)

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        return self._table(table_name)[2]

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        return {"primary_keys": self._table(table_name)[3], "ingestion_type": "snapshot"}

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Drain every page; the incoming offset is ignored (snapshot).

        For ``invoices`` only finalized invoices are returned; the separate
        ``invoice_preview`` object (current month, still changing) is excluded.
        """
        path, key, _, _ = self._table(table_name)
        return iter(self._read_all(path, key)), {}

    @staticmethod
    def _table(table_name: str):
        if table_name not in TABLES:
            raise ValueError(f"Unsupported table: {table_name!r}. Supported: {list(TABLES)}")
        return TABLES[table_name]

    def _read_all(self, path: str, key: str) -> list[dict]:
        records: list[dict] = []
        page = 1
        while True:
            body = self._get(path, {"page": page, "per_page": PER_PAGE})
            records.extend(body.get(key) or [])
            next_url = ((body.get("links") or {}).get("pages") or {}).get("next")
            if not next_url:
                return records
            page += 1

    def _get(self, path: str, params: dict) -> dict:
        """GET with bounded retries on transient failures only."""
        url = BASE_URL + path
        for attempt in range(MAX_RETRIES + 1):
            try:
                resp = requests.get(url, headers=self._headers, params=params, timeout=TIMEOUT)
            except (requests.ConnectionError, requests.Timeout) as e:
                if attempt == MAX_RETRIES:
                    raise RuntimeError(f"DigitalOcean request to {path} failed: {e}") from e
                time.sleep(self._backoff(attempt, {}))
                continue
            if resp.status_code == 200:
                return resp.json()
            transient = resp.status_code == 429 or resp.status_code >= 500
            if not transient or attempt == MAX_RETRIES:
                raise RuntimeError(
                    f"DigitalOcean API error {resp.status_code} for {path}: "
                    f"{resp.text[:ERROR_BODY_LIMIT]}"
                )
            time.sleep(self._backoff(attempt, resp.headers))
        raise RuntimeError(f"DigitalOcean request to {path} exhausted retries")

    @staticmethod
    def _backoff(attempt: int, headers) -> float:
        """Seconds to wait: numeric Retry-After, else ratelimit-reset (epoch), else backoff."""
        retry_after = headers.get("Retry-After")
        if retry_after is not None:
            try:
                return min(max(float(retry_after), 0.0), MAX_BACKOFF)
            except ValueError:
                pass
        reset = headers.get("ratelimit-reset")
        if reset is not None:
            try:
                return min(max(float(reset) - time.time(), 0.0), MAX_BACKOFF)
            except ValueError:
                pass
        return min(INITIAL_BACKOFF * 2**attempt, MAX_BACKOFF) * (0.5 + random.random() / 2)
