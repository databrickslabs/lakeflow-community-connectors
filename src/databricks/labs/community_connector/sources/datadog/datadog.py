"""Datadog source connector (monitors, dashboards, incidents, SLOs, users, synthetics)."""

import json
import random
import re
import time
from typing import Iterator

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.datadog.datadog_schemas import (
    DEFAULT_SITE,
    INITIAL_BACKOFF,
    JSON_FIELDS,
    MAX_BACKOFF,
    MAX_ERROR_BODY_CHARS,
    MAX_RETRIES,
    PRIMARY_KEYS,
    REQUEST_TIMEOUT,
    TABLE_REQUESTS,
    TABLE_SCHEMAS,
)

_SITE_PATTERN = re.compile(r"^[a-z0-9]+([.-][a-z0-9]+)*$")


class DatadogLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for the Datadog REST API (API key + app key)."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        api_key = options.get("api_key")
        app_key = options.get("app_key")
        if not api_key or not app_key:
            raise ValueError("Datadog connector requires 'api_key' and 'app_key' options")
        site = options.get("site", DEFAULT_SITE).strip().lower()
        if not _SITE_PATTERN.match(site):
            raise ValueError(f"Invalid Datadog 'site' option: {site!r}")
        self._base_url = f"https://api.{site}/api"
        self._headers = {
            "DD-API-KEY": api_key,
            "DD-APPLICATION-KEY": app_key,
            "Accept": "application/json",
        }

    def list_tables(self) -> list[str]:
        return list(TABLE_SCHEMAS)

    def get_table_schema(
        self, table_name: str, table_options: dict[str, str]
    ) -> StructType:
        self._validate_table(table_name)
        return TABLE_SCHEMAS[table_name]

    def read_table_metadata(
        self, table_name: str, table_options: dict[str, str]
    ) -> dict:
        self._validate_table(table_name)
        return {
            "primary_keys": PRIMARY_KEYS[table_name],
            "ingestion_type": "snapshot",
        }

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Snapshot read: drain every page in one call and ignore start_offset."""
        self._validate_table(table_name)
        cfg = TABLE_REQUESTS[table_name]
        base_params = {
            api_name: table_options[opt]
            for opt, api_name in cfg["options"].items()
            if table_options.get(opt)
        }
        page_size = cfg["page_size"]
        records: list[dict] = []
        position = 0
        while True:
            params = dict(base_params)
            params[cfg["size_param"]] = page_size
            params[cfg["page_param"]] = position
            body = self._get(cfg["path"], params)
            page = body if cfg["records_key"] is None else body.get(cfg["records_key"])
            page = page or []
            records.extend(self._normalize(table_name, rec) for rec in page)
            if len(page) < page_size:
                break
            position += 1 if cfg["page_mode"] == "page" else page_size
        return iter(records), {}

    # ------------------------------------------------------------------
    # helpers
    # ------------------------------------------------------------------

    def _validate_table(self, table_name: str) -> None:
        if table_name not in TABLE_SCHEMAS:
            raise ValueError(
                f"Table '{table_name}' is not supported. "
                f"Supported tables: {list(TABLE_SCHEMAS)}"
            )

    @staticmethod
    def _normalize(table_name: str, record: dict) -> dict:
        """Serialise free-form objects to JSON strings; leave everything else raw."""
        out = dict(record)
        for path in JSON_FIELDS[table_name]:
            parts = path.split(".")
            target = out
            for key in parts[:-1]:
                child = target.get(key)
                if not isinstance(child, dict):
                    target = None
                    break
                child = dict(child)
                target[key] = child
                target = child
            if target is None or target.get(parts[-1]) is None:
                continue
            target[parts[-1]] = json.dumps(target[parts[-1]], sort_keys=True)
        return out

    @staticmethod
    def _retry_delay(response, attempt: int) -> float:
        """Numeric Retry-After / X-RateLimit-Reset if present, else backoff with jitter."""
        if response is not None:
            for header in ("Retry-After", "X-RateLimit-Reset"):
                raw = response.headers.get(header)
                try:
                    return min(max(float(raw), 0.0), MAX_BACKOFF)
                except (TypeError, ValueError):
                    continue
        backoff = min(INITIAL_BACKOFF * (2**attempt), MAX_BACKOFF)
        return backoff * (0.5 + random.random() / 2)

    def _get(self, path: str, params: dict) -> dict | list:
        """GET with bounded retries on transient failures only."""
        url = f"{self._base_url}{path}"
        for attempt in range(MAX_RETRIES):
            last_attempt = attempt == MAX_RETRIES - 1
            try:
                response = requests.get(
                    url, headers=self._headers, params=params, timeout=REQUEST_TIMEOUT
                )
            except (requests.ConnectionError, requests.Timeout) as e:
                if last_attempt:
                    raise RuntimeError(
                        f"Datadog request to {path} failed after {MAX_RETRIES} attempts: {e}"
                    ) from e
                time.sleep(self._retry_delay(None, attempt))
                continue
            if response.status_code == 429 or response.status_code >= 500:
                if last_attempt:
                    raise RuntimeError(
                        f"Datadog request to {path} failed with HTTP {response.status_code} "
                        f"after {MAX_RETRIES} attempts: {response.text[:MAX_ERROR_BODY_CHARS]}"
                    )
                time.sleep(self._retry_delay(response, attempt))
                continue
            if response.status_code >= 400:
                raise RuntimeError(
                    f"Datadog request to {path} failed with HTTP {response.status_code}: "
                    f"{response.text[:MAX_ERROR_BODY_CHARS]}"
                )
            return response.json()
        raise RuntimeError(f"Datadog request to {path} exhausted retries")
