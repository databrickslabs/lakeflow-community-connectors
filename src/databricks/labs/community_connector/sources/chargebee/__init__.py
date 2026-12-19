"""Chargebee source connector."""

from databricks.labs.community_connector.sources.chargebee.chargebee import (
    ChargebeeLakeflowConnect,
)
from databricks.labs.community_connector.sparkpds import LakeflowSource


class ChargebeeDataSource(LakeflowSource):
    _lakeflow_connect_cls = ChargebeeLakeflowConnect


__all__ = ["ChargebeeLakeflowConnect", "ChargebeeDataSource"]
