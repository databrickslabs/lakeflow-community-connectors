"""Braintree source connector."""

from databricks.labs.community_connector.sources.braintree.braintree import (
    BraintreeLakeflowConnect,
)
from databricks.labs.community_connector.sparkpds import LakeflowSource


class BraintreeDataSource(LakeflowSource):
    """Spark data source binding for the Braintree connector."""

    _lakeflow_connect_cls = BraintreeLakeflowConnect


__all__ = ["BraintreeLakeflowConnect", "BraintreeDataSource"]
