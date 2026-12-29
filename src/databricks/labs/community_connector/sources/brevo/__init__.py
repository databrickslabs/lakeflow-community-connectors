"""Brevo source connector."""

from databricks.labs.community_connector.sources.brevo.brevo import BrevoLakeflowConnect

from databricks.labs.community_connector.sparkpds import LakeflowSource


class BrevoDataSource(LakeflowSource):
    """Spark data source binding for the Brevo connector."""

    _lakeflow_connect_cls = BrevoLakeflowConnect


__all__ = [
    "BrevoLakeflowConnect",
    "BrevoDataSource",
]
