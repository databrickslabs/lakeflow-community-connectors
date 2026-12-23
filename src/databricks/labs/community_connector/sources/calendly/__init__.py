"""Calendly source connector."""

from databricks.labs.community_connector.sources.calendly.calendly import CalendlyLakeflowConnect
from databricks.labs.community_connector.sparkpds import LakeflowSource


class CalendlyDataSource(LakeflowSource):
    """Spark data source binding for the Calendly connector."""

    _lakeflow_connect_cls = CalendlyLakeflowConnect


__all__ = ["CalendlyLakeflowConnect", "CalendlyDataSource"]
