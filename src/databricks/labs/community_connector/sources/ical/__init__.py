"""iCalendar (RFC 5545) feed connector."""

from databricks.labs.community_connector.sources.ical.ical import IcalLakeflowConnect

from databricks.labs.community_connector.sparkpds import LakeflowSource


class IcalDataSource(LakeflowSource):
    _lakeflow_connect_cls = IcalLakeflowConnect
    # Override the Spark format name with the source name once this no
    # longer relies on UC connection-option injection. Kept as the default
    # "lakeflow_connect" for now so existing pipelines keep working.
    # _format_name = "ical"


__all__ = ["IcalLakeflowConnect", "IcalDataSource"]
