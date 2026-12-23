"""ArcGIS Feature Service source connector."""

from databricks.labs.community_connector.sources.arcgis.arcgis import ArcgisLakeflowConnect


from databricks.labs.community_connector.sparkpds import LakeflowSource


class ArcgisDataSource(LakeflowSource):
    _lakeflow_connect_cls = ArcgisLakeflowConnect


__all__ = ["ArcgisLakeflowConnect",
    "ArcgisDataSource",
]
