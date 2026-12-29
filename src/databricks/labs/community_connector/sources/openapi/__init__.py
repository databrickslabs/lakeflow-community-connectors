"""OpenAPI community connector: any REST API described by an OpenAPI 3.x or Swagger 2.0 document.

Re-exports ``OpenApiLakeflowConnect`` and the data source class so callers can
import them from the package without reaching into the implementation module.
"""

from databricks.labs.community_connector.sources.openapi.openapi import (
    OpenApiLakeflowConnect,
)
from databricks.labs.community_connector.sparkpds import LakeflowSource


class OpenApiDataSource(LakeflowSource):
    _lakeflow_connect_cls = OpenApiLakeflowConnect


__all__ = ["OpenApiLakeflowConnect", "OpenApiDataSource"]
