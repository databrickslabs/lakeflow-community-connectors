"""Batch reads of OData tables make one read_table call.

OData reads the whole table when start_offset is None and may return
capability verdicts in the offset; a batch read that followed that offset
would re-read the table and emit every row twice.
"""

import responses

from databricks.labs.community_connector.sources.odata.odata import ODataLakeflowConnect
from databricks.labs.community_connector.sparkpds.lakeflow_datasource import (
    TABLE_NAME,
    LakeflowBatchReader,
)
from tests.unit.sources.odata.test_odata_delta import SERVICE_URL, _make, _mock_metadata


def test_odata_opts_out_of_batch_offset_following():
    assert ODataLakeflowConnect.batch_read_single_call is True


@responses.activate
def test_batch_read_with_delta_auto_returns_each_row_once():
    _mock_metadata()
    responses.add_callback(
        responses.GET,
        f"{SERVICE_URL}Customers",
        callback=lambda request: (
            200,
            {},
            '{"value": [{"Id": 1, "Name": "A", "ModifiedAt": "2024-01-01T00:00:00Z"}]}',
        ),
    )
    connector = _make()
    opts = {TABLE_NAME: "Customers", "delta_tracking": "auto"}
    schema = connector.get_table_schema("Customers", opts)
    reader = LakeflowBatchReader(opts, schema, connector)
    rows = [row.Id for partition in reader.partitions() for row in reader.read(partition)]
    assert rows == [1]
