"""deal_products: deal ids are sent in chunks of 100 as the parent pages arrive.

The fake stands in for /deals, /deals/archived and /deals/products because there
is no Pipedrive account.  It filters products by the ``deal_ids`` it receives.
"""

from databricks.labs.community_connector.sources.pipedrive import pipedrive_schemas
from databricks.labs.community_connector.sources.pipedrive.pipedrive import (
    DEAL_PRODUCTS_BATCH,
    PipedriveLakeflowConnect,
)

PRODUCTS = pipedrive_schemas.TABLE_CONFIG["deal_products"]["path"]


class _ProductsFake:
    def __init__(self, parents):
        self.parents = parents  # path -> list of deal ids
        self.product_requests = []

    def iter_v2_pages(self, path, params):
        if path == PRODUCTS:
            ids = [int(d) for d in params["deal_ids"].split(",")]
            self.product_requests.append(ids)
            yield [{"id": f"p{d}", "deal_id": d} for d in ids]
            return
        ids = self.parents[path]
        page_size = 40  # small pages, so the walk spans several page requests
        for start in range(0, len(ids), page_size):
            yield [{"id": d, "update_time": "2024-01-01 00:00:00"} for d in ids[start : start + page_size]]


def test_product_requests_are_chunked_and_cover_each_deal_once():
    parents = {
        pipedrive_schemas.DEAL_PARENT_PATHS[0]: list(range(1, 251)),
        pipedrive_schemas.DEAL_PARENT_PATHS[1]: list(range(240, 271)),  # overlaps 240-250
    }
    client = _ProductsFake(parents)
    connector = PipedriveLakeflowConnect({"api_token": "fake"})
    connector._client = client  # pylint: disable=protected-access

    rows = list(connector._read_deal_products())  # pylint: disable=protected-access

    sent = [d for request in client.product_requests for d in request]
    assert all(len(request) <= DEAL_PRODUCTS_BATCH for request in client.product_requests)
    assert len(client.product_requests) == 3  # 270 unique deals: 100, 100, 70
    assert sorted(sent) == list(range(1, 271))
    assert len(rows) == 270
