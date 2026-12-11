"""A PROCESSING contact list is polled through the simulator until COMPLETE."""

import json
import shutil
from pathlib import Path

import pytest
from requests import Request

from databricks.labs.community_connector import source_simulator
from databricks.labs.community_connector.source_simulator import Simulator
from databricks.labs.community_connector.source_simulator.specs.hubspot.handlers.list_ids import (
    serve_list,
)
from tests.unit.sources.hubspot.test_hubspot_custom_objects import _connector_class

SPEC_DIR = Path(source_simulator.__file__).parent / "specs" / "hubspot"


@pytest.fixture(name="processing_corpus")
def _processing_corpus(tmp_path):
    corpus = tmp_path / "corpus"
    shutil.copytree(SPEC_DIR / "corpus", corpus)
    path = corpus / "contact_lists.json"
    lists = json.loads(path.read_text())
    lists[0]["processingStatus"] = "PROCESSING"
    path.write_text(json.dumps(lists))
    return corpus


def _memberships(conn, options):
    records, _ = conn.read_table("contact_list_memberships", {}, options)
    return list(records)


@pytest.mark.parametrize("generated", [False, True])
def test_processing_list_is_polled_until_complete(processing_corpus, generated):
    with Simulator(mode="simulate", spec_path=SPEC_DIR / "endpoints.yaml",
                   corpus_dir=processing_corpus):
        conn = _connector_class(generated)({"access_token": "simulator-fake-access-token"})
        rows = _memberships(conn, {"membership_processing_poll_seconds": "0"})
        assert [(row["listId"], row["recordId"]) for row in rows] == [("list-1", "1000")]

        conn = _connector_class(generated)({"access_token": "simulator-fake-access-token"})
        with pytest.raises(RuntimeError, match="did not reach COMPLETE after 0 polls"):
            _memberships(conn, {"membership_processing_max_polls": "0"})


def test_list_poll_route_reports_complete_and_404s_unknown_lists():
    corpus = {"contact_lists": [{"listId": "a", "processingStatus": "PROCESSING"}]}
    url = "https://api.hubapi.com/crm/lists/2026-09/"
    found = serve_list(Request("GET", url + "a").prepare(), None, corpus)
    assert found.json() == {"list": {"listId": "a", "processingStatus": "COMPLETE"}}
    assert corpus["contact_lists"][0]["processingStatus"] == "PROCESSING"
    assert serve_list(Request("GET", url + "missing").prepare(), None, corpus).status_code == 404
