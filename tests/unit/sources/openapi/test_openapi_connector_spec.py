"""The connector spec must require base_url in every method that sends credentials."""

from pathlib import Path

import yaml

from databricks.labs.community_connector.sources.openapi import openapi as openapi_module


def test_spec_requires_base_url_in_every_method_that_sends_credentials():
    spec_path = Path(openapi_module.__file__).parent / "connector_spec.yaml"
    spec = yaml.safe_load(spec_path.read_text(encoding="utf-8"))
    methods = {
        m["name"]: {p["name"]: p for p in m["parameters"]}
        for m in spec["connection"]["auth_methods"]
    }
    # Credentials, the API key placement and extra_headers go to base_url's host, so a method
    # that sends any of them requires base_url on the connection.
    assert methods["none"]["base_url"]["required"] is False
    for name in ("bearer", "basic", "api_key", "extra_headers"):
        assert methods[name]["base_url"]["required"] is True
