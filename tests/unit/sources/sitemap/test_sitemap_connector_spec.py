"""The connector spec must require base_url in every method that sends credentials."""

from pathlib import Path

import yaml

from databricks.labs.community_connector.sources.sitemap import sitemap as sitemap_module


def test_spec_requires_base_url_in_every_method_that_sends_credentials():
    spec_path = Path(sitemap_module.__file__).parent / "connector_spec.yaml"
    spec = yaml.safe_load(spec_path.read_text(encoding="utf-8"))
    methods = {
        m["name"]: {p["name"]: p for p in m["parameters"]}
        for m in spec["connection"]["auth_methods"]
    }
    # Credentials and extra_headers go only to base_url, so a method that sends them requires it.
    assert methods["none"]["base_url"]["required"] is False
    for name in ("basic", "bearer", "extra_headers"):
        assert methods[name]["base_url"]["required"] is True
