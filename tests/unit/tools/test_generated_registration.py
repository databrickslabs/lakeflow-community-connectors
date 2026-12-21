"""Exercise the merged source the same way Spark registers it on the driver."""

import runpy

from pyspark import cloudpickle
from pyspark.sql.datasource import DataSource

from databricks.labs.community_connector.sparkpds import registry
from tools.scripts import merge_python_source


class Registry:
    def register(self, data_source):
        self.registered = cloudpickle.loads(cloudpickle.dumps(data_source))


class Driver:
    def __init__(self):
        self.dataSource = Registry()  # pylint: disable=invalid-name  # Spark API

    def __reduce__(self):
        raise AssertionError("Spark driver captured during source registration")


def test_generated_example_registry_round_trip_smoke():
    driver = Driver()
    registry.register(driver, "example")
    assert issubclass(driver.dataSource.registered, DataSource)


def test_generator_does_not_capture_driver_when_source_references_spark(tmp_path, monkeypatch):
    # A connector method can refer to a module global called spark. Nesting the
    # class inside register_lakeflow_source(spark) turns that name into a closure
    # over the driver, even if the method never runs during registration.
    read_file = merge_python_source.read_file_content

    def read_source(path):
        if path.name == "example.py":
            return (
                "class ExampleLakeflowConnect(LakeflowConnect):\n"
                "    def spark_version(self):\n"
                "        return spark.version\n"
            )
        return read_file(path)

    monkeypatch.setattr(merge_python_source, "read_file_content", read_source)
    merged = tmp_path / "example_generated.py"
    merge_python_source.merge_files("example", merged)
    assert "return spark.version" in merged.read_text(encoding="utf-8")
    register = runpy.run_path(str(merged))["register_lakeflow_source"]

    driver = Driver()
    register(driver)
    assert issubclass(driver.dataSource.registered, DataSource)
