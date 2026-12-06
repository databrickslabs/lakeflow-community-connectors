"""Exercise the merged source the same way Spark registers it on the driver."""

from pyspark import cloudpickle
from pyspark.sql.datasource import DataSource

from databricks.labs.community_connector.sparkpds import registry


def test_generated_source_can_be_serialized_without_the_driver():
    class Registry:
        def register(self, data_source):
            self.registered = cloudpickle.loads(cloudpickle.dumps(data_source))

    class Driver:
        def __init__(self):
            self.dataSource = Registry()

        def __reduce__(self):
            raise AssertionError("Spark driver captured during source registration")

    driver = Driver()
    registry.register(driver, "example")
    assert issubclass(driver.dataSource.registered, DataSource)
