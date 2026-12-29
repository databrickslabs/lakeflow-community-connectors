"""Static schemas and table metadata for the DigitalOcean connector."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

_STR_ARRAY = ArrayType(StringType())
_LONG_ARRAY = ArrayType(LongType())

REGION_SCHEMA = StructType([
    StructField("slug", StringType()),
    StructField("name", StringType()),
    StructField("sizes", _STR_ARRAY),
    StructField("available", BooleanType()),
    StructField("features", _STR_ARRAY),
])

_NETWORK_SCHEMA = StructType([
    StructField("ip_address", StringType()),
    StructField("netmask", StringType()),
    StructField("gateway", StringType()),
    StructField("type", StringType()),
])

DROPLETS_SCHEMA = StructType([
    StructField("id", LongType(), False),
    StructField("name", StringType()),
    StructField("memory", LongType()),
    StructField("vcpus", LongType()),
    StructField("disk", LongType()),
    StructField("locked", BooleanType()),
    StructField("status", StringType()),
    StructField("created_at", TimestampType()),
    StructField("features", _STR_ARRAY),
    StructField("backup_ids", _LONG_ARRAY),
    StructField("snapshot_ids", _LONG_ARRAY),
    StructField("image", StructType([
        StructField("id", LongType()),
        StructField("name", StringType()),
        StructField("distribution", StringType()),
        StructField("slug", StringType()),
        StructField("public", BooleanType()),
        StructField("regions", _STR_ARRAY),
        StructField("created_at", TimestampType()),
        StructField("min_disk_size", LongType()),
        StructField("type", StringType()),
        StructField("size_gigabytes", StringType()),
        StructField("description", StringType()),
        StructField("tags", _STR_ARRAY),
        StructField("status", StringType()),
    ])),
    StructField("volume_ids", _STR_ARRAY),
    StructField("size", StructType([
        StructField("slug", StringType()),
        StructField("memory", LongType()),
        StructField("vcpus", LongType()),
        StructField("disk", LongType()),
        StructField("transfer", StringType()),
        StructField("price_monthly", StringType()),
        StructField("price_hourly", StringType()),
        StructField("regions", _STR_ARRAY),
        StructField("available", BooleanType()),
        StructField("description", StringType()),
    ])),
    StructField("size_slug", StringType()),
    StructField("networks", StructType([
        StructField("v4", ArrayType(_NETWORK_SCHEMA)),
        StructField("v6", ArrayType(_NETWORK_SCHEMA)),
    ])),
    StructField("region", REGION_SCHEMA),
    StructField("tags", _STR_ARRAY),
    StructField("vpc_uuid", StringType()),
])

VOLUMES_SCHEMA = StructType([
    StructField("id", StringType(), False),
    StructField("name", StringType()),
    StructField("description", StringType()),
    StructField("size_gigabytes", LongType()),
    StructField("created_at", TimestampType()),
    StructField("droplet_ids", _LONG_ARRAY),
    StructField("tags", _STR_ARRAY),
    StructField("filesystem_type", StringType()),
    StructField("filesystem_label", StringType()),
    StructField("region", REGION_SCHEMA),
])

DOMAINS_SCHEMA = StructType([
    StructField("name", StringType(), False),
    StructField("ttl", LongType()),
    StructField("zone_file", StringType()),
])

PROJECTS_SCHEMA = StructType([
    StructField("id", StringType(), False),
    StructField("owner_uuid", StringType()),
    StructField("owner_id", LongType()),
    StructField("name", StringType()),
    StructField("description", StringType()),
    StructField("purpose", StringType()),
    StructField("environment", StringType()),
    StructField("is_default", BooleanType()),
    StructField("created_at", TimestampType()),
    StructField("updated_at", TimestampType()),
])

INVOICES_SCHEMA = StructType([
    StructField("invoice_uuid", StringType(), False),
    StructField("invoice_id", StringType()),
    StructField("invoice_period", StringType()),
    StructField("amount", StringType()),
])

# table -> (endpoint path, response key, schema, primary keys)
TABLES = {
    "droplets": ("/v2/droplets", "droplets", DROPLETS_SCHEMA, ["id"]),
    "volumes": ("/v2/volumes", "volumes", VOLUMES_SCHEMA, ["id"]),
    "domains": ("/v2/domains", "domains", DOMAINS_SCHEMA, ["name"]),
    "projects": ("/v2/projects", "projects", PROJECTS_SCHEMA, ["id"]),
    "invoices": ("/v2/customers/my/invoices", "invoices", INVOICES_SCHEMA, ["invoice_uuid"]),
}
