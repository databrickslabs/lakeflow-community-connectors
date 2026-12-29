"""Spark schemas for the RSS connector tables."""

from pyspark.sql.types import (
    ArrayType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

LINK_STRUCT = StructType(
    [
        StructField("href", StringType(), True),
        StructField("rel", StringType(), True),
        StructField("type", StringType(), True),
        StructField("title", StringType(), True),
    ]
)

CONTENT_STRUCT = StructType(
    [
        StructField("type", StringType(), True),
        StructField("value", StringType(), True),
    ]
)

AUTHOR_STRUCT = StructType(
    [
        StructField("name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("uri", StringType(), True),
    ]
)

ENCLOSURE_STRUCT = StructType(
    [
        StructField("url", StringType(), True),
        StructField("type", StringType(), True),
        StructField("length", LongType(), True),
    ]
)

SOURCE_STRUCT = StructType(
    [
        StructField("title", StringType(), True),
        StructField("url", StringType(), True),
    ]
)

IMAGE_STRUCT = StructType(
    [
        StructField("url", StringType(), True),
        StructField("title", StringType(), True),
        StructField("link", StringType(), True),
    ]
)

# One row per feed entry. The primary key is (feed_key, item_id). feed_key hashes the
# full feed URL, so a feed configured several times with different destinations, or
# with different query values, keeps separate rows. feed_url is the redacted URL.
ITEMS_SCHEMA = StructType(
    [
        StructField("feed_key", StringType(), False),
        StructField("feed_url", StringType(), False),
        StructField("item_id", StringType(), False),
        StructField("raw_guid", StringType(), True),
        StructField("title", StringType(), True),
        StructField("link", StringType(), True),
        StructField("links", ArrayType(LINK_STRUCT, True), True),
        StructField("summary", StringType(), True),
        StructField("content", CONTENT_STRUCT, True),
        StructField("authors", ArrayType(AUTHOR_STRUCT, True), True),
        StructField("categories", ArrayType(StringType(), True), True),
        StructField("published_at", TimestampType(), True),
        StructField("updated_at", TimestampType(), True),
        StructField("comments_url", StringType(), True),
        StructField("enclosures", ArrayType(ENCLOSURE_STRUCT, True), True),
        StructField("source", SOURCE_STRUCT, True),
        StructField("fetched_at", TimestampType(), False),
    ]
)

# One row per feed URL. Snapshot table, keyed by feed_key.
FEEDS_SCHEMA = StructType(
    [
        StructField("feed_key", StringType(), False),
        StructField("feed_url", StringType(), False),
        StructField("title", StringType(), True),
        StructField("link", StringType(), True),
        StructField("description", StringType(), True),
        StructField("language", StringType(), True),
        StructField("updated_at", TimestampType(), True),
        StructField("generator", StringType(), True),
        StructField("image", IMAGE_STRUCT, True),
        StructField("ttl", LongType(), True),
        StructField("feed_format", StringType(), True),
        StructField("fetched_at", TimestampType(), False),
    ]
)
