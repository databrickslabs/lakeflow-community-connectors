"""Spark schemas for the sitemap connector's tables."""

from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

IMAGE_TYPE = StructType([
    StructField("loc", StringType(), True),
    StructField("caption", StringType(), True),
    StructField("title", StringType(), True),
])

NEWS_TYPE = StructType([
    StructField("publication_name", StringType(), True),
    StructField("publication_language", StringType(), True),
    StructField("title", StringType(), True),
    StructField("publication_date", TimestampType(), True),
])

VIDEO_TYPE = StructType([
    StructField("thumbnail_loc", StringType(), True),
    StructField("title", StringType(), True),
    StructField("description", StringType(), True),
    StructField("content_loc", StringType(), True),
    StructField("player_loc", StringType(), True),
    StructField("duration", LongType(), True),
    StructField("publication_date", TimestampType(), True),
])

ALTERNATE_TYPE = StructType([
    StructField("href", StringType(), True),
    StructField("hreflang", StringType(), True),
])

URLS_SCHEMA = StructType([
    StructField("sitemap_root", StringType(), False),
    StructField("url", StringType(), False),
    StructField("loc", StringType(), True),
    StructField("lastmod", TimestampType(), True),
    StructField("changefreq", StringType(), True),
    StructField("priority", DoubleType(), True),
    StructField("source_sitemap", StringType(), True),
    StructField("images", ArrayType(IMAGE_TYPE, True), True),
    StructField("news", NEWS_TYPE, True),
    StructField("videos", ArrayType(VIDEO_TYPE, True), True),
    StructField("alternates", ArrayType(ALTERNATE_TYPE, True), True),
])

PAGES_SCHEMA = StructType([
    StructField("sitemap_root", StringType(), False),
    StructField("url", StringType(), False),
    StructField("final_url", StringType(), True),
    StructField("http_status", LongType(), True),
    StructField("content_type", StringType(), True),
    StructField("title", StringType(), True),
    StructField("meta_description", StringType(), True),
    StructField("canonical_url", StringType(), True),
    StructField("lang", StringType(), True),
    StructField("headings", ArrayType(StringType(), True), True),
    StructField("text", StringType(), True),
    StructField("links", ArrayType(StringType(), True), True),
    StructField("content_sha256", StringType(), True),
    StructField("content_length", LongType(), True),
    StructField("last_modified", TimestampType(), True),
    StructField("etag", StringType(), True),
    StructField("fetched_at", TimestampType(), True),
    StructField("sitemap_lastmod", TimestampType(), True),
    StructField("skipped_reason", StringType(), True),
])
