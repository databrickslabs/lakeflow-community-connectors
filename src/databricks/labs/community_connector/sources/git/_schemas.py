"""Table schemas and metadata for the git connector."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

COMMITS_SCHEMA = StructType(
    [
        StructField("repo_url", StringType(), False),
        StructField("sha", StringType(), False),
        StructField("parents", ArrayType(StringType()), True),
        StructField("tree_sha", StringType(), True),
        StructField("author_name", StringType(), True),
        StructField("author_email", StringType(), True),
        StructField("author_at", TimestampType(), True),
        StructField("committer_name", StringType(), True),
        StructField("committer_email", StringType(), True),
        # NULL when git dates the commit outside years 1 to 9999.
        StructField("committer_at", TimestampType(), True),
        StructField("subject", StringType(), True),
        StructField("message", StringType(), True),
        StructField("is_merge", BooleanType(), True),
    ]
)

FILE_CHANGES_SCHEMA = StructType(
    [
        StructField("repo_url", StringType(), False),
        StructField("sha", StringType(), False),
        StructField("path", StringType(), False),
        StructField("old_path", StringType(), True),
        StructField("change_type", StringType(), True),
        StructField("additions", LongType(), True),
        StructField("deletions", LongType(), True),
        StructField("is_binary", BooleanType(), True),
        # NULL when git dates the commit outside years 1 to 9999.
        StructField("committer_at", TimestampType(), True),
    ]
)

REFS_SCHEMA = StructType(
    [
        StructField("repo_url", StringType(), False),
        StructField("ref_name", StringType(), False),
        StructField("ref_type", StringType(), True),
        StructField("target_sha", StringType(), True),
        StructField("peeled_sha", StringType(), True),
    ]
)

TAGS_SCHEMA = StructType(
    [
        StructField("repo_url", StringType(), False),
        StructField("tag_name", StringType(), False),
        StructField("is_annotated", BooleanType(), True),
        StructField("target_sha", StringType(), True),
        StructField("target_type", StringType(), True),
        StructField("peeled_sha", StringType(), True),
        StructField("tagger_name", StringType(), True),
        StructField("tagger_email", StringType(), True),
        StructField("tagger_at", TimestampType(), True),
        StructField("message", StringType(), True),
    ]
)

FILES_SCHEMA = StructType(
    [
        StructField("repo_url", StringType(), False),
        StructField("ref", StringType(), False),
        StructField("commit_sha", StringType(), True),
        StructField("path", StringType(), False),
        StructField("mode", StringType(), True),
        StructField("object_type", StringType(), True),
        StructField("blob_sha", StringType(), True),
        StructField("size", LongType(), True),
        # Content columns are null unless the table option include_content is true.
        StructField("content", StringType(), True),
        StructField("content_sha256", StringType(), True),
        StructField("is_binary", BooleanType(), True),
        StructField("content_is_lossy", BooleanType(), True),
        StructField("content_skipped_reason", StringType(), True),
    ]
)

TABLE_SCHEMAS = {
    "commits": COMMITS_SCHEMA,
    "file_changes": FILE_CHANGES_SCHEMA,
    "refs": REFS_SCHEMA,
    "tags": TAGS_SCHEMA,
    "files": FILES_SCHEMA,
}

_HISTORY_METADATA = {
    "cursor_field": "committer_at",
    "ingestion_type": "cdc",
}

TABLE_METADATA = {
    "commits": {"primary_keys": ["repo_url", "sha"], **_HISTORY_METADATA},
    "file_changes": {"primary_keys": ["repo_url", "sha", "path"], **_HISTORY_METADATA},
    "refs": {"primary_keys": ["repo_url", "ref_name"], "ingestion_type": "snapshot"},
    "tags": {"primary_keys": ["repo_url", "tag_name"], "ingestion_type": "snapshot"},
    "files": {"primary_keys": ["repo_url", "ref", "path"], "ingestion_type": "snapshot"},
}
