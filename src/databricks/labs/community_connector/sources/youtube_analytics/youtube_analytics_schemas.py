"""Schemas, metadata and constants for the YouTube Analytics connector."""

from pyspark.sql.types import (
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

TOKEN_URL = "https://oauth2.googleapis.com/token"
ANALYTICS_URL = "https://youtubeanalytics.googleapis.com/v2/reports"
DATA_API_URL = "https://www.googleapis.com/youtube/v3"

REQUEST_TIMEOUT = 60
MAX_RETRIES = 5
INITIAL_BACKOFF = 1.0
MAX_BACKOFF = 60.0
RETRIABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
RATE_LIMIT_REASONS = frozenset({"rateLimitExceeded", "userRateLimitExceeded"})
ERROR_BODY_LIMIT = 300

# Analytics API page size and filter limit (official docs: <= 500 video IDs).
ANALYTICS_PAGE_SIZE = 200
MAX_VIDEO_IDS_PER_QUERY = 500
DATA_API_PAGE_SIZE = 50

DEFAULT_START_DAYS_BACK = 90
DEFAULT_LOOKBACK_DAYS = 3
DEFAULT_WINDOW_DAYS = 90

# (metric name, Spark type) in the order they are requested from the API.
_LONG = LongType()
_DOUBLE = DoubleType()
METRICS = [
    ("views", _LONG),
    ("engagedViews", _LONG),
    ("redViews", _LONG),
    ("estimatedMinutesWatched", _DOUBLE),
    ("estimatedRedMinutesWatched", _DOUBLE),
    ("averageViewDuration", _DOUBLE),
    ("averageViewPercentage", _DOUBLE),
    ("comments", _LONG),
    ("likes", _LONG),
    ("dislikes", _LONG),
    ("shares", _LONG),
    ("subscribersGained", _LONG),
    ("subscribersLost", _LONG),
    ("videosAddedToPlaylists", _LONG),
    ("videosRemovedFromPlaylists", _LONG),
    ("cardImpressions", _LONG),
    ("cardClicks", _LONG),
    ("cardClickRate", _DOUBLE),
    ("cardTeaserImpressions", _LONG),
    ("cardTeaserClicks", _LONG),
    ("cardTeaserClickRate", _DOUBLE),
]
METRIC_NAMES = [name for name, _ in METRICS]

_METRIC_FIELDS = [StructField(name, dtype, True) for name, dtype in METRICS]

TABLE_SCHEMAS = {
    "channel_daily_metrics": StructType(
        [
            StructField("channel_id", StringType(), False),
            StructField("day", DateType(), False),
        ]
        + _METRIC_FIELDS
    ),
    "video_daily_metrics": StructType(
        [
            StructField("channel_id", StringType(), False),
            StructField("video", StringType(), False),
            StructField("day", DateType(), False),
        ]
        + _METRIC_FIELDS
    ),
}

TABLE_METADATA = {
    "channel_daily_metrics": {
        "primary_keys": ["channel_id", "day"],
        "cursor_field": "day",
        "ingestion_type": "cdc",
    },
    "video_daily_metrics": {
        "primary_keys": ["channel_id", "video", "day"],
        "cursor_field": "day",
        "ingestion_type": "cdc",
    },
}

# Analytics ``dimensions`` parameter per table.
TABLE_DIMENSIONS = {
    "channel_daily_metrics": "day",
    "video_daily_metrics": "video,day",
}
