"""Static schemas and table metadata for the Snapchat Ads connector."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


def _fields(spec: str, field_type) -> list[StructField]:
    return [StructField(name, field_type, True) for name in spec.split()]


_STR = StringType()
_TS = TimestampType()
_STR_ARRAY = ArrayType(StringType())

TABLE_SCHEMAS: dict[str, StructType] = {
    "organizations": StructType(
        _fields(
            "id name address_line_1 locality administrative_district_level_1 country "
            "postal_code type state contact_name contact_email contact_phone "
            "accepted_term_version my_display_name my_member_id my_invited_email "
            "configuration_settings",
            _STR,
        )
        + _fields("created_at updated_at", _TS)
        + [StructField("roles", _STR_ARRAY, True)]
    ),
    "ad_accounts": StructType(
        _fields(
            "id name type status organization_id currency timezone advertiser "
            "advertiser_organization_id billing_type billing_center_id regulations",
            _STR,
        )
        + _fields("created_at updated_at", _TS)
        + _fields("agency_representing_client client_paying_invoices test", BooleanType())
        + [
            StructField("funding_source_ids", _STR_ARRAY, True),
            StructField("roles", _STR_ARRAY, True),
        ]
    ),
    "campaigns": StructType(
        _fields("id name ad_account_id status objective buy_model measurement_spec "
                "regulations creation_state", _STR)
        + _fields("created_at updated_at start_time end_time", _TS)
        + _fields("daily_budget_micro lifetime_spend_cap_micro", LongType())
        + [StructField("delivery_status", _STR_ARRAY, True)]
    ),
    "ad_squads": StructType(
        _fields("id name status campaign_id type placement_v2 billing_event bid_strategy "
                "optimization_goal pacing_type targeting child_ad_type forced_view_setting "
                "conversion_window pixel_id event_sources", _STR)
        + _fields("created_at updated_at start_time end_time", _TS)
        + _fields("bid_micro daily_budget_micro lifetime_budget_micro", LongType())
        + _fields("auto_bid target_bid", BooleanType())
        + [StructField("delivery_status", _STR_ARRAY, True)]
    ),
    "ads": StructType(
        _fields("id name ad_squad_id creative_id status type review_status render_type "
                "paying_advertiser_name", _STR)
        + _fields("created_at updated_at", _TS)
        + [
            StructField("review_status_reasons", _STR_ARRAY, True),
            StructField("delivery_status", _STR_ARRAY, True),
        ]
    ),
    "creatives": StructType(
        _fields("id name ad_account_id type packaging_status review_status "
                "review_status_details headline brand_name call_to_action top_snap_media_id "
                "top_snap_crop_position ad_product forced_view_eligibility profile_properties "
                "web_view_properties deep_link_properties app_install_properties "
                "longform_video_properties collection_properties dynamic_render_properties "
                "preview_properties reminder_properties", _STR)
        + _fields("created_at updated_at", _TS)
        + [StructField("shareable", BooleanType(), True)]
    ),
}

# Nested objects stored as JSON strings (variable shape), per table.
JSON_STRING_FIELDS: dict[str, tuple[str, ...]] = {
    "organizations": ("configuration_settings",),
    "ad_accounts": ("regulations",),
    "campaigns": ("measurement_spec", "regulations"),
    "ad_squads": ("placement_v2", "targeting", "event_sources"),
    "creatives": (
        "review_status_details", "profile_properties", "web_view_properties",
        "deep_link_properties", "app_install_properties", "longform_video_properties",
        "collection_properties", "dynamic_render_properties", "preview_properties",
        "reminder_properties",
    ),
}

COUNT_METRICS = (
    "impressions swipes spend video_views view_completion quartile_1 quartile_2 quartile_3 "
    "uniques screen_time_millis shares saves story_opens story_completes total_installs "
    "conversion_purchases conversion_purchases_value conversion_add_cart conversion_sign_ups "
    "conversion_page_views"
).split()
STATS_METRICS = COUNT_METRICS + ["frequency"]

_STATS_SCHEMA = StructType(
    _fields("id type granularity ad_account_id", _STR)
    + _fields("start_time end_time finalized_data_end_time conversion_data_processed_end_time",
              _TS)
    + _fields(" ".join(COUNT_METRICS), LongType())
    + [StructField("frequency", DoubleType(), True)]
)
TABLE_SCHEMAS["campaign_stats_daily"] = _STATS_SCHEMA
TABLE_SCHEMAS["ad_stats_daily"] = _STATS_SCHEMA

# Entity tables: table -> (list collection segment, singular object key).
# Stats tables: table -> (source entity collection, stats path segment).
SNAPSHOT_TABLES = ("organizations", "ad_accounts")
ENTITY_TABLES = {
    "campaigns": ("campaigns", "campaign"),
    "ad_squads": ("adsquads", "adsquad"),
    "ads": ("ads", "ad"),
    "creatives": ("creatives", "creative"),
}
STATS_TABLES = {
    "campaign_stats_daily": ("campaigns", "campaigns"),
    "ad_stats_daily": ("ads", "ads"),
}

TABLE_METADATA: dict[str, dict] = {
    "organizations": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "ad_accounts": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "campaigns": {"primary_keys": ["id"], "cursor_field": "updated_at", "ingestion_type": "cdc"},
    "ad_squads": {"primary_keys": ["id"], "cursor_field": "updated_at", "ingestion_type": "cdc"},
    "ads": {"primary_keys": ["id"], "cursor_field": "updated_at", "ingestion_type": "cdc"},
    "creatives": {"primary_keys": ["id"], "cursor_field": "updated_at", "ingestion_type": "cdc"},
    "campaign_stats_daily": {
        "primary_keys": ["id", "start_time"], "cursor_field": "start_time",
        "ingestion_type": "cdc",
    },
    "ad_stats_daily": {
        "primary_keys": ["id", "start_time"], "cursor_field": "start_time",
        "ingestion_type": "cdc",
    },
}
