"""Static schemas and metadata for the Amazon Ads connector."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)

S = StringType()
L = LongType()
D = DoubleType()


def _f(name, typ):
    return StructField(name, typ, True)


_EXTENDED_DATA = StructType(
    [
        _f("creationDateTime", S),
        _f("lastUpdateDateTime", S),
        _f("servingStatus", S),
        _f("servingStatusDetails", ArrayType(S)),
    ]
)

PROFILES_SCHEMA = StructType(
    [
        _f("profileId", L),
        _f("countryCode", S),
        _f("currencyCode", S),
        _f("dailyBudget", D),
        _f("timezone", S),
        _f(
            "accountInfo",
            StructType(
                [
                    _f("marketplaceStringId", S),
                    _f("id", S),
                    _f("type", S),
                    _f("name", S),
                    _f("subType", S),
                    _f("validPaymentMethod", BooleanType()),
                ]
            ),
        ),
    ]
)

SP_CAMPAIGNS_SCHEMA = StructType(
    [
        _f("profileId", L),
        _f("campaignId", S),
        _f("portfolioId", S),
        _f("name", S),
        _f("targetingType", S),
        _f("state", S),
        _f("startDate", S),
        _f("endDate", S),
        _f("budget", StructType([_f("budgetType", S), _f("budget", D)])),
        _f(
            "dynamicBidding",
            StructType(
                [
                    _f("strategy", S),
                    _f(
                        "placementBidding",
                        ArrayType(StructType([_f("placement", S), _f("percentage", L)])),
                    ),
                ]
            ),
        ),
        _f("tags", MapType(S, S)),
        _f("extendedData", _EXTENDED_DATA),
    ]
)

SP_AD_GROUPS_SCHEMA = StructType(
    [
        _f("profileId", L),
        _f("adGroupId", S),
        _f("campaignId", S),
        _f("name", S),
        _f("defaultBid", D),
        _f("state", S),
        _f("extendedData", _EXTENDED_DATA),
    ]
)

SP_KEYWORDS_SCHEMA = StructType(
    [
        _f("profileId", L),
        _f("keywordId", S),
        _f("campaignId", S),
        _f("adGroupId", S),
        _f("keywordText", S),
        _f("matchType", S),
        _f("bid", D),
        _f("state", S),
        _f("nativeLanguageKeyword", S),
        _f("nativeLanguageLocale", S),
        _f("extendedData", _EXTENDED_DATA),
    ]
)

REPORT_STRING_COLUMNS = [
    "date",
    "campaignName",
    "campaignId",
    "campaignStatus",
    "campaignApplicableBudgetRuleId",
    "campaignApplicableBudgetRuleName",
]
REPORT_DOUBLE_COLUMNS = [
    "campaignBudgetAmount",
    "campaignRuleBasedBudgetAmount",
    "cost",
    "sales1d",
    "sales7d",
    "sales14d",
    "sales30d",
    "attributedSalesSameSku1d",
    "attributedSalesSameSku7d",
    "attributedSalesSameSku14d",
    "attributedSalesSameSku30d",
]
REPORT_LONG_COLUMNS = (
    ["impressions", "clicks"]
    + [f"purchases{w}" for w in ("1d", "7d", "14d", "30d")]
    + [f"purchasesSameSku{w}" for w in ("1d", "7d", "14d", "30d")]
    + [f"unitsSoldClicks{w}" for w in ("1d", "7d", "14d", "30d")]
    + [f"unitsSoldSameSku{w}" for w in ("1d", "7d", "14d", "30d")]
)
REPORT_COLUMNS = REPORT_STRING_COLUMNS + REPORT_DOUBLE_COLUMNS + REPORT_LONG_COLUMNS

SP_CAMPAIGNS_REPORT_DAILY_SCHEMA = StructType(
    [_f("profileId", L)]
    + [_f(c, S) for c in REPORT_STRING_COLUMNS]
    + [_f(c, D) for c in REPORT_DOUBLE_COLUMNS]
    + [_f(c, L) for c in REPORT_LONG_COLUMNS]
)

TABLE_SCHEMAS = {
    "profiles": PROFILES_SCHEMA,
    "sp_campaigns": SP_CAMPAIGNS_SCHEMA,
    "sp_ad_groups": SP_AD_GROUPS_SCHEMA,
    "sp_keywords": SP_KEYWORDS_SCHEMA,
    "sp_campaigns_report_daily": SP_CAMPAIGNS_REPORT_DAILY_SCHEMA,
}

TABLE_METADATA = {
    "profiles": {"primary_keys": ["profileId"], "ingestion_type": "snapshot"},
    "sp_campaigns": {
        "primary_keys": ["profileId", "campaignId"],
        "ingestion_type": "snapshot",
    },
    "sp_ad_groups": {
        "primary_keys": ["profileId", "adGroupId"],
        "ingestion_type": "snapshot",
    },
    "sp_keywords": {
        "primary_keys": ["profileId", "keywordId"],
        "ingestion_type": "snapshot",
    },
    "sp_campaigns_report_daily": {
        "primary_keys": ["profileId", "date", "campaignId"],
        "cursor_field": "date",
        "ingestion_type": "cdc",
    },
}

# table -> (path, media type, response array key)
LIST_ENDPOINTS = {
    "sp_campaigns": (
        "/sp/campaigns/list",
        "application/vnd.spCampaign.v3+json",
        "campaigns",
    ),
    "sp_ad_groups": (
        "/sp/adGroups/list",
        "application/vnd.spAdGroup.v3+json",
        "adGroups",
    ),
    "sp_keywords": (
        "/sp/keywords/list",
        "application/vnd.spKeyword.v3+json",
        "keywords",
    ),
}

REGION_HOSTS = {
    "NA": "https://advertising-api.amazon.com",
    "EU": "https://advertising-api-eu.amazon.com",
    "FE": "https://advertising-api-fe.amazon.com",
}
