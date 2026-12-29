"""Static schemas and table metadata for the Apple Search Ads connector."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

MONEY = StructType(
    [
        StructField("amount", StringType(), True),
        StructField("currency", StringType(), True),
    ]
)


def _s(name):
    return StructField(name, StringType(), True)


def _l(name):
    return StructField(name, LongType(), True)


def _b(name):
    return StructField(name, BooleanType(), True)


def _d(name):
    return StructField(name, DoubleType(), True)


def _money(name):
    return StructField(name, MONEY, True)


def _strs(name):
    return StructField(name, ArrayType(StringType(), True), True)


def _dimension(element=StringType()):
    return StructField(
        "",
        StructType(
            [
                StructField("included", ArrayType(element, True), True),
                StructField("excluded", ArrayType(element, True), True),
            ]
        ),
        True,
    )


def _dim(name, element=StringType()):
    return StructField(name, _dimension(element).dataType, True)


_AGE = StructType([_l("minAge"), _l("maxAge")])

TARGETING_DIMENSIONS = StructType(
    [
        _dim("adminArea"),
        _dim("age", _AGE),
        _dim("appCategories", LongType()),
        _dim("appDownloaders"),
        _dim("country"),
        _dim("daypart"),
        _dim("deviceClass"),
        _dim("gender"),
        _dim("locality"),
    ]
)

CAMPAIGNS_SCHEMA = StructType(
    [
        _l("id"),
        _l("orgId"),
        _s("name"),
        _l("adamId"),
        _s("adChannelType"),
        _s("billingEvent"),
        _s("biddingStrategy"),
        _money("targetCpa"),
        _money("budgetAmount"),
        _money("dailyBudgetAmount"),
        StructField("budgetOrders", ArrayType(LongType(), True), True),
        _strs("countriesOrRegions"),
        # Open-ended map (country -> reasons); kept as a JSON string.
        _s("countryOrRegionServingStateReasons"),
        _s("creationTime"),
        _s("modificationTime"),
        _s("startTime"),
        _s("endTime"),
        _b("deleted"),
        _s("displayStatus"),
        _s("servingStatus"),
        _strs("servingStateReasons"),
        _s("status"),
        _s("paymentModel"),
        StructField(
            "locInvoiceDetails",
            StructType(
                [
                    _s("billingContactEmail"),
                    _s("buyerEmail"),
                    _s("buyerName"),
                    _s("clientName"),
                    _s("orderNumber"),
                ]
            ),
            True,
        ),
        _s("sapinLawResponse"),
        _strs("supplySources"),
    ]
)

AD_GROUPS_SCHEMA = StructType(
    [
        _l("id"),
        _l("campaignId"),
        _l("orgId"),
        _s("name"),
        _b("automatedKeywordsOptIn"),
        _b("automatedKeywordsRequired"),
        _s("biddingStrategy"),
        _money("cpaGoal"),
        _money("defaultBidAmount"),
        _s("pricingModel"),
        _s("paymentModel"),
        _s("creationTime"),
        _s("modificationTime"),
        _s("startTime"),
        _s("endTime"),
        _b("deleted"),
        _s("displayStatus"),
        _s("servingStatus"),
        _strs("servingStateReasons"),
        _s("status"),
        StructField("targetingDimensions", TARGETING_DIMENSIONS, True),
    ]
)

KEYWORDS_SCHEMA = StructType(
    [
        _l("id"),
        _l("adGroupId"),
        _l("campaignId"),
        _s("text"),
        _s("matchType"),
        _money("bidAmount"),
        _s("status"),
        _s("creationTime"),
        _s("modificationTime"),
        _b("deleted"),
    ]
)

ADS_SCHEMA = StructType(
    [
        _l("id"),
        _l("orgId"),
        _l("campaignId"),
        _l("adGroupId"),
        _l("creativeId"),
        _s("name"),
        _s("creativeType"),
        _s("status"),
        _s("servingStatus"),
        _strs("servingStateReasons"),
        _b("deleted"),
        _s("creationTime"),
        _s("modificationTime"),
    ]
)

# --- report metrics (one element of ``granularity[]``) ---------------------

_BASE_METRICS = [
    _l("impressions"),
    _l("taps"),
    _d("ttr"),
    _money("localSpend"),
    _money("avgCPT"),
    _l("tapInstalls"),
    _l("tapNewDownloads"),
    _l("tapRedownloads"),
    _money("tapInstallCPI"),
    _d("tapInstallRate"),
    _l("latOnInstalls"),
    _l("latOffInstalls"),
]

_EXTENDED_METRICS = [
    _l("totalInstalls"),
    _l("totalNewDownloads"),
    _l("totalRedownloads"),
    _money("totalAvgCPI"),
    _d("totalInstallRate"),
    _l("viewInstalls"),
    _l("viewNewDownloads"),
    _l("viewRedownloads"),
    _l("tapPreOrdersPlaced"),
    _l("viewPreOrdersPlaced"),
    _l("totalPreOrdersPlaced"),
]

CAMPAIGN_METRIC_FIELDS = [f.name for f in _BASE_METRICS] + ["avgCPM"] + [
    f.name for f in _EXTENDED_METRICS
]
KEYWORD_METRIC_FIELDS = [f.name for f in _BASE_METRICS]

CAMPAIGN_REPORT_METADATA = StructType(
    [
        _s("adChannelType"),
        StructField("app", StructType([_l("adamId"), _s("appName")]), True),
        _s("billingEvent"),
        _s("biddingStrategy"),
        _money("targetCpa"),
        _l("campaignId"),
        _s("campaignName"),
        _s("campaignStatus"),
        _strs("countriesOrRegions"),
        _s("countryOrRegion"),
        # Open-ended map; kept as a JSON string.
        _s("countryOrRegionServingStateReasons"),
        _money("dailyBudget"),
        _money("totalBudget"),
        _b("deleted"),
        _s("displayStatus"),
        _s("modificationTime"),
        _l("orgId"),
        _strs("servingStateReasons"),
        _s("servingStatus"),
        _strs("supplySources"),
    ]
)

CAMPAIGN_REPORT_DAILY_SCHEMA = StructType(
    [
        _l("campaignId"),
        _s("countryOrRegion"),
        _s("date"),
        StructField("metadata", CAMPAIGN_REPORT_METADATA, True),
    ]
    + _BASE_METRICS
    + [_money("avgCPM")]
    + _EXTENDED_METRICS
)

KEYWORD_REPORT_METADATA = StructType(
    [
        _l("keywordId"),
        _s("keyword"),
        _s("keywordStatus"),
        _s("keywordDisplayStatus"),
        _s("matchType"),
        _money("bidAmount"),
        _l("adGroupId"),
        _s("adGroupName"),
        _b("adGroupDeleted"),
        _b("deleted"),
        _s("countryOrRegion"),
        _s("modificationTime"),
        _l("campaignId"),
        _l("orgId"),
    ]
)

KEYWORD_REPORT_DAILY_SCHEMA = StructType(
    [
        _l("keywordId"),
        _l("campaignId"),
        _s("countryOrRegion"),
        _s("date"),
        StructField("metadata", KEYWORD_REPORT_METADATA, True),
    ]
    + _BASE_METRICS
    + [
        StructField(
            "insights",
            StructType(
                [
                    StructField(
                        "bidRecommendation",
                        StructType(
                            [
                                _money("bidMin"),
                                _money("bidMax"),
                                _money("suggestedBidAmount"),
                            ]
                        ),
                        True,
                    )
                ]
            ),
            True,
        )
    ]
)

TABLE_SCHEMAS = {
    "campaigns": CAMPAIGNS_SCHEMA,
    "ad_groups": AD_GROUPS_SCHEMA,
    "keywords": KEYWORDS_SCHEMA,
    "ads": ADS_SCHEMA,
    "campaign_report_daily": CAMPAIGN_REPORT_DAILY_SCHEMA,
    "keyword_report_daily": KEYWORD_REPORT_DAILY_SCHEMA,
}

TABLE_METADATA = {
    "campaigns": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "ad_groups": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "keywords": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "ads": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "campaign_report_daily": {
        "primary_keys": ["campaignId", "date", "countryOrRegion"],
        "cursor_field": "date",
        "ingestion_type": "cdc",
    },
    "keyword_report_daily": {
        "primary_keys": ["keywordId", "date", "countryOrRegion"],
        "cursor_field": "date",
        "ingestion_type": "cdc",
    },
}

RETRIABLE_STATUS_CODES = {429, 500, 502, 503, 504}
MAX_RETRIES = 6
INITIAL_BACKOFF = 2.0
MAX_BACKOFF = 16.0
