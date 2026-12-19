"""Spark schemas, metadata and field layout for the Google Ad Manager connector."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


def _f(name: str, data_type) -> StructField:
    return StructField(name, data_type, True)


_STR = StringType()
_BOOL = BooleanType()
_LONG = LongType()
_TS = TimestampType()
_STR_ARRAY = ArrayType(StringType())

_MONEY = StructType(
    [_f("currencyCode", _STR), _f("units", _LONG), _f("nanos", _LONG)]
)

NETWORKS_SCHEMA = StructType(
    [
        _f("name", _STR),
        _f("displayName", _STR),
        _f("networkCode", _STR),
        _f("propertyCode", _STR),
        _f("timeZone", _STR),
        _f("currencyCode", _STR),
        _f("secondaryCurrencyCodes", _STR_ARRAY),
        _f("effectiveRootAdUnit", _STR),
        _f("testNetwork", _BOOL),
        _f("networkId", _LONG),
    ]
)

ORDERS_SCHEMA = StructType(
    [
        _f("name", _STR),
        _f("displayName", _STR),
        _f("programmatic", _BOOL),
        _f("trafficker", _STR),
        _f("salesperson", _STR),
        _f("advertiser", _STR),
        _f("agency", _STR),
        _f("creator", _STR),
        _f("currencyCode", _STR),
        _f("startTime", _TS),
        _f("endTime", _TS),
        _f("endTimeUnlimited", _BOOL),
        _f("externalOrderId", _LONG),
        _f("archived", _BOOL),
        _f("lastModifiedByApp", _STR),
        _f("updateTime", _TS),
        _f("notes", _STR),
        _f("poNumber", _STR),
        _f("status", _STR),
        _f("impressionsDelivered", _LONG),
        _f("totalClicksDelivered", _LONG),
        _f("totalViewableImpressionsDelivered", _LONG),
        _f("advertiserContacts", _STR_ARRAY),
        _f("agencyContacts", _STR_ARRAY),
        _f("appliedTeams", _STR_ARRAY),
        _f("effectiveTeams", _STR_ARRAY),
        _f("secondarySalespeople", _STR_ARRAY),
        _f("secondaryTraffickers", _STR_ARRAY),
        _f("appliedLabels", _STR),
        _f("effectiveAppliedLabels", _STR),
        _f("customFieldValues", _STR),
    ]
)

LINE_ITEMS_SCHEMA = StructType(
    [
        _f("name", _STR),
        _f("order", _STR),
        _f("displayName", _STR),
        _f("externalLineItemId", _STR),
        _f("orderDisplayName", _STR),
        _f("startTime", _TS),
        _f("targetEndTime", _TS),
        _f("endTime", _TS),
        _f("autoExtensionDays", _LONG),
        _f("endTimeUnlimited", _BOOL),
        _f("creativeRotationType", _STR),
        _f("deliveryRateType", _STR),
        _f("deliveryForecastSource", _STR),
        _f("roadblockingType", _STR),
        _f("skippableAdType", _STR),
        _f("lineItemType", _STR),
        _f("priority", _LONG),
        _f("costType", _STR),
        _f("contractedUnitsBought", _LONG),
        _f("environmentType", _STR),
        _f("companionDeliveryOption", _STR),
        _f("status", _STR),
        _f("reservationStatus", _STR),
        _f("archived", _BOOL),
        _f("webPropertyCode", _STR),
        _f("sameAdvertiserExceptionEnabled", _BOOL),
        _f("updateSource", _STR),
        _f("notes", _STR),
        _f("competitiveConstraintScope", _STR),
        _f("updateTime", _TS),
        _f("createTime", _TS),
        _f("missingCreatives", _BOOL),
        _f("youtubeKidsRestricted", _BOOL),
        _f("maxVideoCreativeDuration", _STR),
        _f("childContentEligibility", _STR),
        _f("customVastExtension", _STR),
        _f("sponsorshipExclusivityEnabled", _BOOL),
        _f("repeatedCreativeServingEnabled", _BOOL),
        _f("allocationDeliveryProfile", _STR),
        _f("viewabilityProviderCompanies", _STR_ARRAY),
        _f("allowedFormats", _STR_ARRAY),
        _f("rate", _MONEY),
        _f("valueCpm", _MONEY),
        _f("budget", _MONEY),
        _f(
            "discount",
            StructType([_f("discountType", _STR), _f("discount", DoubleType())]),
        ),
        _f(
            "stats",
            StructType(
                [
                    _f("deliveryData", ArrayType(_LONG)),
                    _f("impressionsDelivered", _LONG),
                    _f("clicksDelivered", _LONG),
                    _f("videoCompletionsDelivered", _LONG),
                    _f("videoStartsDelivered", _LONG),
                    _f("viewableImpressionsDelivered", _LONG),
                ]
            ),
        ),
        _f("dealInfo", StructType([_f("externalDealId", _LONG)])),
        _f("frequencyCaps", _STR),
        _f("creativePlaceholders", _STR),
        _f("appliedLabels", _STR),
        _f("effectiveAppliedLabels", _STR),
        _f("customFieldValues", _STR),
        _f("secondaryGoals", _STR),
        _f("creativeTargetings", _STR),
        _f("customPacingCurve", _STR),
        _f("deliveryIndicator", _STR),
        _f("thirdPartyMeasurementSettings", _STR),
        _f("goal", _STR),
        _f("grpSettings", _STR),
        _f("targeting", _STR),
    ]
)

AD_UNITS_SCHEMA = StructType(
    [
        _f("name", _STR),
        _f("parentAdUnit", _STR),
        _f("displayName", _STR),
        _f("adUnitCode", _STR),
        _f("status", _STR),
        _f("appliedTargetWindow", _STR),
        _f("effectiveTargetWindow", _STR),
        _f("description", _STR),
        _f("explicitlyTargeted", _BOOL),
        _f("hasChildren", _BOOL),
        _f("updateTime", _TS),
        _f("externalSetTopBoxChannelId", _STR),
        _f("refreshDelay", _STR),
        _f("smartSizeMode", _STR),
        _f("appliedAdsenseEnabled", _BOOL),
        _f("effectiveAdsenseEnabled", _BOOL),
        _f("refreshRateType", _STR),
        _f("ctvApplication", _STR),
        _f("appliedTeams", _STR_ARRAY),
        _f("teams", _STR_ARRAY),
        _f("parentPath", _STR),
        _f("adUnitSizes", _STR),
        _f("appliedLabels", _STR),
        _f("effectiveAppliedLabels", _STR),
        _f("appliedLabelFrequencyCaps", _STR),
        _f("effectiveLabelFrequencyCaps", _STR),
    ]
)

PLACEMENTS_SCHEMA = StructType(
    [
        _f("name", _STR),
        _f("displayName", _STR),
        _f("description", _STR),
        _f("placementCode", _STR),
        _f("status", _STR),
        _f("updateTime", _TS),
        _f("targetedAdUnits", _STR_ARRAY),
    ]
)

COMPANIES_SCHEMA = StructType(
    [
        _f("name", _STR),
        _f("displayName", _STR),
        _f("type", _STR),
        _f("address", _STR),
        _f("email", _STR),
        _f("fax", _STR),
        _f("phone", _STR),
        _f("externalId", _STR),
        _f("comment", _STR),
        _f("creditStatus", _STR),
        _f("primaryContact", _STR),
        _f("thirdPartyCompanyId", _LONG),
        _f("updateTime", _TS),
        _f("appliedTeams", _STR_ARRAY),
        _f("appliedLabels", _STR),
    ]
)

DELIVERY_REPORT_DAILY_SCHEMA = StructType(
    [
        _f("date", DateType()),
        _f("order_id", _STR),
        _f("order_name", _STR),
        _f("line_item_id", _STR),
        _f("line_item_name", _STR),
        _f("ad_server_impressions", _LONG),
        _f("ad_server_clicks", _LONG),
        _f("ad_server_ctr", DoubleType()),
        _f("ad_server_active_view_viewable_impressions", _LONG),
        _f("ad_server_revenue", _LONG),
    ]
)

TABLE_SCHEMAS = {
    "networks": NETWORKS_SCHEMA,
    "orders": ORDERS_SCHEMA,
    "line_items": LINE_ITEMS_SCHEMA,
    "ad_units": AD_UNITS_SCHEMA,
    "placements": PLACEMENTS_SCHEMA,
    "companies": COMPANIES_SCHEMA,
    "delivery_report_daily": DELIVERY_REPORT_DAILY_SCHEMA,
}

# Nested API objects whose shape is not fully documented; stored as JSON text.
JSON_FIELDS = {
    "orders": ("appliedLabels", "effectiveAppliedLabels", "customFieldValues"),
    "line_items": (
        "frequencyCaps",
        "creativePlaceholders",
        "appliedLabels",
        "effectiveAppliedLabels",
        "customFieldValues",
        "secondaryGoals",
        "creativeTargetings",
        "customPacingCurve",
        "deliveryIndicator",
        "thirdPartyMeasurementSettings",
        "goal",
        "grpSettings",
        "targeting",
    ),
    "ad_units": (
        "parentPath",
        "adUnitSizes",
        "appliedLabels",
        "effectiveAppliedLabels",
        "appliedLabelFrequencyCaps",
        "effectiveLabelFrequencyCaps",
    ),
    "companies": ("appliedLabels",),
}

# Incremental (cdc) list tables: REST collection path segment and response key.
INCREMENTAL_COLLECTIONS = {
    "orders": "orders",
    "line_items": "lineItems",
    "ad_units": "adUnits",
    "placements": "placements",
    "companies": "companies",
}

TABLE_METADATA = {
    "networks": {"primary_keys": ["name"], "ingestion_type": "snapshot"},
    **{
        table: {
            "primary_keys": ["name"],
            "cursor_field": "updateTime",
            "ingestion_type": "cdc",
        }
        for table in INCREMENTAL_COLLECTIONS
    },
    "delivery_report_daily": {
        "primary_keys": ["date", "line_item_id"],
        "cursor_field": "date",
        "ingestion_type": "cdc",
    },
}

REPORT_DIMENSIONS = ["DATE", "ORDER_ID", "ORDER_NAME", "LINE_ITEM_ID", "LINE_ITEM_NAME"]
REPORT_METRICS = [
    "AD_SERVER_IMPRESSIONS",
    "AD_SERVER_CLICKS",
    "AD_SERVER_CTR",
    "AD_SERVER_ACTIVE_VIEW_VIEWABLE_IMPRESSIONS",
    "AD_SERVER_REVENUE",
]
# Output column for each requested dimension, then each metric, in request order.
REPORT_COLUMNS = [
    "date",
    "order_id",
    "order_name",
    "line_item_id",
    "line_item_name",
    "ad_server_impressions",
    "ad_server_clicks",
    "ad_server_ctr",
    "ad_server_active_view_viewable_impressions",
    "ad_server_revenue",
]
