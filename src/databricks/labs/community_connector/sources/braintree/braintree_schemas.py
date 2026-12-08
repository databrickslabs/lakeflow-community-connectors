"""Schemas, metadata and GraphQL selections for the Braintree connector."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

STR = StringType()
LONG = LongType()
BOOL = BooleanType()
TS = TimestampType()
DATE = DateType()


def _struct(*fields) -> StructType:
    return StructType([StructField(name, dtype, True) for name, dtype in fields])


def _array(*fields) -> ArrayType:
    return ArrayType(_struct(*fields), True)


MONEY = _struct(("value", STR), ("currencyCode", STR))
CUSTOM_FIELDS = _array(("name", STR), ("value", STR))
ID_ONLY = _struct(("id", STR))
ID_LEGACY = _struct(("id", STR), ("legacyId", STR))
DESCRIPTOR = _struct(("name", STR), ("phone", STR), ("url", STR))
AUTH_RESPONSE = _struct(
    ("legacyCode", STR),
    ("message", STR),
    ("cvvResponse", STR),
    ("avsPostalCodeResponse", STR),
    ("avsStreetAddressResponse", STR),
    ("authorizationId", STR),
)
STATUS_HISTORY = ArrayType(
    _struct(("status", STR), ("timestamp", TS), ("amount", MONEY), ("source", STR)), True
)
# Union of the payment method snapshot variants, flattened with a discriminator.
PAYMENT_METHOD_SNAPSHOT = _struct(
    ("__typename", STR),
    (
        "creditCard",
        _struct(
            ("brandCode", STR),
            ("last4", STR),
            ("bin", STR),
            ("expirationMonth", STR),
            ("expirationYear", STR),
            ("cardholderName", STR),
        ),
    ),
    ("networkTransactionId", STR),
    ("accountType", STR),
    ("authorizationId", STR),
    ("captureId", STR),
    ("paymentId", STR),
    ("payerStatus", STR),
    ("description", STR),
    ("achType", STR),
    ("requestedAchType", STR),
    ("origin", STR),
    ("type", STR),
    ("displayName", STR),
)

TRANSACTIONS_SCHEMA = _struct(
    ("id", STR),
    ("legacyId", STR),
    ("createdAt", TS),
    ("status", STR),
    ("amount", MONEY),
    ("orderId", STR),
    ("purchaseOrderNumber", STR),
    ("merchantId", STR),
    ("merchantAccountId", STR),
    ("merchantName", STR),
    ("channel", STR),
    ("source", STR),
    ("customFields", CUSTOM_FIELDS),
    ("paymentMethodSnapshot", PAYMENT_METHOD_SNAPSHOT),
    ("paymentMethod", ID_LEGACY),
    ("processorAuthorizationResponse", AUTH_RESPONSE),
    (
        "processorSettlementResponse",
        _struct(
            ("legacyCode", STR),
            ("message", STR),
            ("achReturnCode", STR),
            ("achRejectReason", STR),
        ),
    ),
    (
        "riskData",
        _struct(
            ("id", STR),
            ("decision", STR),
            ("decisionReasons", ArrayType(STR, True)),
            ("deviceDataCaptured", BOOL),
            ("fraudServiceProvider", STR),
            ("liabilityShift", STR),
            ("score", STR),
        ),
    ),
    ("descriptor", DESCRIPTOR),
    ("statusHistory", STATUS_HISTORY),
    ("customer", ID_ONLY),
    ("discountAmount", STR),
    ("surchargeAmount", STR),
    ("refunds", ArrayType(ID_ONLY, True)),
    ("disputes", ArrayType(ID_ONLY, True)),
    ("retried", BOOL),
    ("paymentInitiatedAt", TS),
    ("processingMode", STR),
    ("partiallyAuthorized", BOOL),
)

REFUNDS_SCHEMA = _struct(
    ("id", STR),
    ("legacyId", STR),
    ("createdAt", TS),
    ("amount", MONEY),
    ("orderId", STR),
    ("status", STR),
    ("processorAuthorizationResponse", AUTH_RESPONSE),
    ("statusHistory", STATUS_HISTORY),
    (
        "details",
        _struct(
            ("__typename", STR),
            ("refundId", STR),
            ("description", STR),
            ("reason", STR),
            ("paymentId", STR),
        ),
    ),
    ("merchantAccountId", STR),
    ("merchantId", STR),
    ("source", STR),
    ("refundedTransaction", ID_LEGACY),
    ("paymentMethodSnapshot", PAYMENT_METHOD_SNAPSHOT),
    ("paymentMethod", ID_LEGACY),
    ("customer", ID_ONLY),
    ("customFields", CUSTOM_FIELDS),
    ("descriptor", DESCRIPTOR),
    ("paymentInitiatedAt", TS),
)

DISPUTES_SCHEMA = _struct(
    ("id", STR),
    ("legacyId", STR),
    ("amountDisputed", MONEY),
    ("amountWon", MONEY),
    ("caseNumber", STR),
    ("createdAt", TS),
    ("receivedDate", DATE),
    ("referenceNumber", STR),
    ("responseDeadline", TS),
    ("replyByDate", DATE),
    ("type", STR),
    ("status", STR),
    (
        "statusHistory",
        _array(
            ("disbursementDate", DATE),
            ("status", STR),
            ("timestamp", TS),
            ("effectiveDate", DATE),
        ),
    ),
    ("originalDispute", ID_ONLY),
    (
        "processorResponse",
        _struct(
            ("processorComments", STR),
            ("reason", STR),
            ("reasonCode", STR),
            ("reasonDescription", STR),
            ("receivedDate", DATE),
            ("referenceNumber", STR),
        ),
    ),
    ("transaction", ID_LEGACY),
    ("protectionLevel", STR),
    ("preDisputeProgram", STR),
    ("remainingFileEvidenceStorage", LONG),
)

CUSTOMERS_SCHEMA = _struct(
    ("id", STR),
    ("legacyId", STR),
    ("company", STR),
    ("createdAt", TS),
    ("customFields", CUSTOM_FIELDS),
    ("defaultPaymentMethod", ID_ONLY),
    ("email", STR),
    ("firstName", STR),
    ("lastName", STR),
    ("phoneNumber", STR),
    ("fax", STR),
    ("website", STR),
)

PAYMENT_METHODS_SCHEMA = _struct(
    ("id", STR),
    ("legacyId", STR),
    ("customer_id", STR),
    ("usage", STR),
    ("createdAt", TS),
    (
        "details",
        _struct(
            ("__typename", STR),
            ("brandCode", STR),
            ("last4", STR),
            ("bin", STR),
            ("expirationMonth", STR),
            ("expirationYear", STR),
            ("cardholderName", STR),
            ("uniqueNumberIdentifier", STR),
            ("billingAgreementId", STR),
            ("email", STR),
            ("payerId", STR),
            ("firstName", STR),
            ("lastName", STR),
            ("username", STR),
            ("venmoUserId", STR),
            ("accountholderName", STR),
            ("accountType", STR),
            ("ownershipType", STR),
            ("bankName", STR),
            ("verified", BOOL),
            ("mandateType", STR),
            ("merchantOrPartnerCustomerId", STR),
        ),
    ),
)

_ADDON = _array(
    ("id", STR),
    ("name", STR),
    ("description", STR),
    ("kind", STR),
    ("amount", STR),
    ("quantity", LONG),
    ("number_of_billing_cycles", LONG),
    ("never_expires", BOOL),
    ("current_billing_cycle", LONG),
)

SUBSCRIPTIONS_SCHEMA = _struct(
    ("id", STR),
    ("plan_id", STR),
    ("merchant_account_id", STR),
    ("payment_method_token", STR),
    ("status", STR),
    ("price", STR),
    ("balance", STR),
    ("next_bill_amount", STR),
    ("next_billing_period_amount", STR),
    ("next_billing_date", DATE),
    ("first_billing_date", DATE),
    ("billing_day_of_month", LONG),
    ("billing_period_start_date", DATE),
    ("billing_period_end_date", DATE),
    ("paid_through_date", DATE),
    ("current_billing_cycle", LONG),
    ("number_of_billing_cycles", LONG),
    ("never_expires", BOOL),
    ("failure_count", LONG),
    ("days_past_due", LONG),
    ("description", STR),
    ("trial_period", BOOL),
    ("trial_duration", LONG),
    ("trial_duration_unit", STR),
    ("created_at", TS),
    ("updated_at", TS),
    ("add_ons", _ADDON),
    ("discounts", _ADDON),
)

_ADDRESS_DETAILS = _struct(
    ("street_address", STR),
    ("extended_address", STR),
    ("locality", STR),
    ("region", STR),
    ("postal_code", STR),
    ("country_code_alpha2", STR),
    ("country_code_alpha3", STR),
    ("country_name", STR),
)

MERCHANT_ACCOUNTS_SCHEMA = _struct(
    ("id", STR),
    ("status", STR),
    ("currency_iso_code", STR),
    ("default", BOOL),
    (
        "business_details",
        _struct(
            ("legal_name", STR),
            ("dba_name", STR),
            ("address_details", _ADDRESS_DETAILS),
        ),
    ),
    (
        "funding_details",
        _struct(("descriptor", STR), ("destination", STR), ("email", STR), ("mobile_phone", STR)),
    ),
    (
        "individual_details",
        _struct(
            ("first_name", STR),
            ("last_name", STR),
            ("email", STR),
            ("phone", STR),
            ("address_details", _ADDRESS_DETAILS),
        ),
    ),
)

TABLE_SCHEMAS = {
    "transactions": TRANSACTIONS_SCHEMA,
    "refunds": REFUNDS_SCHEMA,
    "disputes": DISPUTES_SCHEMA,
    "customers": CUSTOMERS_SCHEMA,
    "payment_methods": PAYMENT_METHODS_SCHEMA,
    "subscriptions": SUBSCRIPTIONS_SCHEMA,
    "merchant_accounts": MERCHANT_ACCOUNTS_SCHEMA,
}

TABLE_METADATA = {
    "transactions": {
        "primary_keys": ["id"],
        "cursor_field": "createdAt",
        "ingestion_type": "cdc",
    },
    "refunds": {
        "primary_keys": ["id"],
        "cursor_field": "createdAt",
        "ingestion_type": "cdc",
    },
    "disputes": {
        "primary_keys": ["id"],
        "cursor_field": "receivedDate",
        "ingestion_type": "cdc",
    },
    "customers": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "payment_methods": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "subscriptions": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "merchant_accounts": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
}

# ---------------------------------------------------------------------------
# GraphQL selections (deprecated fields are intentionally not requested).
# ---------------------------------------------------------------------------

_MONEY_SEL = "value currencyCode"
_AUTH_SEL = (
    "legacyCode message cvvResponse avsPostalCodeResponse avsStreetAddressResponse authorizationId"
)
_STATUS_HISTORY_SEL = f"statusHistory {{ status timestamp amount {{ {_MONEY_SEL} }} source }}"
_SNAPSHOT_SEL = (
    "paymentMethodSnapshot { __typename "
    "... on CreditCardTransactionDetails { creditCard { brandCode last4 bin expirationMonth "
    "expirationYear cardholderName } networkTransactionId accountType } "
    "... on PayPalTransactionDetails { authorizationId captureId paymentId payerStatus "
    "description } "
    "... on UsBankAccountTransactionDetails { achType requestedAchType } "
    "... on LocalPaymentDetails { origin type displayName } }"
)

SELECTIONS = {
    "transactions": (
        "id legacyId createdAt status "
        f"amount {{ {_MONEY_SEL} }} orderId purchaseOrderNumber merchantId merchantAccountId "
        "merchantName channel source customFields { name value } "
        f"{_SNAPSHOT_SEL} paymentMethod {{ id legacyId }} "
        f"processorAuthorizationResponse {{ {_AUTH_SEL} }} "
        "processorSettlementResponse { legacyCode message achReturnCode achRejectReason } "
        "riskData { id decision decisionReasons deviceDataCaptured fraudServiceProvider "
        "liabilityShift score } descriptor { name phone url } "
        f"{_STATUS_HISTORY_SEL} customer {{ id }} discountAmount surchargeAmount "
        "refunds { id } disputes { id } retried paymentInitiatedAt processingMode "
        "partiallyAuthorized"
    ),
    "refunds": (
        f"id legacyId createdAt amount {{ {_MONEY_SEL} }} orderId status "
        f"processorAuthorizationResponse {{ {_AUTH_SEL} }} {_STATUS_HISTORY_SEL} "
        "details { __typename "
        "... on PayPalRefundDetails { refundId description reason } "
        "... on PayPalLocalPaymentRefundDetails { refundId } "
        "... on SEPADirectDebitRefundDetails { refundId paymentId } } "
        "merchantAccountId merchantId source refundedTransaction { id legacyId } "
        f"{_SNAPSHOT_SEL} paymentMethod {{ id legacyId }} customer {{ id }} "
        "customFields { name value } descriptor { name phone url } paymentInitiatedAt"
    ),
    "disputes": (
        f"id legacyId amountDisputed {{ {_MONEY_SEL} }} amountWon {{ {_MONEY_SEL} }} "
        "caseNumber createdAt receivedDate referenceNumber responseDeadline replyByDate "
        "type status statusHistory { disbursementDate status timestamp effectiveDate } "
        "originalDispute { id } processorResponse { processorComments reason reasonCode "
        "reasonDescription receivedDate referenceNumber } transaction { id legacyId } "
        "protectionLevel preDisputeProgram remainingFileEvidenceStorage"
    ),
    "customers": (
        "id legacyId company createdAt customFields { name value } "
        "defaultPaymentMethod { id } email firstName lastName phoneNumber fax website"
    ),
    "payment_methods": (
        "id legacyId usage createdAt details { __typename "
        "... on CreditCardDetails { brandCode last4 bin expirationMonth expirationYear "
        "cardholderName uniqueNumberIdentifier } "
        "... on PayPalAccountDetails { billingAgreementId email payerId firstName lastName } "
        "... on VenmoAccountDetails { username venmoUserId } "
        "... on UsBankAccountDetails { accountholderName accountType ownershipType bankName "
        "last4 verified } "
        "... on SEPADirectDebitAccountDetails { last4 mandateType merchantOrPartnerCustomerId } }"
    ),
}

SEARCH_FIELDS = {
    "transactions": ("transactions", "TransactionSearchInput"),
    "refunds": ("refunds", "RefundSearchInput"),
    "disputes": ("disputes", "DisputeSearchInput"),
    "customers": ("customers", "CustomerSearchInput"),
}
