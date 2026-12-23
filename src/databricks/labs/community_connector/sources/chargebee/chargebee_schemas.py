"""Static schemas and table configuration for the Chargebee connector."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

_TYPES = {
    "s": StringType(),
    "l": LongType(),
    "b": BooleanType(),
    "d": DoubleType(),
}


def _fields(spec: str) -> list[StructField]:
    """Build fields from a whitespace separated ``name:type`` list (s/l/b/d)."""
    out = []
    for token in spec.split():
        name, code = token.split(":")
        out.append(StructField(name, _TYPES[code], True))
    return out


def _struct(name: str, spec: str) -> StructField:
    return StructField(name, StructType(_fields(spec)), True)


def _array(name: str, spec: str) -> StructField:
    return StructField(name, ArrayType(StructType(_fields(spec)), True), True)


def _json(name: str) -> StructField:
    return StructField(name, StringType(), True)


_ADDRESS = (
    "first_name:s last_name:s email:s company:s phone:s line1:s line2:s line3:s "
    "city:s state_code:s state:s country:s zip:s validation_status:s object:s"
)
_CUSTOM_FIELDS = "name:s value:s"
_LINE_ITEM = (
    "id:s subscription_id:s date_from:l date_to:l unit_amount:l quantity:l amount:l "
    "pricing_model:s is_taxed:b tax_amount:l tax_rate:d unit_amount_in_decimal:s "
    "quantity_in_decimal:s amount_in_decimal:s discount_amount:l "
    "item_level_discount_amount:l metered:b percentage:s reference_line_item_id:s "
    "description:s entity_description:s entity_type:s tax_exempt_reason:s entity_id:s "
    "customer_id:s object:s"
)
_LINE_ITEM_TIER = (
    "line_item_id:s starting_unit:l ending_unit:l quantity_used:l unit_amount:l "
    "starting_unit_in_decimal:s ending_unit_in_decimal:s quantity_used_in_decimal:s "
    "unit_amount_in_decimal:s object:s"
)
_LINE_ITEM_TAX = (
    "line_item_id:s tax_name:s tax_rate:d date_from:l date_to:l "
    "is_partial_tax_applied:b is_non_compliance_tax:b taxable_amount:l tax_amount:l "
    "tax_juris_type:s tax_juris_name:s tax_juris_code:s tax_amount_in_local_currency:l "
    "local_currency_code:s prorated_taxable_amount:d"
)
_TAXES = "name:s amount:l description:s"
_CN_REF = "cn_id:s cn_reason_code:s cn_create_reason_code:s cn_date:l cn_total:l cn_status:s"
_TAX_WITHHELD = "id:s amount:l description:s date:l reference_number:s"

# Free-form JSON columns, stored as JSON strings.
JSON_FIELDS = {
    "meta_data",
    "metadata",
    "exemption_details",
    "tax_providers_fields",
}

CUSTOMERS_SCHEMA = StructType(
    _fields(
        "id:s object:s first_name:s last_name:s email:s phone:s company:s "
        "auto_collection:s net_term_days:l allow_direct_debit:b created_at:l "
        "updated_at:l created_from_ip:s taxability:s entity_code:s exempt_number:s "
        "vat_number:s vat_number_prefix:s vat_number_status:s "
        "vat_number_validated_time:l is_location_valid:b registered_for_gst:b "
        "business_customer_without_vat_number:b customer_type:s client_profile_id:s "
        "locale:s invoice_notes:s preferred_currency_code:s promotional_credits:l "
        "refundable_credits:l excess_payments:l unbilled_charges:l mrr:l "
        "billing_date:l billing_month:l billing_date_mode:s billing_day_of_week:s "
        "billing_day_of_week_mode:s pii_cleared:s fraud_flag:s card_status:s "
        "primary_payment_source_id:s backup_payment_source_id:s "
        "offline_payment_method:s auto_close_invoices:b consolidated_invoicing:b "
        "use_default_hierarchy_settings:b channel:s business_entity_id:s "
        "resource_version:l deleted:b"
    )
    + [
        _struct("billing_address", _ADDRESS),
        _struct(
            "payment_method",
            "object:s type:s reference_id:s gateway:s gateway_account_id:s status:s",
        ),
        _struct("relationship", "parent_id:s payment_owner_id:s invoice_owner_id:s"),
        _struct(
            "parent_account_access",
            "portal_edit_child_subscriptions:s portal_download_child_invoices:s "
            "send_subscription_emails:b send_invoice_emails:b send_payment_emails:b",
        ),
        _struct(
            "child_account_access",
            "portal_edit_child_subscriptions:s portal_download_child_invoices:s "
            "send_subscription_emails:b send_invoice_emails:b send_payment_emails:b",
        ),
        _json("meta_data"),
        _array(
            "balances",
            "object:s promotional_credits:l excess_payments:l refundable_credits:l "
            "unbilled_charges:l currency_code:s balance_currency_code:s",
        ),
        _array(
            "contacts",
            "id:s first_name:s last_name:s email:s phone:s label:s enabled:b "
            "send_account_email:b send_billing_email:b object:s",
        ),
        _array(
            "referral_urls",
            "external_customer_id:s referral_sharing_url:s created_at:l updated_at:l "
            "referral_campaign_id:s referral_account_id:s "
            "referral_external_campaign_id:s referral_system:s",
        ),
        _json("exemption_details"),
        _json("tax_providers_fields"),
        _array("custom_fields", _CUSTOM_FIELDS),
    ]
)

SUBSCRIPTIONS_SCHEMA = StructType(
    _fields(
        "id:s object:s customer_id:s status:s currency_code:s base_currency_code:s "
        "exchange_rate:d billing_period:l billing_period_unit:s "
        "remaining_billing_cycles:l plan_id:s plan_quantity:l plan_unit_price:l "
        "plan_amount:l plan_free_quantity:l plan_quantity_in_decimal:s "
        "plan_unit_price_in_decimal:s plan_amount_in_decimal:s "
        "plan_free_quantity_in_decimal:s setup_fee:l trial_start:l trial_end:l "
        "current_term_start:l current_term_end:l next_billing_at:l created_at:l "
        "started_at:l activated_at:l cancelled_at:l cancel_schedule_created_at:l "
        "pause_date:l resume_date:l start_date:l due_since:l updated_at:l "
        "trial_end_action:s cancel_reason:s cancel_reason_code:s free_period:l "
        "free_period_unit:s contract_term_billing_cycle_on_renewal:l mrr:l "
        "total_dues:l due_invoices_count:l has_scheduled_changes:b "
        "has_scheduled_advance_invoices:b create_pending_invoices:b "
        "auto_close_invoices:b override_relationship:b deleted:b auto_collection:s "
        "po_number:s coupon:s payment_source_id:s invoice_notes:s "
        "offline_payment_method:s affiliate_token:s created_from_ip:s gift_id:s "
        "channel:s business_entity_id:s resource_version:l"
    )
    + [
        _struct("shipping_address", _ADDRESS),
        _struct(
            "referral_info",
            "referral_code:s coupon_code:s referral_id:s external_reference_id:s "
            "reward_status:s referral_system:s account_id:s campaign_id:s "
            "external_campaign_id:s friend_offer_type:s referrer_reward_type:s "
            "notify_referral_system:s destination_url:s post_purchase_widget_enabled:b",
        ),
        _struct(
            "contract_term",
            "id:s status:s contract_start:l contract_end:l billing_cycle:l "
            "total_contract_value:l action_at_term_end:s cancellation_cutoff_period:l "
            "created_at:l subscription_id:s remaining_billing_cycles:l",
        ),
        _json("meta_data"),
        _json("metadata"),
        _array(
            "subscription_items",
            "item_price_id:s item_type:s quantity:l quantity_in_decimal:s unit_price:l "
            "unit_price_in_decimal:s amount:l amount_in_decimal:s free_quantity:l "
            "free_quantity_in_decimal:s trial_end:l billing_cycles:l "
            "service_period_days:l charge_on_event:s charge_once:b charge_on_option:s "
            "object:s",
        ),
        _array(
            "item_tiers",
            "item_price_id:s starting_unit:l ending_unit:l price:l "
            "starting_unit_in_decimal:s ending_unit_in_decimal:s price_in_decimal:s "
            "object:s",
        ),
        _array("charged_items", "item_price_id:s last_charged_at:l object:s"),
        _array(
            "addons",
            "id:s quantity:l unit_price:l amount:l trial_end:l remaining_billing_cycles:l "
            "quantity_in_decimal:s unit_price_in_decimal:s amount_in_decimal:s",
        ),
        _array(
            "event_based_addons",
            "id:s quantity:l unit_price:l service_period_in_days:l on_event:s "
            "charge_once:b quantity_in_decimal:s unit_price_in_decimal:s",
        ),
        _array("charged_event_based_addons", "id:s last_charged_at:l"),
        _array(
            "coupons",
            "coupon_id:s apply_till:l applied_count:l coupon_code:s object:s",
        ),
        _array(
            "discounts",
            "id:s invoice_name:s type:s percentage:d amount:l currency_code:s "
            "duration_type:s period:l period_unit:s included_in_mrr:b apply_on:s "
            "item_price_id:s created_at:l apply_till:l applied_count:l coupon_id:s "
            "index:l",
        ),
        _array("custom_fields", _CUSTOM_FIELDS),
    ]
)

INVOICES_SCHEMA = StructType(
    _fields(
        "id:s object:s customer_id:s subscription_id:s recurring:b first_invoice:b "
        "is_digital:b is_gifted:b has_advance_charges:b term_finalized:b deleted:b "
        "status:s price_type:s date:l due_date:l net_term_days:l paid_at:l "
        "voided_at:l generated_at:l expected_payment_date:l next_retry_at:l "
        "updated_at:l total:l amount_paid:l amount_adjusted:l write_off_amount:l "
        "credits_applied:l amount_due:l new_sales_amount:l sub_total:l tax:l "
        "amount_to_collect:l round_off_amount:l total_in_local_currency:l "
        "sub_total_in_local_currency:l currency_code:s base_currency_code:s "
        "local_currency_code:s exchange_rate:d local_currency_exchange_rate:d "
        "po_number:s vat_number:s vat_number_prefix:s tax_category:s "
        "void_reason_code:s dunning_status:s payment_owner:s channel:s "
        "business_entity_id:s resource_version:l"
    )
    + [
        _struct("billing_address", _ADDRESS),
        _struct("shipping_address", _ADDRESS),
        _struct("statement_descriptor", "id:s descriptor:s additional_info:s"),
        _struct("einvoice", "id:s reference_number:s status:s message:s"),
        _array("line_items", _LINE_ITEM),
        _array("line_item_tiers", _LINE_ITEM_TIER),
        _array(
            "line_item_discounts",
            "line_item_id:s discount_type:s coupon_id:s entity_id:s discount_amount:l "
            "object:s",
        ),
        _array("line_item_taxes", _LINE_ITEM_TAX),
        _array(
            "discounts",
            "amount:l description:s entity_type:s discount_type:s entity_id:s "
            "coupon_set_code:s discount_percentage:d object:s",
        ),
        _array("taxes", _TAXES),
        _array(
            "linked_payments",
            "txn_id:s applied_amount:l applied_at:l txn_status:s txn_date:l txn_amount:l",
        ),
        _array(
            "applied_credits",
            "cn_id:s applied_amount:l applied_at:l cn_reason_code:s "
            "cn_create_reason_code:s cn_date:l cn_status:s",
        ),
        _array("adjustment_credit_notes", _CN_REF),
        _array("issued_credit_notes", _CN_REF),
        _array(
            "linked_orders",
            "id:s document_number:s status:s order_type:s reference_id:s "
            "fulfillment_status:s batch_id:s created_at:l",
        ),
        _array("linked_taxes_withheld", _TAX_WITHHELD),
        _array(
            "dunning_attempts",
            "attempt:l transaction_id:s dunning_type:s created_at:l txn_status:s "
            "txn_amount:l",
        ),
        _array("notes", "entity_type:s note:s entity_id:s"),
        _array("custom_fields", _CUSTOM_FIELDS),
    ]
)

TRANSACTIONS_SCHEMA = StructType(
    _fields(
        "id:s object:s customer_id:s subscription_id:s payment_source_id:s gateway:s "
        "gateway_account_id:s payment_method:s reference_number:s type:s status:s "
        "date:l settled_at:l voided_at:l txn_date:l updated_at:l amount:l "
        "amount_unused:l amount_capturable:l txn_amount:l currency_code:s "
        "base_currency_code:s exchange_rate:d id_at_gateway:s iin:s last4:s "
        "masked_card_number:s merchant_reference_id:s reference_transaction_id:s "
        "refunded_txn_id:s reference_authorization_id:s reversal_transaction_id:s "
        "authorization_reason:s initiator_type:s three_d_secure:b deleted:b "
        "error_code:s error_text:s error_detail:s fraud_flag:s fraud_reason:s "
        "payment_method_details:s cn_reference_invoice_id:s cn_create_reason_code:s "
        "cn_status:s cn_date:l cn_total:l business_entity_id:s resource_version:l"
    )
    + [
        _array(
            "linked_invoices",
            "invoice_id:s applied_amount:l applied_at:l invoice_date:l invoice_total:l "
            "invoice_status:s",
        ),
        _array(
            "linked_credit_notes",
            "cn_id:s applied_amount:l applied_at:l cn_reason_code:s",
        ),
        _array("linked_refunds", "txn_id:s txn_status:s"),
        _array("linked_payments", "id:s status:s"),
        _array("custom_fields", _CUSTOM_FIELDS),
    ]
)

CREDIT_NOTES_SCHEMA = StructType(
    _fields(
        "id:s object:s customer_id:s subscription_id:s reference_invoice_id:s type:s "
        "reason_code:s create_reason_code:s status:s vat_number:s vat_number_prefix:s "
        "date:l refunded_at:l voided_at:l generated_at:l updated_at:l price_type:s "
        "currency_code:s base_currency_code:s local_currency_code:s exchange_rate:d "
        "total:l amount_allocated:l amount_refunded:l amount_available:l sub_total:l "
        "round_off_amount:l fractional_correction:l total_in_local_currency:l "
        "sub_total_in_local_currency:l is_vat_moss_registered:b is_digital:b "
        "deleted:b customer_notes:s channel:s business_entity_id:s resource_version:l"
    )
    + [
        _struct("billing_address", _ADDRESS),
        _struct("shipping_address", _ADDRESS),
        _array("line_items", _LINE_ITEM),
        _array("line_item_tiers", _LINE_ITEM_TIER),
        _array(
            "line_item_discounts",
            "line_item_id:s discount_type:s entity_id:s discount_amount:l",
        ),
        _array("line_item_taxes", _LINE_ITEM_TAX),
        _array(
            "discounts", "amount:l description:s entity_type:s entity_id:s"
        ),
        _array("taxes", _TAXES),
        _array(
            "linked_refunds",
            "txn_id:s applied_amount:l applied_at:l txn_status:s txn_date:l "
            "txn_amount:l refund_reason_code:s",
        ),
        _array("linked_tax_withheld_refunds", _TAX_WITHHELD),
        _array(
            "allocations",
            "invoice_id:s allocated_amount:l allocated_at:l invoice_date:l "
            "invoice_status:s",
        ),
        _array("custom_fields", _CUSTOM_FIELDS),
    ]
)

ITEM_PRICES_SCHEMA = StructType(
    _fields(
        "id:s object:s name:s item_family_id:s item_id:s item_type:s description:s "
        "external_name:s invoice_notes:s status:s pricing_model:s price:l "
        "price_in_decimal:s period:l trial_period:l billing_cycles:l shipping_period:l "
        "free_quantity:l period_unit:s trial_period_unit:s shipping_period_unit:s "
        "trial_end_action:s free_quantity_in_decimal:s currency_code:s is_taxable:b "
        "show_description_in_invoices:b show_description_in_quotes:b channel:s "
        "created_at:l updated_at:l archived_at:l resource_version:l"
    )
    + [
        _struct(
            "accounting_detail",
            "sku:s accounting_code:s accounting_category1:s accounting_category2:s "
            "accounting_category3:s accounting_category4:s",
        ),
        _struct(
            "tax_detail",
            "tax_profile_id:s avalara_sale_type:s avalara_transaction_type:s "
            "avalara_service_type:s avalara_tax_code:s taxjar_product_code:s",
        ),
        _json("metadata"),
        _array("tiers", "starting_unit:l ending_unit:l price:l"),
        _array("custom_fields", _CUSTOM_FIELDS),
    ]
)

# resource: URL path segment and response envelope key; sort_field: attribute
# accepted by ``sort_by[asc]``; supports_deleted: ``include_deleted`` is documented.
TABLES = {
    "customers": {
        "resource": "customers",
        "envelope": "customer",
        "schema": CUSTOMERS_SCHEMA,
        "sort_field": "updated_at",
        "supports_deleted": True,
    },
    "subscriptions": {
        "resource": "subscriptions",
        "envelope": "subscription",
        "schema": SUBSCRIPTIONS_SCHEMA,
        "sort_field": "updated_at",
        "supports_deleted": True,
    },
    "invoices": {
        "resource": "invoices",
        "envelope": "invoice",
        "schema": INVOICES_SCHEMA,
        "sort_field": "updated_at",
        "supports_deleted": True,
    },
    "transactions": {
        "resource": "transactions",
        "envelope": "transaction",
        "schema": TRANSACTIONS_SCHEMA,
        "sort_field": "updated_at",
        "supports_deleted": True,
    },
    "credit_notes": {
        "resource": "credit_notes",
        "envelope": "credit_note",
        "schema": CREDIT_NOTES_SCHEMA,
        "sort_field": "date",
        "supports_deleted": True,
    },
    "item_prices": {
        "resource": "item_prices",
        "envelope": "item_price",
        "schema": ITEM_PRICES_SCHEMA,
        "sort_field": "updated_at",
        "supports_deleted": False,
    },
}
