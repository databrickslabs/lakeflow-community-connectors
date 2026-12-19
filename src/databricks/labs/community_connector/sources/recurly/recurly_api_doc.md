# **Recurly API Documentation**

Scope of this batch: `accounts`, `subscriptions`, `invoices`, `transactions`, `plans`, `coupons` (all top-level, site-wide list endpoints of the Recurly REST API v3, API version `v2021-02-25`). Other objects are listed under "Deferred Tables".

## **Authorization**

- **Preferred (only) method: HTTP Basic auth with a Recurly private API key.** The API key is the username; the password is an empty string. Keys are managed at *Integrations > API Credentials* in the Recurly admin (https://app.recurly.com/go/developer/api_keys). Use a **private** API key with read access (the connector only issues GET requests). Source: official OpenAPI `securitySchemes.api_key` (`type: http, scheme: basic`).
- Connector config parameters: `api_key` (secret), `region` (`us` default, or `eu`; selects base URL), and optionally `start_date`.
- Required headers on every request:
  - `Authorization: Basic base64("<api_key>:")`
  - `Accept: application/vnd.recurly.v2021-02-25` (**required**; a request without a versioned `Accept` header returns `406`). `application/vnd.recurly.v2021-02-25+json` is also valid.
  - `Content-Type: application/json` (harmless on GET; the reference connector sends it).
- Base URLs: US data center `https://v3.recurly.com`; EU data center `https://v3.eu.recurly.com` (both listed in the OpenAPI `servers`). The reference connector's `allowedHosts` only lists `v3.recurly.com`, so EU is documented by the official spec only.
- Example (placeholder key, not a real credential):

```bash
curl -s -u "$RECURLY_API_KEY:" \
  -H "Accept: application/vnd.recurly.v2021-02-25" \
  "https://v3.recurly.com/accounts?limit=200&sort=updated_at&order=asc"
```

- OAuth: not used. Alternatives (Recurly app OAuth for partner integrations) are out of scope; noted in Known Quirks.

## **Object List**

The object list is **static** for this batch (there is no API to enumerate tables). Every object is a top-level, site-wide list endpoint, so no parent/child layering is needed.

| Table | List endpoint | Get-one endpoint | Notes |
|---|---|---|---|
| `accounts` | `GET /accounts` | `GET /accounts/{account_id}` | `account_id` may be `code-<code>` or the ID |
| `subscriptions` | `GET /subscriptions` | `GET /subscriptions/{subscription_id}` | `uuid-<uuid>` also accepted |
| `invoices` | `GET /invoices` | `GET /invoices/{invoice_id}` | `number-<n>` also accepted; embeds `line_items`, `transactions`, `credit_payments` |
| `transactions` | `GET /transactions` | `GET /transactions/{transaction_id}` | `uuid-<uuid>` also accepted |
| `plans` | `GET /plans` | `GET /plans/{plan_id}` | `code-<code>` for code lookup |
| `coupons` | `GET /coupons` | `GET /coupons/{coupon_id}` | `code-<code>` for code lookup |

The reference open-source `source-recurly` connector (v2.1.1) also exposes these six as its `suggestedStreams` (plus `line_items`), which corroborates the choice.

## **Object Schema**

There is no schema-discovery endpoint. The schema is static and is published in the official OpenAPI spec (https://github.com/recurly/recurly-client-python/blob/master/openapi/api.yaml, `components.schemas.*`). The tables below list **every top-level field** of each list-response item. Nested objects are returned inline as JSON objects (suggested Spark mapping: `StructType` / `ArrayType`; the nested object name is given in the type column). Nested "Mini" objects expanded here: `AccountMini`, `PlanMini`, `CouponDiscount`; the remaining nested objects (e.g. `Address`, `BillingInfo`, `LineItem`, `TaxInfo`) are documented in the OpenAPI spec under the same names and should be kept as raw/flexible structs, or stored as JSON strings, to remain robust to additive changes.

Example list response (shape common to every list endpoint):

```json
{
  "object": "list",
  "has_more": true,
  "next": "/accounts?cursor=1234abcd&limit=200&sort=updated_at&order=asc&begin_time=2024-01-01T00%3A00%3A00Z",
  "data": [ { "id": "dmxqvk9a5r43", "object": "account", "code": "acct-1", "state": "active", "updated_at": "2024-03-01T10:00:00Z" } ]
}
```

(`next` is described by the spec as "Path to subsequent page of results"; the intro text describes it as a URL. Treat it as either: if it starts with `http`, call it as is; otherwise prefix the base URL. The example above is illustrative, not a captured response.)

### `accounts` schema

| Field | Type | Description |
|---|---|---|
| `id` | string |  |
| `object` | string |  |
| `state` | string (enum: active, inactive) | Accounts can be either active or inactive. |
| `hosted_login_token` | string | The unique token for automatically logging the account in to the hosted management pages. You may automatically log the user into their host |
| `shipping_addresses` | array of object (ShippingAddress) | The shipping addresses on the account. |
| `has_live_subscription` | boolean | Indicates if the account has a subscription that is either active, canceled, future, or paused. |
| `has_active_subscription` | boolean | Indicates if the account has an active subscription. |
| `has_future_subscription` | boolean | Indicates if the account has a future subscription. |
| `has_canceled_subscription` | boolean | Indicates if the account has a canceled subscription. |
| `has_paused_subscription` | boolean | Indicates if the account has a paused subscription. |
| `has_past_due_invoice` | boolean | Indicates if the account has a past due invoice. |
| `created_at` | string (date-time) | When the account was created. |
| `updated_at` | string (date-time) | When the account was last changed. |
| `deleted_at` | string (date-time) | If present, when the account was last marked inactive. |
| `code` | string | The unique identifier of the account. This cannot be changed once the account is created. |
| `username` | string | A secondary value for the account. |
| `email` | string (email) | The email address used for communicating with this customer. The customer will also use this email address to log into your hosted account m |
| `override_business_entity_id` | string | Unique ID to identify the business entity assigned to the account. Available when the `Multiple Business Entities` feature is enabled. |
| `preferred_locale` | string (enum: da-DK, de-CH, de-DE, en-AU, en-CA, en-GB, en-IE, en-NZ, en-US, es-ES, es-MX, es-US, fi-FI, fr-BE, fr-CA, fr-CH, fr-FR, hi-IN, it-IT, ja-JP, ko-KR, nl-BE, nl-NL, pl-PL, pt-BR, pt-PT, ro-RO, ru-RU, sk-SK, sv-SE, tr-TR, zh-CN) | Used to determine the language and locale of emails sent on behalf of the merchant to the customer. |
| `preferred_time_zone` | string | The [IANA time zone name](https://docs.recurly.com/docs/email-time-zones-and-time-stamps#supported-api-iana-time-zone-names) used to determi |
| `cc_emails` | string | Additional email address that should receive account correspondence. These should be separated only by commas. These CC emails will receive  |
| `first_name` | string |  |
| `last_name` | string |  |
| `company` | string |  |
| `vat_number` | string | The VAT number of the account (to avoid having the VAT applied). This is only used for manually collected invoices. |
| `tax_exempt` | boolean | The tax status of the account. `true` exempts tax on the account, `false` applies tax on the account. |
| `exemption_certificate` | string | The tax exemption certificate number for the account. If the merchant has an integration for the Vertex tax provider, this optional value wi |
| `external_accounts` | array of object (ExternalAccount) | The external accounts belonging to this account |
| `parent_account_id` | string | The UUID of the parent account associated with this account. |
| `bill_to` | string (enum: parent, self) | An enumerable describing the billing behavior of the account, specifically whether the account is self-paying or will rely on the parent acc |
| `dunning_campaign_id` | string | Unique ID to identify a dunning campaign. Used to specify if a non-default dunning campaign should be assigned to this account. For sites wi |
| `invoice_template_id` | string | Unique ID to identify an invoice template. Available when the site is on a Pro or Elite plan. Used to specify if a non-default invoice templ |
| `address` | object (Address) |  |
| `billing_info` | object (BillingInfo) |  |
| `custom_fields` | object (CustomFields) |  |
| `entity_use_code` | string | The Avalara AvaTax value that can be passed to identify the customer type for tax purposes. The range of values can be A - R (more info at A |
| `bill_date` | string (date-time) | The preferred billing date for the account. This date will be used as the billing date for when activating new subscriptions on the account. |

### `subscriptions` schema

| Field | Type | Description |
|---|---|---|
| `id` | string |  |
| `object` | string |  |
| `uuid` | string | The UUID is useful for matching data with the CSV exports and building URLs into Recurly's UI. |
| `account` | object (AccountMini) |  |
| `plan` | object (PlanMini) |  |
| `state` | string (enum: active, canceled, expired, failed, future, paused) |  |
| `shipping` | object (SubscriptionShipping) |  |
| `coupon_redemptions` | array of object (CouponRedemptionMini) | Returns subscription level coupon redemptions that are tied to this subscription. |
| `pending_change` | object (SubscriptionChange) |  |
| `current_period_started_at` | string (date-time) |  |
| `current_period_ends_at` | string (date-time) |  |
| `current_term_started_at` | string (date-time) | The start date of the term when the first billing period starts. The subscription term is the length of time that a customer will be committ |
| `current_term_ends_at` | string (date-time) | When the term ends. This is calculated by a plan's interval and `total_billing_cycles` in a term. Subscription changes with a `timeframe=ren |
| `trial_started_at` | string (date-time) |  |
| `trial_ends_at` | string (date-time) |  |
| `remaining_billing_cycles` | integer | The remaining billing cycles in the current term. |
| `total_billing_cycles` | integer | The number of cycles/billing periods in a term. When `remaining_billing_cycles=0`, if `auto_renew=true` the subscription will renew and a ne |
| `renewal_billing_cycles` | integer | If `auto_renew=true`, when a term completes, `total_billing_cycles` takes this value as the length of subsequent terms. Defaults to the plan |
| `auto_renew` | boolean | Whether the subscription renews at the end of its term. |
| `ramp_intervals` | array of object (SubscriptionRampIntervalResponse) | The ramp intervals representing the pricing schedule for the subscription. |
| `paused_at` | string (date-time) | Null unless subscription is paused or will pause at the end of the current billing period. |
| `remaining_pause_cycles` | integer | Null unless subscription is paused or will pause at the end of the current billing period. |
| `resume_at` | string (date-time) | The date the subscription billing resumes following a pause. Null unless the subscription is paused or scheduled to be paused. |
| `currency` | string | 3-letter ISO 4217 currency code. |
| `revenue_schedule_type` | string (enum: at_range_end, at_range_start, evenly, never) |  |
| `unit_amount` | number (float) |  |
| `tax_inclusive` | boolean | Determines whether or not tax is included in the unit amount. The Tax Inclusive Pricing feature (separate from the Mixed Tax Pricing feature |
| `quantity` | integer |  |
| `add_ons` | array of object (SubscriptionAddOn) |  |
| `add_ons_total` | number (float) |  |
| `subtotal` | number (float) |  |
| `tax` | number (float) | Only for merchants using Recurly's In-The-Box taxes. |
| `tax_info` | object (TaxInfo) |  |
| `price_segment_id` | object (PriceSegmentIdOrCode) |  |
| `total` | number (float) |  |
| `collection_method` | string (enum: automatic, manual) |  |
| `po_number` | string | For manual invoicing, this identifies the PO number associated with the subscription. |
| `net_terms` | integer | Integer paired with `Net Terms Type` and representing the number of days past the current date (for `net` Net Terms Type) or days after the  |
| `net_terms_type` | string (enum: net, eom) |  |
| `credit_application_policy` | object (CreditApplicationPolicy) |  |
| `terms_and_conditions` | string |  |
| `customer_notes` | string |  |
| `expiration_reason` | string |  |
| `custom_fields` | object (CustomFields) |  |
| `created_at` | string (date-time) |  |
| `updated_at` | string (date-time) |  |
| `activated_at` | string (date-time) |  |
| `canceled_at` | string (date-time) |  |
| `expires_at` | string (date-time) |  |
| `bank_account_authorized_at` | string (date-time) | Recurring subscriptions paid with ACH will have this attribute set. This timestamp is used for alerting customers to reauthorize in 3 years  |
| `gateway_code` | string | If present, this subscription's transactions will use the payment gateway with this code. |
| `billing_info_id` | string | Billing Info ID. |
| `active_invoice_id` | string | The invoice ID of the latest invoice created for an active subscription. |
| `business_entity_id` | string | The ID of the business entity associated with the subscription. This will be `null` if the subscription relies on resolving the business ent |
| `started_with_gift` | boolean | Whether the subscription was started with a gift certificate. |
| `converted_at` | string (date-time) | When the subscription was converted from a gift card. |
| `action_result` | object | Action result params to be used in Recurly-JS to complete a payment when using asynchronous payment methods, e.g., Boleto, iDEAL and Sofort. |

### `invoices` schema

| Field | Type | Description |
|---|---|---|
| `id` | string |  |
| `uuid` | string |  |
| `object` | string |  |
| `type` | string (enum: charge, credit, legacy) | Invoices are either charge, credit, or legacy invoices. |
| `origin` | string (enum: carryforward_credit, carryforward_gift_credit, credit, external_refund, gift_card, immediate_change, import, line_item_refund, open_amount_refund, prepayment, purchase, refund, renewal, termination, usage_correction, write_off) | The event that created the invoice. |
| `state` | string (enum: open, pending, processing, past_due, paid, closed, failed, voided) |  |
| `account` | object (AccountMini) |  |
| `billing_info_id` | string | The `billing_info_id` is the value that represents a specific billing info for an end customer. When `billing_info_id` is used to assign bil |
| `subscription_ids` | array of string | If the invoice is charging or refunding for one or more subscriptions, these are their IDs. |
| `previous_invoice_id` | string | On refund invoices, this value will exist and show the invoice ID of the purchase invoice the refund was created from. This field is only po |
| `number` | string | If VAT taxation and the Country Invoice Sequencing feature are enabled, invoices will have country-specific invoice numbers for invoices bil |
| `collection_method` | string (enum: automatic, manual) | An automatic invoice means a corresponding transaction is run using the account's billing information at the same time the invoice is create |
| `po_number` | string | For manual invoicing, this identifies the PO number associated with the subscription. |
| `net_terms` | integer | Integer paired with `Net Terms Type` and representing the number of days past the current date (for `net` Net Terms Type) or days after the  |
| `net_terms_type` | string (enum: net, eom) |  |
| `address` | object (InvoiceAddress) |  |
| `shipping_address` | object (ShippingAddress) |  |
| `currency` | string | 3-letter ISO 4217 currency code. |
| `discount` | number (float) | Total discounts applied to this invoice. |
| `coupon_redemptions` | array of object (CouponRedemptionMini) | The coupon redemptions applied to this invoice. |
| `subtotal` | number (float) | The summation of charges and credits, before discounts and taxes. |
| `subtotal_after_discount` | number (float) | The summation of charges and credits, after discounts applied. |
| `tax` | number (float) | The total tax on this invoice. |
| `reference_only_currency_conversion` | object (ReferenceOnlyCurrencyConversion) |  |
| `total` | number (float) | The final total on this invoice. The summation of invoice charges, discounts, credits, and tax. |
| `refundable_amount` | number (float) | The refundable amount on a charge invoice. It will be null for all other invoices. |
| `paid` | number (float) | The total amount of successful payments transaction on this invoice. |
| `balance` | number (float) | The outstanding balance remaining on this invoice. |
| `tax_info` | object (TaxInfo) |  |
| `used_tax_service` | boolean | Will be `true` when the invoice had a successful response from the tax service and `false` when the invoice was not sent to tax service due  |
| `vat_number` | string | VAT registration number for the customer on this invoice. This will come from the VAT Number field in the Billing Info or the Account Info d |
| `vat_reverse_charge_notes` | string | VAT Reverse Charge Notes only appear if you have EU VAT enabled or are using your own Avalara AvaTax account and the customer is in the EU,  |
| `terms_and_conditions` | string | This will default to the Terms and Conditions text specified on the Invoice Settings page in your Recurly admin. Specify custom notes to add |
| `customer_notes` | string | This will default to the Customer Notes text specified on the Invoice Settings. Specify custom notes to add or override Customer Notes. |
| `line_items` | array of object (LineItem) |  |
| `has_more_line_items` | boolean | Identifies if the invoice has more line items than are returned in `line_items`. If `has_more_line_items` is `true`, then a request needs to |
| `transactions` | array of object (Transaction) |  |
| `credit_payments` | array of object (CreditPayment) |  |
| `created_at` | string (date-time) |  |
| `updated_at` | string (date-time) |  |
| `due_at` | string (date-time) | Date invoice is due. This is the date the net terms are reached. |
| `closed_at` | string (date-time) | Date invoice was marked paid or failed. |
| `dunning_campaign_id` | string | Unique ID to identify the dunning campaign used when dunning the invoice. For sites without multiple dunning campaigns enabled, this will al |
| `dunning_events_sent` | integer | Number of times the event was sent. |
| `final_dunning_event` | boolean | Last communication attempt. |
| `business_entity_id` | string | Unique ID to identify the business entity assigned to the invoice. Available when the `Multiple Business Entities` feature is enabled. |
| `custom_fields` | object (InvoiceCustomFields) |  |

### `transactions` schema

| Field | Type | Description |
|---|---|---|
| `id` | string |  |
| `object` | string |  |
| `uuid` | string | The UUID is useful for matching data with the CSV exports and building URLs into Recurly's UI. |
| `original_transaction_id` | string | If this transaction is a refund (`type=refund`), this will be the ID of the original transaction on the invoice being refunded. |
| `account` | object (AccountMini) |  |
| `initiator` | string (enum: customer, merchant) |  |
| `invoice` | object (InvoiceMini) |  |
| `merchant_reason_code` | string (enum: incremental, no_show, resubmission, service_extension, split_shipment, top_up) |  |
| `voided_by_invoice` | object (InvoiceMini) |  |
| `subscription_ids` | array of string | If the transaction is charging or refunding for one or more subscriptions, these are their IDs. |
| `type` | string (enum: authorization, capture, purchase, refund, verify) | - `authorization` – verifies billing information and places a hold on money in the customer's account. - `capture` – captures funds held by  |
| `origin` | string (enum: api, chargeback, external_recovery, force_collect, hpp, merchant, recurly_admin, recurlyjs, recurring, refunded_externally, transparent, token_api, api_force_collect, api_sub_change, api_verify_card, refund_balance, amazon_v2_ipn) | Describes how the transaction was triggered. |
| `currency` | string | 3-letter ISO 4217 currency code. |
| `description` | string | The description that gets sent to the gateway. |
| `amount` | number (float) | Total transaction amount sent to the payment gateway. |
| `status` | string (enum: chargeback, declined, error, pending, processing, scheduled, success, void) | The current transaction status. Note that the status may change, e.g. a `pending` transaction may become `declined` or `success` may later b |
| `success` | boolean | Did this transaction complete successfully? |
| `backup_payment_method_used` | boolean | Indicates if the transaction was completed using a backup payment |
| `refunded` | boolean | Indicates if part or all of this transaction was refunded. |
| `billing_address` | object (AddressWithName) |  |
| `collection_method` | string (enum: automatic, manual) | The method by which the payment was collected. |
| `payment_method` | object (PaymentMethod) |  |
| `payment_gateway_references` | array of object (PaymentGatewayReferences) | Array of Payment Gateway References captured at transaction time, each a reference to a third-party gateway object of varying types. |
| `ip_address_v4` | string | IP address provided when the billing information was collected:  - When the customer enters billing information into the Recurly.js or Hoste |
| `ip_address_country` | string |  |
| `status_code` | string |  |
| `status_message` | string | For declined (`success=false`) transactions, the message displayed to the merchant. |
| `customer_message` | string | For declined (`success=false`) transactions, the message displayed to the customer. |
| `customer_message_locale` | string |  |
| `payment_gateway` | object |  |
| `gateway_message` | string | Transaction message from the payment gateway. |
| `gateway_reference` | string | Transaction reference number from the payment gateway. |
| `gateway_approval_code` | string |  |
| `gateway_response_code` | string |  |
| `gateway_response_time` | number (float) | Time, in seconds, for gateway to process the transaction. |
| `gateway_response_values` | object | The values in this field will vary from gateway to gateway. |
| `cvv_check` | string (enum: D, I, M, N, P, S, U, X) | When processed, result from checking the CVV/CVC value on the transaction. |
| `avs_check` | string (enum: A, B, C, D, E, F, G, H, I, J, K, L, M, N, O, P, Q, R, S, T, U, V, W, X, Y, Z) | When processed, result from checking the overall AVS on the transaction. |
| `created_at` | string (date-time) |  |
| `updated_at` | string (date-time) |  |
| `voided_at` | string (date-time) |  |
| `collected_at` | string (date-time) |  |
| `action_result` | object | Action result params to be used in Recurly-JS to complete a payment when using asynchronous payment methods, e.g., Boleto, iDEAL and Sofort. |
| `vat_number` | string | VAT number for the customer on this transaction. If the customer's Billing Info country is BR or AR, then this will be their Tax Identifier. |
| `fraud_info` | object (TransactionFraudInfo) |  |
| `next_action` | object | Next action values are used for any required customer follow-up action. Currently, this is supported for Ebanx when using Pix Automatico. |

### `plans` schema

| Field | Type | Description |
|---|---|---|
| `id` | string |  |
| `object` | string |  |
| `code` | object (PlanCode) |  |
| `name` | object (PlanName) |  |
| `state` | string (enum: active, inactive) | The current state of the plan. |
| `pricing_model` | string (enum: fixed, ramp) |  |
| `currencies` | object (PlanCurrencies) | Present only when `pricing_model` is `'fixed'`. |
| `ramp_intervals` | array of object (PlanRampInterval) |  |
| `setup_fees` | array of object (PlanSetupPricing) |  |
| `interval_unit` | string (enum: days, months) | Unit for the plan's billing interval. |
| `interval_length` | object (PlanIntervalLength) |  |
| `description` | string | Optional description, not displayed. |
| `accounting_code` | string | Accounting code for invoice line items for the plan. If no value is provided, it defaults to plan's code. |
| `revenue_schedule_type` | string (enum: at_range_end, at_range_start, evenly, never) |  |
| `liability_gl_account_id` | object (GeneralLedgerAccountId) |  |
| `revenue_gl_account_id` | object (GeneralLedgerAccountId) |  |
| `performance_obligation_id` | object (PerformanceObligationId) |  |
| `setup_fee_accounting_code` | string | Accounting code for invoice line items for the plan's setup fee. If no value is provided, it defaults to plan's accounting code. |
| `setup_fee_revenue_schedule_type` | string (enum: at_range_end, at_range_start, evenly, never) |  |
| `setup_fee_liability_gl_account_id` | object (GeneralLedgerAccountId) |  |
| `setup_fee_revenue_gl_account_id` | object (GeneralLedgerAccountId) |  |
| `setup_fee_performance_obligation_id` | object (PerformanceObligationId) |  |
| `trial_unit` | string (enum: days, months) | Units for the plan's trial period. |
| `trial_length` | integer | Length of plan's trial period in `trial_units`. `0` means `no trial`. |
| `trial_requires_billing_info` | boolean | Allow free trial subscriptions to be created without billing info. Should not be used if billing info is needed for initial invoice due to e |
| `total_billing_cycles` | integer | Automatically terminate subscriptions after a defined number of billing cycles. Number of billing cycles before the plan automatically stops |
| `auto_renew` | boolean | Subscriptions will automatically inherit this value once they are active. If `auto_renew` is `true`, then a subscription will automatically  |
| `custom_fields` | object (CustomFields) |  |
| `avalara_transaction_type` | integer | Used by Avalara for Communications taxes. The transaction type in combination with the service type describe how the plan is taxed. Refer to |
| `avalara_service_type` | integer | Used by Avalara for Communications taxes. The transaction type in combination with the service type describe how the plan is taxed. Refer to |
| `tax_code` | string | Optional field used by Avalara, Vertex, and Recurly's In-the-Box tax solution to determine taxation rules. You can pass in specific tax code |
| `harmonized_system_code` | string | The Harmonized System (HS) code is an internationally standardized system of names and numbers to classify traded products. The HS code, som |
| `tax_exempt` | boolean | `true` exempts tax on the plan, `false` applies tax on the plan. |
| `vertex_transaction_type` | string | Used by Vertex for tax calculations. Possible values are `sale`, `rental`, `lease`. |
| `hosted_pages` | object (PlanHostedPages) |  |
| `allow_any_item_on_subscriptions` | boolean | Used to determine whether items can be assigned as add-ons to individual subscriptions. If `true`, items can be assigned as add-ons to indiv |
| `dunning_campaign_id` | string | Unique ID to identify a dunning campaign. Used to specify if a non-default dunning campaign should be assigned to this plan. For sites witho |
| `created_at` | string (date-time) |  |
| `updated_at` | string (date-time) |  |
| `deleted_at` | string (date-time) |  |

### `coupons` schema

| Field | Type | Description |
|---|---|---|
| `id` | string |  |
| `object` | string |  |
| `code` | string | The code the customer enters to redeem the coupon. |
| `name` | string | The internal name for the coupon. |
| `state` | string (enum: expired, maxed_out, redeemable) | Indicates if the coupon is redeemable, and if it is not, why. |
| `max_redemptions` | integer | A maximum number of redemptions for the coupon. The coupon will expire when it hits its maximum redemptions. |
| `max_redemptions_per_account` | integer | Redemptions per account is the number of times a specific account can redeem the coupon. Set redemptions per account to `1` if you want to k |
| `unique_coupon_codes_count` | integer | When this number reaches `max_redemptions` the coupon will no longer be redeemable. |
| `unique_code_template` | string | On a bulk coupon, the template from which unique coupon codes are generated. |
| `unique_coupon_code` | object | Will be populated when the Coupon being returned is a `UniqueCouponCode`. |
| `duration` | string (enum: forever, single_use, temporal, billing_periods) | - "single_use" coupons applies to the first invoice only. - "temporal" coupons will apply to invoices for the duration determined by the `te |
| `temporal_amount` | integer | If `duration` is "temporal" than `temporal_amount` is an integer which is multiplied by `temporal_unit` to define the duration that the coup |
| `temporal_unit` | string (enum: day, month, week, year, billing_period) | If `duration` is "temporal" than `temporal_unit` is multiplied by `temporal_amount` to define the duration that the coupon will be applied t |
| `free_trial_unit` | string (enum: day, month, week, billing_period) | Description of the unit of time the coupon is for. Used with `free_trial_amount` to determine the duration of time the coupon is for. |
| `free_trial_amount` | integer | Sets the duration of time the `free_trial_unit` is for. |
| `applies_to_all_plans` | boolean | The coupon is valid for all plans if true. If false then `plans` will list the applicable plans. |
| `applies_to_all_items` | boolean | The coupon is valid for all items if true. If false then `items` will list the applicable items. |
| `applies_to_non_plan_charges` | boolean | The coupon is valid for one-time, non-plan charges if true. |
| `plans` | array of object (PlanMini) | A list of plans for which this coupon applies. This will be `null` if `applies_to_all_plans=true`. |
| `items` | array of object (ItemMini) | A list of items for which this coupon applies. This will be `null` if `applies_to_all_items=true`. |
| `redemption_resource` | string (enum: account, subscription) | Whether the discount is for all eligible charges on the account, or only a specific subscription. |
| `discount` | object (CouponDiscount) |  |
| `discount_application_mode` | string (enum: full_amount, draw_down) | How the discount applies over the life of a redemption. |
| `discount_periods` | integer | Number of discount periods for draw-down application mode with a time-limited duration. Required when discount_application_mode is draw_down |
| `coupon_type` | string (enum: bulk, single_code) | Whether the coupon is "single_code" or "bulk". Bulk coupons will require a `unique_code_template` and will generate unique codes through the |
| `hosted_page_description` | string | This description will show up when a customer redeems a coupon on your Hosted Payment Pages, or if you choose to show the description on you |
| `invoice_description` | string | Description of the coupon on the invoice. |
| `redeem_by` | string (date-time) | The date and time the coupon will expire and can no longer be redeemed. Time is always 11:59:59, the end-of-day Pacific time. Null for bulk  |
| `redeem_by_interval_unit` | string (enum: day, week, month, year) | For a bulk coupon with a relative redeem-by, the unit of the interval after which each generated unique code expires. Null unless the coupon |
| `redeem_by_interval_amount` | integer | For a bulk coupon with a relative redeem-by, the number of redeem_by_interval_unit intervals after a code's generation that it remains redee |
| `created_at` | string (date-time) |  |
| `updated_at` | string (date-time) |  |
| `expired_at` | string (date-time) | The date and time the coupon was expired early or reached its `max_redemptions`. |

### Expanded nested objects

##### `AccountMini`

| Field | Type | Description |
|---|---|---|
| `id` | string |  |
| `object` | string |  |
| `code` | string | The unique identifier of the account. |
| `email` | string (email) | The email address used for communicating with this customer. |
| `first_name` | string |  |
| `last_name` | string |  |
| `company` | string |  |
| `parent_account_id` | string |  |
| `bill_to` | string |  |
| `dunning_campaign_id` | string | Unique ID to identify a dunning campaign. Used to specify if a non-default dunning campaign should be assigned to this account. For sites wi |

##### `PlanMini`

| Field | Type | Description |
|---|---|---|
| `id` | string |  |
| `object` | string |  |
| `code` | object (PlanCode) |  |
| `name` | object (PlanName) |  |

##### `CouponDiscount`

| Field | Type | Description |
|---|---|---|
| `type` | string (enum: fixed, free_trial, percent) |  |
| `percent` | integer | This is only present when `type=percent`. |
| `currencies` | array of object (CouponDiscountPricing) | This is only present when `type=fixed`. |
| `trial` | object | This is only present when `type=free_trial`. |

## **Get Object Primary Keys**

There is no API to discover primary keys; they are static. Every object in scope has a server-generated opaque string `id` (e.g. `dmxqvk9a5r43`) that is unique per site and stable.

| Table | Primary key | Notes |
|---|---|---|
| `accounts` | `id` | `code` is also unique and user-supplied but can differ in meaning; use `id`. |
| `subscriptions` | `id` | `uuid` is an alternate unique identifier. |
| `invoices` | `id` | `number` is unique per site (or per country with Country Invoice Sequencing). |
| `transactions` | `id` | `uuid` is an alternate unique identifier. |
| `plans` | `id` | `code` is unique among live plans. |
| `coupons` | `id` | `code` is unique among live coupons. |

The reference connector's manifest uses `primary_key: [id]` for its accounts stream (confirmed in the manifest; the other streams use the same convention).

## **Object's ingestion type**

| Table | Ingestion type | Cursor | Rationale |
|---|---|---|---|
| `accounts` | `cdc` | `updated_at` | Supports `sort=updated_at` + `begin_time`/`end_time`. Closed accounts remain listed with `state=inactive` and `deleted_at` set (soft delete), so there is no separate delete feed. |
| `subscriptions` | `cdc` | `updated_at` | Terminal states (`canceled`, `expired`) are kept as states; no hard deletes. |
| `invoices` | `cdc` | `updated_at` | Invoices are never hard-deleted; `voided` / `failed` are states. |
| `transactions` | `cdc` | `updated_at` | Rows change after creation (e.g. `pending` -> `success`/`declined`, refunds, voids), so `append` would miss updates. |
| `plans` | `cdc` | `updated_at` | Soft delete via `state=inactive` and `deleted_at`. |
| `coupons` | `cdc` | `updated_at` | Soft end of life via `state` (`expired`, `maxed_out`) and `expired_at`. |

`cdc_with_deletes` is **not** applicable: Recurly's v2021-02-25 API has no endpoint that lists hard-deleted records, and none of the six objects is hard-deleted from list results as far as the docs and the reference connector indicate. Decision: `plans` is ingested as `cdc` and relies on the spec's `state` filter (`active`/`inactive`), which implies that an unfiltered list returns inactive plans too; the connector sends no `state` filter, so deactivated plans arrive as updates with `state=inactive` and `deleted_at` set. `coupons` has no state filter and exposes `state` (`expired`, `maxed_out`, `redeemable`) and `expired_at` on every record, so it is handled the same way.

## **Read API for Data Retrieval**

### Endpoint and common parameters

`GET {base}/{resource}` where `resource` is one of `accounts`, `subscriptions`, `invoices`, `transactions`, `plans`, `coupons`. All six share the same pagination envelope and these query parameters (from the official OpenAPI spec):

| Parameter | Type | Default | Description |
|---|---|---|---|
| `limit` | integer 1-200 | 20 | Page size. Use 200. |
| `order` | `asc` \| `desc` | `desc` | Sort direction. Use `asc` for incremental reads. |
| `sort` | `created_at` \| `updated_at` | `created_at` | Field used for sorting **and** for `begin_time`/`end_time` filtering. Use `updated_at`. The spec warns that descending `updated_at` order lets updated records move behind the cursor and can lose records. |
| `begin_time` | ISO 8601 datetime | none | Inclusive lower bound on the `sort` field. A timestamp with no timezone is interpreted as UTC. |
| `end_time` | ISO 8601 datetime | none | Inclusive upper bound on the `sort` field. |
| `ids` | comma-separated list (max 200) | none | Fetch specific records. **Cannot be combined** with `limit`, `order`, `sort`, `begin_time`, `end_time`; unknown IDs are silently ignored; arbitrary order; no pagination. Not for sync. |

Per-table extra filters (all optional; not needed for a full sync):

| Table | Extra parameter | Allowed values |
|---|---|---|
| `accounts` | `email` (exact match; blank matches null and empty emails) | string |
| `accounts` | `subscriber` | boolean (has a subscription in `active`, `canceled` or `future` state) |
| `accounts` | `past_due` | `true` |
| `subscriptions` | `state` | `active`, `canceled`, `expired`, `future`, `in_trial`, `live` |
| `invoices` | `state` | `pending`, `processing`, `past_due`, `paid`, `failed`, `open`, `closed`, `voided` |
| `invoices` | `type` | `charge`, `credit`, `legacy`, `non-legacy` |
| `transactions` | `type` | `authorization`, `capture`, `payment`, `purchase`, `refund`, `verify` (`payment` returns both `purchase` and `capture`) |
| `transactions` | `success` | `true` |
| `plans` | `state` | `active`, `inactive` |
| `coupons` | none beyond the common set | |

The spec shows a `redeemed` filter type (`FilterRedeemedEnum`) but it is not attached to `/coupons`; do not use it. Without a `state` filter, results are not restricted by state, so a full-sync connector should send none of these filters.

### Pagination

Cursor-style, following the server-provided link:

1. Request the first page with `limit=200&sort=updated_at&order=asc&begin_time=<cursor>&end_time=<now>`.
2. Response: `{"object":"list","has_more":bool,"next":"<path or URL>","data":[...]}`.
3. While `has_more` is `true`, request the `next` value as given (it carries the opaque cursor and echoes the original filters). Stop when `has_more` is `false`. The reference connector does exactly this (`RequestPath` token from `response.next`, stop when `has_more is false`, page size 200).
4. Do not build your own `cursor` parameter, and do not mutate the `next` query.

Spec notes on `next`: field description says "Path to subsequent page of results"; the narrative says "A URL". Handle both forms.

### Incremental strategy

- Cursor field: `updated_at` (present on all six objects). Request `sort=updated_at&order=asc` so records arrive in cursor order.
- Store as offset the max `updated_at` seen. On the next run use `begin_time = stored offset` (inclusive, so the boundary record(s) are re-read; dedupe by `id` via upsert on the primary key).
- Safety lookback: `begin_time` is inclusive and `updated_at` is second-granular as exposed in the reference connector (`cursor_granularity: PT1S`), so re-reading the boundary second is required; a small additional lookback (e.g. a few minutes) is advisable because records can be updated while a sync runs. Duplicates are harmless with upserts.
- Initial load: no `begin_time` (or a user-supplied `start_date`). The reference connector defaults to the last 5 years (`now - P5Y`) when no begin_time is set; for a full historical load omit `begin_time`.
- Windowing: the reference connector splits the range into steps (default 30 days for accounts via `accounts_step_days`) with `begin_time`/`end_time` per window. This is an optimisation for huge sites, not a requirement; `end_time` can be set to the sync start time to give a stable upper bound so records updated mid-sync are picked up next run.
- Deletes: none to fetch (see ingestion type). Soft-delete info is carried in `state` / `deleted_at` / `expired_at`.
- Counting: `HEAD /{resource}` with the same filters returns the `Recurly-Total-Records` header (no body). Useful for validation.

Example request and (abridged) response:

```bash
curl -s -u "$RECURLY_API_KEY:" -H "Accept: application/vnd.recurly.v2021-02-25" \
  "https://v3.recurly.com/transactions?limit=200&sort=updated_at&order=asc&begin_time=2024-01-01T00:00:00Z&end_time=2024-02-01T00:00:00Z"
```

```json
{ "object": "list", "has_more": false, "next": null,
  "data": [ { "id": "...", "object": "transaction", "type": "purchase", "status": "success",
              "amount": 49.0, "currency": "USD", "updated_at": "2024-01-05T12:34:56Z" } ] }
```

(Illustrative; field names are from the official schema, values are made up.)

### Get-by-id endpoints

`GET /accounts/{account_id}`, `/subscriptions/{subscription_id}`, `/invoices/{invoice_id}`, `/transactions/{transaction_id}`, `/plans/{plan_id}`, `/coupons/{coupon_id}` return a single object with the same fields as the list item. IDs may be given as the bare ID or with a prefix (`code-`, `uuid-`, `number-`); the spec text for plans says "For ID no prefix is used e.g. `e28zov4fw0v2`. For code use prefix `code-`". Not needed for a list-based sync.

### Rate limits

- Official: sandbox sites 400 requests/min (all methods count); production sites 1,000 requests/min (only GET counts), computed over a **sliding 5-minute window**. Exceeding returns `429 Too Many Requests`.
- Headers: `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset` (epoch seconds when the count resets).
- the reference connector's `api_budget` uses 5000 per 5 minutes (production) and 2000 per 5 minutes (sandbox), which matches 1,000/min and 400/min averaged over the window.
- Connector guidance: send `limit=200`, read the remaining header, on `429` sleep until `X-RateLimit-Reset`, then retry. Retry `5xx` with backoff.
- Gated features: the reference connector's manifest ignores error responses with `error.type == "missing_feature"` for streams the site does not have enabled. None of the six in-scope tables is documented as feature gated, but the connector should treat that error type as "table unavailable" rather than a failure. (From the the reference connector manifest only; not seen in official docs.)

## **Field Type Mapping**

| Recurly / OpenAPI type | Spark type | Notes |
|---|---|---|
| `string` | `StringType` | IDs are opaque strings. |
| `string` + `format: date-time` | `TimestampType` | ISO 8601 UTC, e.g. `2024-01-05T12:34:56Z`. Parse as UTC. |
| `string` enum | `StringType` | Values listed in the schema tables; keep unknown values rather than failing (enums gain values over time). |
| `string` + `format: email` | `StringType` | |
| `integer` | `LongType` | |
| `number` + `format: float` | `DoubleType` | Monetary amounts are JSON numbers in the currency's major unit. Using `DecimalType` is an option; `DoubleType` matches the spec's `float`. TBD: precision for amounts needing exact decimals; the spec gives none. |
| `boolean` | `BooleanType` | |
| `object` (nested) | `StructType` | Keep nested structs permissive, or serialise to a JSON string for deep/rarely used ones (`gateway_response_values`, `action_result`, `next_action`, `custom_fields`). |
| `array` | `ArrayType` | e.g. `shipping_addresses`, `add_ons`, `line_items`, `coupon_redemptions`. |
| Nullable fields | | Most fields can be `null`. Absent fields are possible. |

Special behaviours:
- Fields marked as plan/feature dependent (e.g. `override_business_entity_id`, `invoice_template_id`, `business_entity_id`, `dunning_campaign_id`) are `null` when the feature is off.
- `invoices.line_items` and `invoices.transactions` are embedded in the invoice list response; `has_more_line_items=true` means the embedded list is truncated and `GET /invoices/{id}/line_items` is needed (deferred).
- `plans.code` and `plans.name` are typed as `PlanCode` / `PlanName` wrapper schemas in the spec but are plain strings in responses (assumed; TBD verify against a live response). `plans.currencies` is only present when `pricing_model = fixed`.
- Embedded sensitive data: `transactions` carry gateway references, `ip_address_v4`, `payment_method` and billing address; `accounts` carry contact data and `hosted_login_token`. These are PII/secrets. Consider excluding `hosted_login_token` from ingestion.

## **Known Quirks**

- Missing/incorrect `Accept` header returns `406`.
- `begin_time`/`end_time` filter on the field chosen by `sort`; if you sort by `created_at` they filter `created_at`.
- Descending `updated_at` ordering with pagination can skip records; always ascending.
- `ids` cannot be combined with any other filter or ordering.
- Other auth options (Recurly partner OAuth) exist but are not used.
- EU-data-center sites must use `https://v3.eu.recurly.com`.

## **Deferred Tables**

Not in this batch; each needs either a different path shape or parent partitioning:

| Table | Endpoint | Why deferred |
|---|---|---|
| `line_items` | `GET /line_items` | Large volume; also embedded in `invoices`. Has extra filters (`original`, `state`, `type`). |
| `account_coupon_redemptions`, `account_notes`, `billing_infos`, `shipping_addresses`, `account_acquisition` | `/accounts/{id}/...` | Child of accounts (per-account partitioning, many requests). The reference connector implements via substream partitioning. |
| `subscription_changes`, `usage`, `add_ons` | `/subscriptions/{id}/...`, `/plans/{id}/add_ons` | Child endpoints. |
| `credit_payments`, `unique_coupon_codes`, `export_dates` and others | various | Child or special-purpose. |
| `items`, `measured_units`, `price_segments`, `shipping_methods`, `dunning_campaigns`, `business_entities`, `gift_cards` | top-level | Smaller or feature-gated configuration objects. |

## **Sources and References**

## Research Log

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|---|---|---|---|---|
| Official API spec (OpenAPI v2021-02-25) | https://raw.githubusercontent.com/recurly/recurly-client-python/master/openapi/api.yaml | 2026-12-12 | Highest | Auth (HTTP basic), base URLs (US/EU), Accept header and versioning, list endpoints and all query parameters/enums, pagination envelope, rate limits, every schema field |
| Official developer docs | https://recurly.com/developers/api/v2021-02-25/index.html | 2026-12-12 | High | Docs site is a JS app; the page served only the shell, so content was taken from the OpenAPI spec above, which the site is generated from |
| Reference OSS connector manifest (declarative `source-recurly`, v2.1.1; URL recorded in the run directory research notes) | n/a (repo policy: vendor names/URLs not kept in repo files) | 2026-12-12 | High | `sort=updated_at&order=asc`, `updated_at` cursor, `begin_time`/`end_time` windows, `next`/`has_more` pagination with `limit=200`, `primary_key: id`, rate budget (5000 per 5 min prod, 2000 sandbox), `missing_feature` handling, 5-year default start |
| Reference OSS connector metadata | n/a (see run directory notes) | 2026-12-12 | Medium | Version 2.1.1, suggested streams (accounts, subscriptions, invoices, transactions, line_items, plans), allowed host |

Conflicts and priorities: the official OpenAPI spec was preferred over the reference connector throughout. The two agree on pagination, ordering and rate limits (the reference connector's 5000 per 5 minutes equals 1,000/min over the window). Not independently verified against a live site: soft-delete visibility for plans/coupons, exact `next` format, wrapper types for `plans.code`/`plans.name`. These are marked `TBD`.
