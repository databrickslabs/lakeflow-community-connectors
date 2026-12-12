# **Chargebee API Documentation**

Scope of this document: the Chargebee Billing REST API v2, READ operations only, for the tables `customers`, `subscriptions`, `invoices`, `transactions`, `credit_notes`, `item_prices`. All six share the same API pattern (same auth, pagination, filter operators, response envelope), so they are researched in one pass.

## **Authorization**

- Preferred (and only documented) method: **HTTP Basic authentication**. The username is the Chargebee **API key**; the password is **empty**. Keys are created in the Chargebee admin console (Settings > Configure Chargebee > API Keys); a read-only key is sufficient for this connector. Test-site and live-site keys differ.
- Connector configuration parameters:
  - `site` – the site sub-domain (e.g. `acme` for `acme.chargebee.com`); it forms the base URL `https://{site}.chargebee.com/api/v2`.
  - `site_api_key` – the API key (secret).
  - `start_date` – ISO-8601 UTC timestamp; data updated before it is not read on the initial sync (converted to epoch seconds).
  - `product_catalog` (optional, `1.0` | `2.0`, default `2.0`) – see Known Quirks.
- Example (curl `-u` sends `Authorization: Basic base64("<api_key>:")`):

```bash
curl -s -u "$CHARGEBEE_API_KEY:" \
  "https://$SITE.chargebee.com/api/v2/customers?limit=1"
```

- Alternatives (not used): none are documented for the Billing API besides API keys.

## **Object List**

The object list is **static**. Each object has a list endpoint `GET /api/v2/{resource}` and a retrieve endpoint `GET /api/v2/{resource}/{id}`.

| Table | List endpoint | Retrieve endpoint | Response envelope key |
|---|---|---|---|
| customers | `/customers` | `/customers/{customer-id}` | `list[].customer` |
| subscriptions | `/subscriptions` | `/subscriptions/{subscription-id}` | `list[].subscription` |
| invoices | `/invoices` | `/invoices/{invoice-id}` | `list[].invoice` |
| transactions | `/transactions` | `/transactions/{transaction-id}` | `list[].transaction` |
| credit_notes | `/credit_notes` | `/credit_notes/{credit-note-id}` | `list[].credit_note` |
| item_prices | `/item_prices` | `/item_prices/{item-price-id}` | `list[].item_price` |

No parent/child layering: all six are top-level resources. (Line items, addons, contacts, etc. are nested arrays inside the parent record, not separate endpoints for this scope.)

## **Object Schema**

There is no schema-discovery API; schemas are static (Chargebee API object reference). A list response looks like:

```json
{
  "list": [ { "customer": { "id": "cust_1", "first_name": "A", "updated_at": 1700000000, "deleted": false, "...": "..." } } ],
  "next_offset": "[\"1700000000000\",\"123456\"]"
}
```

Each record is `list[i].<resource>` (flatten the envelope). `next_offset` is absent on the last page. All timestamps are **Unix epoch seconds** (integer). All monetary amounts are integers in the smallest currency unit (cents) unless the field name ends in `_in_decimal` (string). Nested objects/arrays are kept as struct/array columns. Every field below is nullable.

### customers (object `customer`)
Scalars: `id` string; `object` string; `first_name`, `last_name`, `email`, `phone`, `company` string; `auto_collection` string; `net_term_days` int; `allow_direct_debit` bool; `created_at`, `updated_at` int (epoch s); `created_from_ip` string; `taxability` string; `entity_code`, `exempt_number` string; `vat_number`, `vat_number_prefix`, `vat_number_status` string; `vat_number_validated_time` int; `is_location_valid` bool; `registered_for_gst` bool; `business_customer_without_vat_number` bool; `customer_type` string; `client_profile_id` string; `locale` string; `invoice_notes` string; `preferred_currency_code` string; `promotional_credits`, `refundable_credits`, `excess_payments`, `unbilled_charges`, `mrr` int; `billing_date` int; `billing_month` int; `billing_date_mode` string; `billing_day_of_week` string; `billing_day_of_week_mode` string; `pii_cleared` string; `fraud_flag` string; `card_status` string; `primary_payment_source_id`, `backup_payment_source_id` string; `offline_payment_method` string; `auto_close_invoices` bool; `consolidated_invoicing` bool; `use_default_hierarchy_settings` bool; `channel` string; `business_entity_id` string; `resource_version` int; `deleted` bool.
Structs: `billing_address` {first_name,last_name,email,company,phone,line1,line2,line3,city,state_code,state,country,zip,validation_status,object}; `payment_method` {object,type,reference_id,gateway,gateway_account_id,status}; `relationship` {parent_id,payment_owner_id,invoice_owner_id}; `parent_account_access` and `child_account_access` {portal_edit_child_subscriptions,portal_download_child_invoices,send_subscription_emails,send_invoice_emails,send_payment_emails}; `meta_data` (free-form JSON object).
Arrays: `balances[]` {object,promotional_credits,excess_payments,refundable_credits,unbilled_charges,currency_code,balance_currency_code}; `contacts[]` {id,first_name,last_name,email,phone,label,enabled,send_account_email,send_billing_email,object}; `referral_urls[]` {external_customer_id,referral_sharing_url,created_at,updated_at,referral_campaign_id,referral_account_id,referral_external_campaign_id,referral_system}; `exemption_details[]`; `tax_providers_fields[]`; `custom_fields[]` {name,value} (custom fields `cf_*` are returned as extra top-level keys, TBD: exact shape for dynamic `cf_` keys; the reference connector models them as a `custom_fields` array).

### subscriptions (object `subscription`)
Scalars: `id`, `object`, `customer_id` string; `status` string (future, in_trial, active, non_renewing, paused, cancelled, transferred); `currency_code`, `base_currency_code` string; `exchange_rate` number; `billing_period` int; `billing_period_unit` string; `remaining_billing_cycles` int; `plan_id` string, `plan_quantity`, `plan_unit_price`, `plan_amount`, `plan_free_quantity` int and their `*_in_decimal` string variants; `setup_fee` int; `trial_start`, `trial_end`, `current_term_start`, `current_term_end`, `next_billing_at`, `created_at`, `started_at`, `activated_at`, `cancelled_at`, `cancel_schedule_created_at`, `pause_date`, `resume_date`, `start_date`, `due_since`, `updated_at` int (epoch s); `trial_end_action`, `cancel_reason`, `cancel_reason_code` string; `free_period` int, `free_period_unit` string; `contract_term_billing_cycle_on_renewal` int; `mrr`, `total_dues`, `due_invoices_count` int; `has_scheduled_changes`, `has_scheduled_advance_invoices` bool; `create_pending_invoices`, `auto_close_invoices`, `override_relationship`, `deleted` bool; `auto_collection`, `po_number`, `coupon`, `payment_source_id`, `invoice_notes`, `offline_payment_method`, `affiliate_token`, `created_from_ip`, `gift_id`, `channel`, `business_entity_id` string; `resource_version` int.
Structs: `shipping_address` (address fields as above); `referral_info` {referral_code,coupon_code,referral_id,external_reference_id,reward_status,referral_system,account_id,campaign_id,external_campaign_id,friend_offer_type,referrer_reward_type,notify_referral_system,destination_url,post_purchase_widget_enabled}; `contract_term` {id,status,contract_start,contract_end,billing_cycle,total_contract_value,action_at_term_end,cancellation_cutoff_period,created_at,subscription_id,remaining_billing_cycles}; `meta_data`/`metadata` (JSON object).
Arrays: `subscription_items[]` {item_price_id,item_type,quantity,quantity_in_decimal,unit_price,unit_price_in_decimal,amount,amount_in_decimal,free_quantity,free_quantity_in_decimal,trial_end,billing_cycles,service_period_days,charge_on_event,charge_once,charge_on_option,object}; `item_tiers[]` {item_price_id,starting_unit,ending_unit,price,starting_unit_in_decimal,ending_unit_in_decimal,price_in_decimal,object}; `charged_items[]` {item_price_id,last_charged_at,object}; `addons[]` {id,quantity,unit_price,amount,trial_end,remaining_billing_cycles,quantity_in_decimal,unit_price_in_decimal,amount_in_decimal}; `event_based_addons[]` {id,quantity,unit_price,service_period_in_days,on_event,charge_once,quantity_in_decimal,unit_price_in_decimal}; `charged_event_based_addons[]` {id,last_charged_at}; `coupons[]` {coupon_id,apply_till,applied_count,coupon_code,object}; `discounts[]` {id,invoice_name,type,percentage,amount,currency_code,duration_type,period,period_unit,included_in_mrr,apply_on,item_price_id,created_at,apply_till,applied_count,coupon_id,index}; `custom_fields[]`.

### invoices (object `invoice`)
Scalars: `id`, `object`, `customer_id`, `subscription_id` string; `recurring`, `first_invoice`, `is_digital`, `is_gifted`, `has_advance_charges`, `term_finalized`, `deleted` bool; `status` string (paid, posted, payment_due, not_paid, voided, pending); `price_type` string; `date`, `due_date`, `net_term_days`, `paid_at`, `voided_at`, `generated_at`, `expected_payment_date`, `next_retry_at`, `updated_at` int (epoch s except `net_term_days`); `total`, `amount_paid`, `amount_adjusted`, `write_off_amount`, `credits_applied`, `amount_due`, `new_sales_amount`, `sub_total`, `tax`, `amount_to_collect`, `round_off_amount` int; `total_in_local_currency`, `sub_total_in_local_currency` int; `currency_code`, `base_currency_code`, `local_currency_code` string; `exchange_rate`, `local_currency_exchange_rate` number; `po_number`, `vat_number`, `vat_number_prefix`, `tax_category`, `void_reason_code`, `dunning_status`, `payment_owner`, `channel`, `business_entity_id` string; `resource_version` int.
Structs: `billing_address`, `shipping_address` (address fields); `statement_descriptor` {id,descriptor,additional_info}; `einvoice` {id,reference_number,status,message}.
Arrays: `line_items[]` {id,subscription_id,date_from,date_to,unit_amount,quantity,amount,pricing_model,is_taxed,tax_amount,tax_rate,unit_amount_in_decimal,quantity_in_decimal,amount_in_decimal,discount_amount,item_level_discount_amount,metered,percentage,reference_line_item_id,description,entity_description,entity_type,tax_exempt_reason,entity_id,customer_id,object}; `line_item_tiers[]` (starting_unit,ending_unit,quantity_used,unit_amount, `*_in_decimal`,line_item_id,object); `line_item_discounts[]` {line_item_id,discount_type,coupon_id,entity_id,discount_amount,object}; `line_item_taxes[]` {line_item_id,tax_name,tax_rate,date_from,date_to,is_partial_tax_applied,is_non_compliance_tax,taxable_amount,tax_amount,tax_juris_type,tax_juris_name,tax_juris_code,tax_amount_in_local_currency,local_currency_code,prorated_taxable_amount}; `discounts[]` {amount,description,entity_type,discount_type,entity_id,coupon_set_code,discount_percentage,object}; `taxes[]` {name,amount,description}; `linked_payments[]` {txn_id,applied_amount,applied_at,txn_status,txn_date,txn_amount}; `applied_credits[]` {cn_id,applied_amount,applied_at,cn_reason_code,cn_create_reason_code,cn_date,cn_status}; `adjustment_credit_notes[]` and `issued_credit_notes[]` {cn_id,cn_reason_code,cn_create_reason_code,cn_date,cn_total,cn_status}; `linked_orders[]` {id,document_number,status,order_type,reference_id,fulfillment_status,batch_id,created_at}; `linked_taxes_withheld[]` {id,amount,description,date,reference_number}; `dunning_attempts[]` {attempt,transaction_id,dunning_type,created_at,txn_status,txn_amount}; `notes[]` {entity_type,note,entity_id}; `custom_fields[]`.

### transactions (object `transaction`)
Scalars: `id`, `object`, `customer_id`, `subscription_id`, `payment_source_id` string; `gateway`, `gateway_account_id` string; `payment_method` string; `reference_number`, `refrence_number` (sic – misspelled variant seen in the reference connector schema; official field is `reference_number`) string; `type` string (authorization, payment, refund, payment_reversal); `status` string (in_progress, success, voided, failure, timeout, needs_attention); `date`, `settled_at`, `voided_at`, `txn_date`, `updated_at` int (epoch s); `amount`, `amount_unused`, `amount_capturable`, `txn_amount` int; `currency_code`, `base_currency_code` string; `exchange_rate` number; `id_at_gateway`, `iin`, `last4`, `masked_card_number`, `merchant_reference_id`, `reference_transaction_id`, `refunded_txn_id`, `reference_authorization_id`, `reversal_transaction_id`, `authorization_reason`, `initiator_type` string; `three_d_secure`, `deleted` bool; `error_code`, `error_text`, `error_detail`, `fraud_flag`, `fraud_reason`, `payment_method_details` string; credit-note shadow fields `cn_*`: `cn_reference_invoice_id`, `cn_create_reason_code`, `cn_status` string, `cn_date`, `cn_total` int; `business_entity_id` string; `resource_version` int.
Arrays: `linked_invoices[]` {invoice_id,applied_amount,applied_at,invoice_date,invoice_total,invoice_status}; `linked_credit_notes[]` {cn_id,applied_amount,applied_at,cn_reason_code}; `linked_refunds[]` {txn_id,txn_status}; `linked_payments[]` {id,status}; `custom_fields[]`.

### credit_notes (object `credit_note`)
Scalars: `id`, `object`, `customer_id`, `subscription_id`, `reference_invoice_id` string; `type` string (adjustment, refundable, store); `reason_code`, `create_reason_code` string; `status` string (adjusted, refund_due, refunded, voided); `vat_number`, `vat_number_prefix` string; `date`, `refunded_at`, `voided_at`, `generated_at`, `updated_at` int (epoch s); `price_type` string; `currency_code`, `base_currency_code`, `local_currency_code` string; `exchange_rate` number; `total`, `amount_allocated`, `amount_refunded`, `amount_available`, `sub_total`, `round_off_amount`, `fractional_correction`, `total_in_local_currency`, `sub_total_in_local_currency` int; `is_vat_moss_registered`, `is_digital`, `deleted` bool; `customer_notes`, `channel`, `business_entity_id` string; `resource_version` int.
Structs: `billing_address`, `shipping_address`.
Arrays: `line_items[]` (same shape as invoice line items, plus reference_line_item_id), `line_item_tiers[]`, `line_item_discounts[]` {line_item_id,discount_type,entity_id,discount_amount}, `line_item_taxes[]`, `discounts[]` {amount,description,entity_type,entity_id}, `taxes[]` {name,amount,description}, `linked_refunds[]` {txn_id,applied_amount,applied_at,txn_status,txn_date,txn_amount,refund_reason_code}, `linked_tax_withheld_refunds[]` {id,amount,description,date,reference_number}, `allocations[]` {invoice_id,allocated_amount,allocated_at,invoice_date,invoice_status}, `custom_fields[]`. (a reference connector's schema spells one nested key `local_currency-code` in `line_item_taxes`; official name is `local_currency_code`.)

### item_prices (object `item_price`; Product Catalog 2.0 only)
Scalars: `id`, `object`, `name`, `item_family_id`, `item_id` string; `item_type` string (plan, addon, charge); `description`, `external_name`, `invoice_notes` string; `status` string (active, archived, deleted); `pricing_model` string (flat_fee, per_unit, tiered, volume, stairstep); `price` int; `price_in_decimal` string; `period`, `trial_period`, `billing_cycles`, `shipping_period`, `free_quantity` int; `period_unit`, `trial_period_unit`, `shipping_period_unit`, `trial_end_action` string; `free_quantity_in_decimal` string; `currency_code` string; `is_taxable`, `show_description_in_invoices`, `show_description_in_quotes` bool; `channel` string; `created_at`, `updated_at`, `archived_at` int (epoch s); `resource_version` int.
Structs: `accounting_detail` {sku,accounting_code,accounting_category1..4}; `tax_detail` {tax_profile_id,avalara_sale_type,avalara_transaction_type,avalara_service_type,avalara_tax_code,taxjar_product_code}; `metadata` (JSON object).
Arrays: `tiers[]` {starting_unit,ending_unit,price}; `custom_fields[]`. (Official docs also list `tiers[].starting_unit_in_decimal/ending_unit_in_decimal/price_in_decimal`, `usage_calculation`, `show_description_*`, `tax_detail`; the reference connector schema is the field list above. TBD: confirm remaining decimal tier fields against a live response.)

## **Get Object Primary Keys**

No API. Static: primary key is `id` (string) for all six tables. `id` is unique within a site. Example: `GET /api/v2/customers/{id}` returns `{ "customer": {...} }`.

## **Object's ingestion type**

| Table | Type | Cursor | Notes |
|---|---|---|---|
| customers | `cdc_with_deletes` | `updated_at` | `include_deleted=true` returns deleted rows with `deleted=true` |
| subscriptions | `cdc_with_deletes` | `updated_at` | same |
| invoices | `cdc_with_deletes` | `updated_at` | same |
| transactions | `cdc_with_deletes` | `updated_at` | same |
| credit_notes | `cdc_with_deletes` | `updated_at` | same; but see sort quirk |
| item_prices | `cdc` | `updated_at` | list docs do not document `include_deleted`; removal is represented by `status` = `archived`/`deleted` (an upsert). |

Deletes are soft-delete flags inside the same feed (not a separate endpoint), so they arrive as upserts with `deleted=true`.

## **Read API for Data Retrieval**

- Method/URL: `GET https://{site}.chargebee.com/api/v2/{resource}` (all resources in the table above). Auth as above.
- Common query parameters:
  - `limit` int, default 10, min 1, max **100** – use 100.
  - `offset` string (max 1000 chars) – opaque; always set to the `next_offset` of the previous response. Do not construct it.
  - `include_deleted` bool, default false – documented for customers, subscriptions, invoices, transactions, credit_notes (not documented for item_prices).
  - `sort_by[asc|desc]=<attr>` – supported attributes per docs: customers `created_at, updated_at`; subscriptions `created_at, updated_at`; invoices `date, updated_at`; transactions `date, updated_at`; credit_notes **`date` only**; item_prices `name, id, updated_at`. (Without sort_by the default order is by creation date descending for item_prices.)
  - `updated_at[after|before|on|between]=<epoch seconds>` – all six tables. `between` takes `[start,end]`. Chargebee advises using `sort_by[asc]=updated_at` together with an `updated_at` filter for faster responses.
- Incremental read strategy:
  1. First run: lower bound = `start_date` (epoch s). Later runs: lower bound = max `updated_at` seen (persisted offset).
  2. Request `updated_at[after]=<cursor>` (or `updated_at[between]=[cursor, now]`) with `sort_by[asc]=updated_at` (for credit_notes sort by `date`, see quirk), `include_deleted=true`, `limit=100`.
  3. Follow `next_offset` until it is absent. Capture `now` at the start of the run as an upper bound so the run terminates; store it / the max `updated_at` as the next cursor.
  4. `after` is strictly greater-than, so records sharing the cursor second can be missed if a write lands mid-run; use a small lookback (e.g. re-read from `cursor - 1` or a few seconds) and dedupe on `id`.
  5. The reference connector slices the window into time ranges using `updated_at[between]` (and omits the filter when the start is 0); this keeps each offset chain short because offsets for a large result set are only stable within a single query.
- Example request:

```bash
curl -s -u "$KEY:" -G "https://$SITE.chargebee.com/api/v2/invoices" \
  --data-urlencode "limit=100" --data-urlencode "include_deleted=true" \
  --data-urlencode "sort_by[asc]=updated_at" \
  --data-urlencode "updated_at[after]=1700000000"
```

- Example response (abridged): `{"list":[{"invoice":{"id":"INV-1","customer_id":"c1","status":"paid","total":1000,"updated_at":1700000100,"deleted":false}}],"next_offset":"[\"1700000100000\",\"42\"]"}`
- Snapshot fallback: omit the `updated_at` filter.
- Single-record read: `GET /api/v2/{resource}/{id}`; not needed for ingestion.
- Rate limits (official): per minute per site – Starter 150, Performance 1000, Enterprise (default) 3500, test sites 150; concurrency limit 50 concurrent GETs. Exceeded limits return HTTP 429 (and `lock_timeout` for concurrent updates to one resource) and may include a `Retry-After` header: wait that many seconds, otherwise exponential backoff with jitter. 503 `site_not_ready` is a transient maintenance error: retry. Keep a single worker by default (stay well under 150/min on Starter: with 100 rows/page that is ~15,000 rows/min).
- The list endpoints are labelled **"Eventually Consistent"** in the docs: very recent writes may not be visible immediately.

## **Field Type Mapping**

| Chargebee type | Spark type |
|---|---|
| string / enum | StringType |
| integer (counts, amounts in cents) | LongType |
| timestamp (UTC, epoch **seconds**, int) | LongType (raw epoch seconds); optionally convert to TimestampType in the connector – keep raw for cursor comparisons |
| `*_in_decimal` | StringType (arbitrary precision decimal string) |
| number (`exchange_rate`) | DoubleType |
| boolean | BooleanType |
| JSON object (`meta_data`, `metadata`) | StringType (JSON-serialized) or MapType; free-form |
| nested object (addresses, `payment_method`, …) | StructType |
| arrays of objects (`line_items`, `subscription_items`, …) | ArrayType(StructType) |
| `custom_fields` | ArrayType(StructType{name, value}); dynamic `cf_*` top-level keys are not part of the static schema (TBD) |

Notes: enumerations are returned as lowercase strings; all fields may be absent/null depending on site configuration and feature enablement, so every field must be nullable. Amounts are in the minor unit of `currency_code`.

## **Known Quirks / Deferred**

- **Credit-note sorting**: the credit_notes list only supports `sort_by=date` (not `updated_at`). The reference connector sorts by `date` and still filters on `updated_at[between]`. Because ordering is not by cursor, the connector should not advance the cursor until the window is fully read (use bounded `updated_at[between]` windows) and take the max `updated_at` over the whole window.
- **Product Catalog version**: `item_prices` exist only on Product Catalog 2.0 sites; on 1.0 sites the API returns `api_error_code=configuration_incompatible` (the reference connector ignores that error). Conversely `plan`/`addon` are 1.0-only (out of scope). `subscription` fields `plan_*`, `addons`, `event_based_addons` are populated on 1.0 sites; `subscription_items`, `item_tiers`, `charged_items` on 2.0 sites.
- Offsets are opaque and tied to the query; do not change filters between pages.
- Unknown typo field `refrence_number` appears in a reference connector's transaction schema; ignore it unless seen live.
- Alternative auth: none. Alternative read path: the Events API (`/events`, filter `occurred_at`) can detect changes but is out of scope.
- Hard-deleted resources that are no longer returned with `include_deleted` cannot be detected; TBD: retention of deleted rows.

## Sources and References

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|---|---|---|---|---|
| Official Docs | https://apidocs.chargebee.com/docs/api/auth.md | 2026-12-12 | High | Basic auth, API key as username |
| Official Docs | https://apidocs.chargebee.com/docs/api/error-handling.md | 2026-12-12 | High | Rate limits per plan, concurrency 50 GET, 429 + Retry-After |
| Official Docs | https://apidocs.chargebee.com/docs/api/getting-started.md | 2026-12-12 | High | `next_offset`/`offset`, limit max 100, epoch-second timestamps |
| Official Docs | https://apidocs.chargebee.com/docs/api/customers/list-customers | 2026-12-12 | High | limit/offset/include_deleted/sort_by/updated_at filter |
| Official Docs | https://apidocs.chargebee.com/docs/api/subscriptions/list-subscriptions | 2026-12-12 | High | same; updated_at filter + sort advice |
| Official Docs | https://apidocs.chargebee.com/docs/api/invoices/list-invoices | 2026-12-12 | High | sort_by date/updated_at; include_deleted |
| Official Docs | https://apidocs.chargebee.com/docs/api/transactions/list-transactions | 2026-12-12 | High | sort_by date/updated_at; include_deleted |
| Official Docs | https://apidocs.chargebee.com/docs/api/credit_notes/list-credit-notes | 2026-12-12 | High | sort_by only `date`; updated_at filter; include_deleted |
| Official Docs | https://apidocs.chargebee.com/docs/api/item_prices/list-item-prices | 2026-12-12 | High | no include_deleted; sort_by name/id/updated_at |
| Third-party reference connector manifest | (public open-source repository) | 2026-12-12 | Medium-High | Endpoints, `list.*.<resource>` extraction, offset pagination, updated_at cursor (epoch s), schemas, product-catalog handling, Retry-After backoff |

Conflict resolution: Official docs were prioritized for parameters. The reference connector sends `include_deleted=true` for item_prices, but the official list docs do not list it; treated as TBD (harmless to send per the reference connector, but not relied upon). Full field lists for nested objects came from a reference connector's schemas and the official object pages; official object pages are partly JS-rendered, so a few nested-field details are marked TBD above.

Note: example enum value lists in the schema section (e.g. `status` values) are indicative and not exhaustively verified against the official object pages; TBD: confirm against live data. Treat all enums as free-form strings.
