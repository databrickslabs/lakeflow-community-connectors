# **Braintree API Documentation**

Scope of this document (READ operations only): `transactions`, `refunds`, `disputes`, `customers`, `payment_methods`, `subscriptions`, `merchant_accounts`.

Braintree exposes two APIs that accept the same API-key credentials:

| API | Used for | Format |
|-----|----------|--------|
| **GraphQL API** (preferred) | `transactions`, `refunds`, `disputes`, `customers`, `payment_methods` | JSON, Relay cursor pagination |
| **Legacy gateway REST API** (the API behind the server SDKs) | `subscriptions`, `merchant_accounts` (no GraphQL equivalent, see Known Quirks) | XML (SDK default), page / id-batch pagination |

## **Authorization**

**Preferred (only) method: API keys (HTTP Basic).** Create an API key in the Braintree Control Panel (Settings > API). A key pair is `public_key` + `private_key`, scoped to a `merchant_id` and an environment (Sandbox or Production). Create a restricted, read-only key where possible (TBD: exact permission names for a read-only key are not documented in the sources reviewed; the Control Panel UI governs them).

Connector-stored parameters (all required unless noted):

| Parameter | Where it goes | Notes |
|-----------|---------------|-------|
| `merchant_id` | REST URL path `/merchants/{merchant_id}/...` (not needed by GraphQL) | Gateway-level merchant ID (not a merchant-account ID) |
| `public_key` | Basic-auth username | |
| `private_key` | Basic-auth password | secret |
| `environment` | selects host | `Sandbox` or `Production` (other open-source connectors also list `Development`, `Qa`; internal Braintree environments, not for customers) |
| `start_date` (optional) | initial cursor value | ISO-8601 UTC |

Hosts:

| Environment | GraphQL endpoint | REST base |
|-------------|------------------|-----------|
| Sandbox | `https://payments.sandbox.braintree-api.com/graphql` | `https://api.sandbox.braintreegateway.com:443/merchants/{merchant_id}` |
| Production | `https://payments.braintree-api.com/graphql` | `https://api.braintreegateway.com:443/merchants/{merchant_id}` |

Headers:
- GraphQL: `Authorization: Basic base64(public_key:private_key)`, `Braintree-Version: 2019-01-01` (documented in the GraphQL guides; the official Python SDK sends `2018-09-10`; decision: pin `Braintree-Version: 2019-01-01`, the version used by every example in the official guides, which also use the `transactions` query), `Content-Type: application/json`.
- REST: `Authorization: Basic base64(public_key:private_key)`, `X-ApiVersion: 6`, `Accept: application/xml`, `Content-Type: application/xml` (SDK sends XML; a reference open-source connector also sets `X-ApiVersion: 6`). TBD: whether the REST gateway returns JSON for `Accept: application/json` is not documented in the sources reviewed; assume XML.

Example (GraphQL):
```bash
curl -X POST https://payments.sandbox.braintree-api.com/graphql \
  -H "Authorization: Basic $(printf '%s:%s' "$PUBLIC_KEY" "$PRIVATE_KEY" | base64)" \
  -H "Braintree-Version: 2019-01-01" -H "Content-Type: application/json" \
  -d '{"query":"query { ping }"}'
```
(`ping` is the documented connectivity-check query; TBD: verify against a live account.)

Example (REST, merchant accounts):
```bash
curl -u "$PUBLIC_KEY:$PRIVATE_KEY" -H "X-ApiVersion: 6" -H "Accept: application/xml" \
  "https://api.sandbox.braintreegateway.com/merchants/$MERCHANT_ID/merchant_accounts?page=1"
```

OAuth (client_id/secret/access_token) also exists for partner platforms but is not used here.

## **Object List**

The object list is **static** (no API enumerates tables).

| Table | API | Source object / query |
|-------|-----|-----------------------|
| `transactions` | GraphQL | top-level query `transactions(input: TransactionSearchInput!, first, after)` |
| `refunds` | GraphQL | top-level query `refunds(input: RefundSearchInput!, first, after)` |
| `disputes` | GraphQL | top-level query `disputes(input: DisputeSearchInput!, first, after)` |
| `customers` | GraphQL | top-level query `customers(input: CustomerSearchInput!, first, after)` |
| `payment_methods` | GraphQL | **child of customers**: `customers { edges { node { id paymentMethods(first, after) } } }`. There is no top-level payment-method list/search query. |
| `subscriptions` | REST | `POST /subscriptions/advanced_search_ids` then `POST /subscriptions/advanced_search` |
| `merchant_accounts` | REST | `GET /merchant_accounts?page=N` |

Note: the older GraphQL `search { transactions ... }` wrapper is **deprecated since 2026-07-01** in favour of the top-level queries above. Use the top-level queries.

Related but out of scope: A reference open-source connector also syncs `discounts` and `plans` (REST, `GET /discounts`, `GET /plans`), which are candidates for a later batch.

## **Object Schema**

Schemas are retrieved from the GraphQL schema (introspection, or the public SDL at https://github.com/braintree/graphql-api/blob/master/schema.graphql). Field lists below come from that SDL (fetched during research) and the reference docs. REST schemas come from the Python SDK / the reference connector manifest.

Common nested types:
- `MonetaryAmount`: `value` (Amount, decimal string), `currencyCode` (deprecated alias `currencyIsoCode`)
- `Timestamp`: ISO-8601 datetime string (UTC offset); `Date`: `YYYY-MM-DD`
- `Address`: `company, addressLine1, addressLine2, fullName, adminArea2 (city), adminArea1 (region), postalCode, countryCode, phone {countryPhoneCode, phoneNumber, extensionNumber}` (deprecated aliases: streetAddress, extendedAddress, firstName, lastName, locality, region, phoneNumber)
- `CustomField`: `name, value`
- `PaymentStatusEvent`: `status, timestamp, amount (MonetaryAmount), source, terminal`
- `PaymentStatus` enum: AUTHORIZATION_EXPIRED, AUTHORIZED, AUTHORIZING, FAILED, GATEWAY_REJECTED, PROCESSOR_DECLINED, SETTLED, SETTLEMENT_CONFIRMED, SETTLEMENT_DECLINED, SETTLEMENT_PENDING, SETTLING, SUBMITTED_FOR_SETTLEMENT, VOIDED
- `PaymentSource` enum: API, CONTROL_PANEL, PAYMENT_READER, RECURRING, UNKNOWN

### transactions (GraphQL type `Transaction`)
`id` (ID! global ID), `legacyId` (ID!, the id used by REST/SDKs/Control Panel), `createdAt`, `paymentMethodSnapshot` (union, see below), `paymentMethod` (PaymentMethod, vaulted method if any), `amount` (MonetaryAmount), `initialRequestedAuthorizationAmount` (MonetaryAmount), `customFields` [CustomField], `merchantId`, `merchantAccountId`, `merchantName`, `merchantAddress` (Address), `orderId`, `purchaseOrderNumber`, `status` (PaymentStatus), `processorAuthorizationResponse` {legacyCode, message, cvvResponse, avsPostalCodeResponse, avsStreetAddressResponse, authorizationId, additionalInformation, retrievalReferenceNumber, emvData, mastercardTransactionLinkId}, `processorSettlementResponse` {legacyCode, message, achReturnCode, achRejectReason, (deprecated cvvResponse, avsPostalCodeResponse, avsStreetAddressResponse)}, `processorResponse` (deprecated, same shape as authorization response), `riskData` {id, decision, decisionReasons [String], reasonDetails [{code, weight, rank}], deviceDataCaptured, fraudServiceProvider, liabilityShift, score}, `descriptor` {name, phone, url}, `statusHistory` [PaymentStatusEvent], `channel`, `source` (PaymentSource), `customer` (Customer; connector should request only `id`), `shipping` {shippingAddress, shippingAmount, shipsFromPostalCode, shippingMethod, packageTrackers [{id, trackingNumber, carrier, paypalTrackerId}], shippingTaxAmount}, `tax` {taxAmount, taxExempt}, `scaExemptionRequested` (enum LOW_VALUE, SECURE_CORPORATE, TRANSACTION_RISK_ANALYSIS, TRUSTED_BENEFICIARY), `discountAmount` (String), `surchargeAmount` (String), `lineItems` [{name, kind, quantity, unitAmount, totalAmount, unitTaxAmount, taxAmount, discountAmount, unitOfMeasure, productCode, commodityCode, description, url, itemType, imageUrl, upc {upcCode, upcType}}], `refunds` [Refund] (request `id` only), `partialCaptureDetails` (union ChildCapture {parentAuthorization} | ParentAuthorization {childCaptures, totalAmountAuthorized}), `disputes` [Dispute] (request `id` only), `facilitatorDetails` {oauthApplication {clientId, name}}, `disbursementDetails` {date, amount, exchangeRate, fundsHeld}, `billingAddress` (Address), `authorizationAdjustments` [{amount, successful, timestamp, processorResponse {legacyCode, message, declineType}}], `retried`, `retriedParentTransaction`, `retriedTransactions`, `upcomingRetryDate` (Date), `installmentDetails` {count, installments [{id, projectedDisbursementDate, actualDisbursementDate, amount, adjustments}]}, `paymentInitiatedAt`, `processingMode` (DEFERRED | ONLINE), `partiallyAuthorized`.

`paymentMethodSnapshot` is a union: `CreditCardTransactionDetails {creditCard: CreditCardDetails, networkTransactionId, accountType, acquirerReferenceNumber, processedWithCardOnFileNetworkToken, accountBalance, accountUpdaterDetails}`, `CreditCardDetails`, `PayPalTransactionDetails {authorizationId, captureId, customField, payer, payee, payerStatus, paymentId, sellerProtectionStatus, taxId, taxIdType, transactionFee, description, origin, appUsedForScanning, recipientEmail, recipientPhone}`, `VenmoAccountDetails`, `UsBankAccountDetails`, `UsBankAccountTransactionDetails {usBankAccount, achType, requestedAchType}`, `LocalPaymentDetails {origin, type, displayName, implicitlyVaultedPaymentMethodId}`, `SEPADirectDebitTransactionDetails`, `CustomActionsPaymentMethodDetails {actionName, fields}`. Each must be selected with inline fragments (`... on CreditCardTransactionDetails { ... }`). The connector should flatten the union to a struct with a `__typename`/`type` discriminator column plus a struct per variant (or store as a JSON string, TBD by implementer). TBD: leaf types `AccountUpdaterDetails`, `ThreeDSecureAuthentication`, `TransactionInstallmentAdjustment`, `SEPADirectDebitTransactionDetails` were not expanded in this research; read them from the SDL when implementing.

### refunds (GraphQL type `Refund`)
`id`, `legacyId`, `createdAt`, `amount`, `orderId`, `status`, `processorAuthorizationResponse` (as above), `processorResponse` (deprecated), `statusHistory` [PaymentStatusEvent], `details` (union RefundPaymentMethodDetails: `PayPalRefundDetails {refundId, refundedFee, description, reason}` | `PayPalLocalPaymentRefundDetails {refundId, refundedFee}` | `SEPADirectDebitRefundDetails {refundId, refundedFee, paymentId}`), `merchantAccountId`, `source`, `refundedTransaction` (Transaction; request `id`/`legacyId` only, this is the parent FK), `paymentMethodSnapshot` (union, as above), `paymentMethod`, `customer` (id only), `surchargeAmount`, `lineItems`, `customFields`, `descriptor`, `disbursementDetails`, `paymentInitiatedAt`, `merchantId`.

### disputes (GraphQL type `Dispute`)
`id`, `legacyId`, `amountDisputed` (MonetaryAmount), `amountWon` (MonetaryAmount), `caseNumber`, `createdAt`, `receivedDate` (Date), `referenceNumber`, `responseDeadline` (Timestamp), `replyByDate` (Date), `type` (CHARGEBACK | PRE_ARBITRATION | RETRIEVAL), `evidence` [DisputeEvidence interface: `id, legacyId, createdAt, sentToProcessorAt, category` + variant-specific fields, TBD: concrete evidence types not expanded], `originalDispute` (Dispute; request `id`), `processorResponse` {processorComments, reason, reasonCode, reasonDescription, receivedDate, referenceNumber}, `status` (ACCEPTED, AUTO_ACCEPTED, DISPUTED, EXPIRED, LOST, OPEN, UNDER_REVIEW, WON), `statusHistory` [{disbursementDate, status, timestamp, effectiveDate}], `transaction` (request `id`/`legacyId`), `protectionLevel` (CHARGEBACK_PROTECTION_TOOL | EFFORTLESS_CHARGEBACK_PROTECTION_TOOL | NO_PROTECTION), `chargebackProtectionLevel` (deprecated), `evidenceSubmittable` (deprecated), `preDisputeProgram` (NONE | VISA_RDR), `remainingFileEvidenceStorage` (Int).
Dispute `reason` enum values (inside processorResponse): CANCELLED_RECURRING_TRANSACTION, CREDIT_NOT_PROCESSED, DUPLICATE, FRAUD, GENERAL, INVALID_ACCOUNT, NOT_RECOGNIZED, PRODUCT_NOT_RECEIVED, PRODUCT_UNSATISFACTORY, RETRIEVAL, TRANSACTION_AMOUNT_DIFFERS.

### customers (GraphQL type `Customer`)
`id`, `legacyId`, `company`, `createdAt`, `customFields` [CustomField], `defaultPaymentMethod` (PaymentMethod; request `id` only), `email`, `firstName`, `lastName`, `phoneNumber`, `fax`, `website`. Child connections `paymentMethods` and `transactions` are NOT part of the customer row (payment methods are a separate table; transactions already have their own table). Note: GraphQL `Customer` has no addresses list; the REST `Customer` has `addresses` but REST is not used for customers. Decision: customer addresses are out of scope for this table (GraphQL fields only).

### payment_methods (GraphQL type `PaymentMethod`, fetched through `customers`)
`id`, `legacyId` (the vault "token" used by REST/SDKs), `usage` (MULTI_USE | SINGLE_USE), `createdAt`, `details` (union `PaymentMethodDetails`), plus synthesized column `customer_id` (parent customer `id`/`legacyId`; `PaymentMethod.customer` exists but the parent is already known from the traversal). Do not select `verifications` (separate, out of scope).
`details` union members:
- `CreditCardDetails`: brandCode, last4, bin, binData {prepaid, healthcare, debit, durbinRegulated, commercial, payroll, issuingBank, countryOfIssuance, productId, prepaidReloadable, business, consumer, corporate, purchase}, expirationMonth, expirationYear, cardholderName, uniqueNumberIdentifier, origin {type, details}, billingAddress (Address), threeDSecure, brand (deprecated), imageUrl (deprecated), cardOnFileNetworkTokenized, paymentAccountReference
- `PayPalAccountDetails`: billingAgreementId, billingAddress, shippingAddress, email, phone, payerId, firstName, lastName, cobrandedCardLabel, origin, limitedUseOrderId, selectedFinancingOption {term, monthlyPayment, discountPercentage, discountAmount}, fundingSourceDescription, vaultedBillingAgreementId
- `VenmoAccountDetails`: username, venmoUserId
- `UsBankAccountDetails`: accountholderName, accountType, ownershipType, bankName, last4, routingNumber, verified, achMandate
- `SamsungPayCardDetails`: brand (deprecated), brandCode, bin, binData, sourceCardLast4
- `SEPADirectDebitAccountDetails`: merchantOrPartnerCustomerId, last4, bankReferenceToken, mandateType
- `CustomActionsPaymentMethodDetails`: actionName, fields

### subscriptions (REST `Subscription`, legacy Braintree Recurring Billing)
From a reference open-source manifest / the Python SDK (XML tags are snake_case / kebab-case on the wire; the SDK converts to snake_case):
`id`, `plan_id`, `merchant_account_id`, `payment_method_token`, `status` (Active, Canceled, Expired, Past Due, Pending per SDK constants), `price`, `balance`, `next_bill_amount`, `next_billing_period_amount`, `next_billing_date`, `first_billing_date`, `billing_day_of_month`, `billing_period_start_date`, `billing_period_end_date`, `paid_through_date`, `current_billing_cycle`, `number_of_billing_cycles`, `never_expires`, `failure_count`, `days_past_due`, `description`, `trial_period`, `trial_duration`, `trial_duration_unit`, `created_at`, `updated_at`, `add_ons` [{id, name, description, kind, amount, quantity, number_of_billing_cycles, never_expires, current_billing_cycle}], `discounts` [same shape as add_ons], `transactions` [full REST Transaction objects; large nested type, see the REST Transaction type in the Python SDK; recommend storing nested `transactions` as an array of structs limited to `id, amount, status, created_at, type`; decision: drop nested `transactions` from the subscriptions table because the transactions table already holds them].

### merchant_accounts (REST `MerchantAccount`)
`id`, `status`, `currency_iso_code`, `business_details` {legal_name, dba_name, tax_id, address_details {street_address, extended_address, locality, region, postal_code, country_code_alpha2, country_code_alpha3, country_code_numeric, country_name, company, first_name, last_name, id, customer_id, created_at, updated_at}}, `funding_details` {descriptor, destination, email, mobile_phone, account_number_last_4, routing_number}, `individual_details` {first_name, last_name, email, phone, date_of_birth, ssn_last_4, address_details {same as above}}. Also `default` (bool) and `master_merchant_account` exist in the SDK (TBD: verify against a live response; not in the the reference connector schema). Sensitive fields (`tax_id`, `ssn_last_4`, `date_of_birth`, `routing_number`, `account_number_last_4`) are returned only to keys with permission; consider dropping them (PII).

Example GraphQL request/response (transactions):
```json
{"query":"query T($input: TransactionSearchInput!, $first: Int, $after: String){ transactions(input:$input, first:$first, after:$after){ pageInfo{hasNextPage endCursor} edges{cursor node{ id legacyId createdAt status amount{value currencyCode} orderId merchantAccountId } } } }",
 "variables":{"input":{"createdAt":{"greaterThanOrEqualTo":"2024-01-01T00:00:00+00:00","lessThanOrEqualTo":"2024-01-02T00:00:00+00:00"}},"first":50}}
```
```json
{"data":{"transactions":{"pageInfo":{"hasNextPage":true,"endCursor":"..."},"edges":[{"cursor":"...","node":{"id":"dHJhbnNhY3Rpb25fYWJj","legacyId":"abc","createdAt":"2024-01-01T10:00:00.000000Z","status":"SETTLED","amount":{"value":"10.00","currencyCode":"USD"},"orderId":null,"merchantAccountId":"acme"}}]}}}
```
(Response illustrative; shape per Relay connection spec and docs.)

## **Get Object Primary Keys**

Static; no API.

| Table | Primary key |
|-------|-------------|
| `transactions` | `id` (GraphQL global ID; `legacyId` is the stable human/REST id and is also unique) |
| `refunds` | `id` |
| `disputes` | `id` |
| `customers` | `id` |
| `payment_methods` | `id` (also unique on `legacyId`/token) |
| `subscriptions` | `id` (REST id, equals `legacyId`-style, e.g. `hvgj2b`) |
| `merchant_accounts` | `id` |

Caveat: GraphQL `id` is a base64 global ID that differs from the REST/SDK id; do not mix ids from the two APIs in one table. If a join to subscriptions is needed, join on `transactions.legacyId` / REST ids, not on the global ID.

## **Object's ingestion type**

| Table | Type | Cursor | Rationale |
|-------|------|--------|-----------|
| `transactions` | `cdc` (upserts, no deletes) | `createdAt` search window + lookback | Search filters exist only on `createdAt` and status-transition timestamps (no `updatedAt`). Records are mutable (status moves AUTHORIZED, SUBMITTED_FOR_SETTLEMENT, SETTLED, VOIDED...). Re-read a trailing lookback window and upsert on `id`. Transactions are never deleted. |
| `refunds` | `cdc` (upserts, no deletes) | `createdAt` + lookback | Same as transactions (status/settlement changes). |
| `disputes` | `cdc` (upserts, no deletes) | `receivedDate` (date, day granularity) + lookback; alternative `effectiveDate` filter | Disputes change status over weeks; `DisputeSearchInput` supports `receivedDate`, `replyByDate`, `effectiveDate` ranges but no `createdAt`/`updatedAt`. Use a long lookback (decision: 120 days, since chargeback lifecycles run for weeks). |
| `customers` | `snapshot` | none | Only `createdAt` is searchable; edits (email, name, default payment method) are not detectable and deletes are not exposed. Full re-read is the only correct approach. (Optional optimisation: `append` using `createdAt` loses updates; not recommended.) |
| `payment_methods` | `snapshot` | none | Derived by traversing every customer; cannot be filtered by time; deletions and updates happen. |
| `subscriptions` | `snapshot` | none (REST search supports `created_at` range, which would only catch new rows) | Status/price/billing dates change constantly; no `updated_at` search. Volume is typically small. |
| `merchant_accounts` | `snapshot` | none | Small list, no filters. |

Delete handling: Braintree does not expose a deleted-records feed through any of these APIs (webhooks are out of scope for this connector). Snapshot tables handle deletes by replacement; incremental tables (transactions, refunds, disputes) are not deleted in Braintree.

## **Read API for Data Retrieval**

### GraphQL (transactions, refunds, disputes, customers, payment_methods)

- Method: `POST` to the single GraphQL endpoint; body `{"query": ..., "variables": ...}`.
- Query signature: `<table>(input: <Table>SearchInput!, first: Int, after: String)` returning a `Connection { edges { cursor node {...} } pageInfo { hasNextPage hasPreviousPage startCursor endCursor } }`. `input` is REQUIRED; use an empty-criteria object `{}` (or only a time window) to match all. Searching with empty strings/nulls/lists is the same as omitting the criterion.
- Pagination: Relay cursors. Pass `first` (page size; examples use 50; TBD: the maximum `first` is not documented in the sources reviewed, use 50 and verify live) and `after: pageInfo.endCursor`; stop when `hasNextPage` is false.
- Multiple criteria are ANDed. Criteria types: ranges (`is`, `greaterThanOrEqualTo`, `lessThanOrEqualTo`), timestamps (`greaterThanOrEqualTo`, `lessThanOrEqualTo`, inclusive both ends), multi-value (`in`), text (`is`, `isNot`, `startsWith`, `endsWith`, `contains`).
- Searchable fields (from SDL):
  - `TransactionSearchInput`: id, status, statusTransition {failedAt, settledAt, submittedForSettlementAt, voidedAt}, `createdAt`, amount, orderId, merchantAccountId, customer, paymentMethodSnapshotType, disbursementDate, source, settlementBatchId, paymentMethod, facilitatorOAuthApplicationClientId, userId, storeId, readerId, shippingAddress, billingAddress, disputeReceivedDate, processorAuthorizationId, partiallyAuthorized, processingMode, achType.
  - `RefundSearchInput`: id, status, statusTransition {failedAt, settledAt, submittedForSettlementAt, voidedAt, authorizationExpiredAt, authorizedAt, gatewayRejectedAt, processorDeclinedAt}, `createdAt`, amount, orderId, merchantAccountId, customer, disbursementDate, source, settlementBatchId, paymentMethod, and others.
  - `DisputeSearchInput`: id, status, type, reason, caseNumber, referenceNumber, amountDisputed, amountWon, `receivedDate`, `replyByDate`, `effectiveDate`, transaction, protectionLevel, preDisputeProgram.
  - `CustomerSearchInput`: id, company, `createdAt`, email, firstName, lastName, phoneNumber.
- Required scope: server credentials (API keys).

**Time windowing.** Searches over very large result sets may time out (documented for the legacy gateway as `GatewayTimeoutError`/`TooManyRequestsError`: "break big searches into smaller ones"; GraphQL has a request timeout per the "Timeouts" section of the Making API Calls guide, value TBD). Slice the cursor range into windows (e.g. 1 day for transactions; TBD by volume), page each window, and checkpoint after each window. Use `createdAt >= window_start AND createdAt <= window_end`. Because both bounds are inclusive, adjacent windows overlap at the boundary instant; upsert on `id` makes this harmless. Persist the cursor as the max `createdAt` seen (or window end), minus the lookback on the next run.

Incremental request examples (extra parameters for the tables):
- transactions / refunds: `input = {"createdAt": {"greaterThanOrEqualTo": "<cursor - lookback>", "lessThanOrEqualTo": "<now>"}}`. To also catch settlements of older transactions without a large lookback, additionally run `input = {"statusTransition": {"settledAt": {"greaterThanOrEqualTo": "<cursor>"}}}` (and `voidedAt`, `failedAt`, `submittedForSettlementAt`; ANDed within one input, so one query per transition field), de-duplicating by `id`. Decision: this extra pass is optional and not part of the baseline design; the lookback covers settlement.
- disputes: `input = {"receivedDate": {"greaterThanOrEqualTo": "YYYY-MM-DD"}}` (Date, not Timestamp); alternative `{"effectiveDate": {"greaterThanOrEqualTo": ...}}` to pick up status changes.
- customers: `input = {}` (snapshot).

**payment_methods**:
```graphql
query($input: CustomerSearchInput!, $first: Int, $after: String, $pmFirst: Int) {
  customers(input: $input, first: $first, after: $after) {
    pageInfo { hasNextPage endCursor }
    edges { node { id legacyId
      paymentMethods(first: $pmFirst) { pageInfo { hasNextPage endCursor }
        edges { node { id legacyId usage createdAt details { __typename ... on CreditCardDetails { last4 brandCode expirationMonth expirationYear } } } } } } }
  }
}
```
If a customer's `paymentMethods.pageInfo.hasNextPage` is true, follow up with a node query for that customer (`node(id: $customerId) { ... on Customer { paymentMethods(first, after) } }`) to page the remainder. Keep nested `first` small to avoid cost/timeouts (TBD: Braintree documents "complexity" limitations under "More Considerations and Limitations" of the Pagination guide, numeric limits not retrieved).

Single-use payment methods (`usage = SINGLE_USE`) are normally consumed and not listed under a customer.

### REST (subscriptions, merchant_accounts)

**subscriptions** (two-step search, as implemented by the server SDKs):
1. `POST {base}/subscriptions/advanced_search_ids` with body `<search><created_at><min>2024-01-01 00:00:00</min></created_at></search>` returns `<search-results><page-size>50</page-size><ids type="array"><item>id1</item>...</ids></search-results>`. (A snapshot uses an empty `<search/>`. Criteria available: `id`, `ids`, `status` (multiple), `plan_id`, `merchant_account_id`, `price` (range), `next_billing_date` (range), `created_at` (range), `days_past_due`, `billing_cycles_remaining`, `in_trial_period`, `transaction_id`.)
2. Split `ids` into batches of `page-size` (50) and `POST {base}/subscriptions/advanced_search` with `<search><ids type="array"><item>id1</item>...</ids></search>` (SDK also resends the original criteria) to fetch full records.
A reference open-source connector instead calls `advanced_search` directly with `?page=N` (PageIncrement from 1, `page_size: 50`) which differs from the SDK flow; prefer the SDK's two-step flow (TBD: verify with a live account which behaves correctly; the SDK is the vendor reference).

**merchant_accounts**: `GET {base}/merchant_accounts?page=N` (N from 1). Response body includes `total_items`, `page_size` and the `merchant_account` list; stop when `page * page_size >= total_items` (SDK `PaginatedCollection` logic).

Rate limits: Braintree publishes no fixed request quota (TBD). The gateway returns HTTP 429 (`TooManyRequestsError`) when overloaded and 504/`GatewayTimeoutError` for oversized searches. Implement exponential backoff with jitter on 429/5xx, respect `Retry-After` if present, keep concurrency low, and narrow the time window on timeouts. The GraphQL guide also documents GraphQL-level `errors[]` in HTTP 200 responses; treat a non-empty `errors` with no `data` as failure.

Errors: GraphQL returns HTTP 200 with `errors` array for query errors, HTTP 401 for bad credentials, 429 for throttling.

## **Field Type Mapping**

| API type | Spark / standard type | Notes |
|----------|----------------------|-------|
| `ID`, `String`, enums | string | Enums as string; keep the raw enum name |
| `Int` | integer (long) | |
| `Float` | double | |
| `Boolean` | boolean | |
| `Amount` (decimal string, e.g. `"10.00"`) | decimal(18,2) or string | Currency-dependent precision; to be safe store `value` as string or decimal(38,6). REST amounts are decimals in XML. |
| `MonetaryAmount` | struct<value, currencyCode> | |
| `Timestamp` | timestamp (UTC) | ISO-8601 with offset, parse and normalise to UTC |
| `Date` | date | `YYYY-MM-DD` |
| union / interface fields | struct with a `typename` discriminator + one nested struct per variant (or JSON string) | selected via inline fragments |
| lists | array<...> | |
| REST XML `datetime` | timestamp | `2024-01-01T10:00:00Z` format in XML |
| REST XML `integer`/`decimal`/`boolean`/`array` | long / decimal / boolean / array | typed via `type="..."` attribute; `nil="true"` means null |

Special behaviours:
- GraphQL `id` (global, base64) vs `legacyId` (REST/Control Panel id). Keep both.
- Deprecated fields (e.g. `processorResponse`, `brand`, `streetAddress`) should be skipped in favour of their replacements.
- `customer`, `refunds`, `disputes`, `refundedTransaction` etc. are object references; select only `id` to avoid recursive fetching.
- Sensitive data: card numbers are never returned (only `bin`, `last4`).

## **Known Quirks / Gaps**

- GraphQL covers the `Search` wrapper deprecation; top-level queries are the supported path (deprecated since 2026-07-01).
- Legacy "Subscriptions" and "Merchant Accounts" are not in the GraphQL API (GraphQL `recurringBillingSubscriptions` belongs to the separate Braintree Recurring Billing product, not legacy plan-based subscriptions). The REST gateway is therefore required for those two tables; it needs `merchant_id` and returns XML.
- Refunds are separate GraphQL objects; in REST they are transactions with `type = credit`. Transactions in GraphQL also expose `refunds` as children; the refunds table is the authoritative list (don't double count).
- Customers / payment methods have no `updatedAt` filter, so incremental reads are unsafe; hence snapshot.
- A reference open-source Braintree connector uses REST only, 7 streams: customers, discounts, disputes, transactions, merchant_accounts, plans, subscriptions; incremental on `created_at` (transactions, customers, subscriptions) and `received_date` (disputes); it has no refunds or payment_methods streams.
- Sandbox vs production data differ; the GraphQL `Braintree-Version` header is required.
- TBD (to be confirmed with a live sandbox): max `first` value; exact JSON output availability on REST; timeout values; whether `ping` works; read-only key permissions.

## **Sources and References**

Research Log:

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|-------------|-----|----------------|------------|-------------------|
| Official docs | https://developer.paypal.com/braintree/graphql/guides/making_api_calls/ | 2026-12-08 | High | Endpoints, Basic auth with base64(public:private), `Braintree-Version` header |
| Official docs | https://developer.paypal.com/braintree/graphql/guides/search/ | 2026-12-08 | High | Search workflow, criteria types (range, timestamp, multi-value, text), Relay pagination, inclusive timestamp bounds |
| Official docs | https://developer.paypal.com/braintree/graphql/reference/queries/search/ | 2026-12-08 | High | `search` wrapper deprecated since 2026-07-01; top-level queries to use; searchable types list |
| Official docs | https://developer.paypal.com/braintree/graphql/reference/queries/transactions/ , /refunds/ , /disputes/ , /customers/ | 2026-12-08 | High | Top-level query args: `input` (required), `first`, `after`; connection returns edges/pageInfo; server credentials required. No `paymentMethods`, `subscriptions`, `merchantAccounts` query pages exist (404). |
| Official SDL | https://raw.githubusercontent.com/braintree/graphql-api/master/schema.graphql | 2026-12-08 | High | All GraphQL field lists, search inputs, enums |
| Official SDK | https://github.com/braintree/braintree_python (`configuration.py`, `environment.py`, `subscription_gateway.py`, `subscription_search.py`, `merchant_account_gateway.py`, `customer_search.py`, `dispute_search.py`, `resource_collection.py`) | 2026-12-08 | High | REST API version 6, GraphQL version `2018-09-10`, hosts, two-step search (`advanced_search_ids` then `advanced_search`), merchant account paging, search criteria |
| Official docs | https://developer.paypal.com/braintree/docs/reference/general/exceptions/python/ (via web search summary) | 2026-12-08 | Medium | `TooManyRequestsError`, `GatewayTimeoutError`, advice to break big searches up |
| Open-source reference connector | public repository (`source_braintree/manifest.yaml`, `source_braintree/source.py`, `metadata.yaml`) | 2026-12-08 | Medium | REST endpoints/paths, `X-ApiVersion: 6`, config spec (merchant_id, public_key, private_key, environment, start_date), cursors (`created_at`, `received_date`), subscription and merchant account schemas, PK `id`, stream list |
| Open-source reference docs | public integration docs | 2026-12-08 | Medium | Supported streams, no explicit rate limits |
| Web search summary | Databricks web_search tool (Braintree GraphQL search/pagination/rate limits) | 2026-12-08 | Low | No published rate quota; 429 behaviour. Not used as sole source for any claim. |

Conflict resolution: The reference connector calls REST `advanced_search` with `?page=` while the official SDK uses the two-step `advanced_search_ids` + `advanced_search` flow; the official SDK was prioritised and the discrepancy is flagged TBD. The older GraphQL docs/guides show the deprecated `search { ... }` wrapper; the reference page marks it deprecated and points to top-level queries, which were prioritised.
