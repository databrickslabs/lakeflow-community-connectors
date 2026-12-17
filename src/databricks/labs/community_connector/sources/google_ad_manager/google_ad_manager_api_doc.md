# **Google Ad Manager API Documentation**

Scope of this document: the Google Ad Manager API (REST, `v1`, base URL `https://admanager.googleapis.com`) for the tables `networks`, `orders`, `line_items`, `ad_units`, `placements`, `companies` and `delivery_report_daily`. READ operations only.

API generation note: the Ad Manager REST API `v1` was announced generally available on 2026-12-08 and is now the recommended API. The legacy SOAP API is deprecated (last SOAP version `v202608`, sunset 2028-03-01). This document uses only the REST API. Doc pages still live under `/ad-manager/api/beta/...` (Research Log).

## **Authorization**

**Preferred method: OAuth 2.0 service account** (server-to-server, no user interaction). Alternatives (web-application OAuth with a stored refresh token, Application Default Credentials for local development) are listed in Known Quirks.

- Scope: `https://www.googleapis.com/auth/admanager.readonly` (Google recommends the narrower read-only scope). The broader `https://www.googleapis.com/auth/admanager` also works for all read methods.
- Token is sent in the header `Authorization: Bearer <access_token>` on every request.
- Connector inputs (stored by the connector, never user-flow driven):
  - `service_account_json` (the full JSON key of the service account; contains `client_email`, `private_key`, `token_uri`) — secret.
  - `network_code` (string, the Ad Manager network code, e.g. `123456`) — used in every path as `networks/{networkCode}`.
- Runtime: the connector builds a signed JWT (RS256) from the key with scope above, exchanges it at `https://oauth2.googleapis.com/token` (grant type `urn:ietf:params:oauth:grant-type:jwt-bearer`) for an access token (valid ~1 hour), and refreshes before expiry. (Standard Google service-account flow; the `google-auth` library does this.)
- One-time setup outside the connector:
  1. Enable the "Google Ad Manager API" in a Google Cloud project.
  2. Create a service account and a JSON key.
  3. In Ad Manager UI: Admin > Global settings > Network settings, ensure "API access" is enabled and click "Add a service account user"; give the service account user a role and teams that can see the data to be ingested (data visible to the API follows the Ad Manager user's role/team permissions).
  4. For `delivery_report_daily`: reports created via the API are owned by the service account user; reports created in the UI must be shared with the service account user.

Example request:

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" \
  "https://admanager.googleapis.com/v1/networks/123456"
```

## **Object List**

The object list is **static** (no API enumerates "tables"). Each table maps to one REST collection under `networks/{networkCode}`:

| Table | REST resource | List endpoint | Notes |
|---|---|---|---|
| `networks` | `networks` | `GET /v1/networks` (all networks visible to the user) and `GET /v1/networks/{networkCode}` | Tiny; normally one row. |
| `orders` | `networks.orders` | `GET /v1/networks/{networkCode}/orders` | Parent of line items. |
| `line_items` | `networks.lineItems` | `GET /v1/networks/{networkCode}/lineItems` | Each line item references its order (`order`). |
| `ad_units` | `networks.adUnits` | `GET /v1/networks/{networkCode}/adUnits` | Hierarchical (`parentAdUnit`, `parentPath`). |
| `placements` | `networks.placements` | `GET /v1/networks/{networkCode}/placements` | References ad units (`targetedAdUnits`). |
| `companies` | `networks.companies` | `GET /v1/networks/{networkCode}/companies` | Advertisers, agencies, etc. (`type`). |
| `delivery_report_daily` | `networks.reports` + `networks.reports.results` | async: `POST /v1/networks/{networkCode}/reports` (create), `POST /v1/{report}:run`, poll operation, `GET /v1/{result}:fetchRows` | Not a plain list; see Read API. |

Relations: `line_items.order -> orders.name`; `orders.advertiser/agency -> companies.name`; `placements.targetedAdUnits -> ad_units.name`; `ad_units.parentAdUnit -> ad_units.name`; `networks.effectiveRootAdUnit -> ad_units.name`.

## **Object Schema**

Schemas are documented in the REST reference (no schema-discovery endpoint other than the discovery document; the fields below are from the reference pages). JSON field names are lowerCamelCase. Resource-name strings look like `networks/{networkCode}/orders/{orderId}`. int64 values are serialized as **strings**. Timestamps are RFC 3339 strings (Z-normalized).

### networks (`Network`)

| Field | Type | Notes |
|---|---|---|
| `name` | string | Identifier: `networks/{networkCode}` |
| `secondaryCurrencyCodes[]` | array<string> | Optional |
| `displayName` | string | Optional |
| `networkCode` | string | Output only |
| `propertyCode` | string | Output only |
| `timeZone` | string | Output only, IANA tz; time zone of delivery and reporting |
| `currencyCode` | string | Output only, ISO-4217 |
| `effectiveRootAdUnit` | string | Output only, `networks/{n}/adUnits/{id}` |
| `testNetwork` | boolean | Output only |
| `networkId` | string (int64) | Output only |

### orders (`Order`)

| Field | Type | Notes |
|---|---|---|
| `name` | string | Identifier `networks/{n}/orders/{orderId}` |
| `advertiserContacts[]` | array<string> | `networks/{n}/contacts/{id}` |
| `agencyContacts[]` | array<string> | contacts |
| `appliedTeams[]` | array<string> | teams |
| `effectiveTeams[]` | array<string> | Output only |
| `secondarySalespeople[]` | array<string> | users |
| `secondaryTraffickers[]` | array<string> | users |
| `appliedLabels[]` | array<AppliedLabel> | struct (label reference + negated flag; field list of `AppliedLabel` is on a separate reference page: TBD) |
| `effectiveAppliedLabels[]` | array<AppliedLabel> | Output only |
| `customFieldValues[]` | array<CustomFieldValue> | struct (nested definition: TBD) |
| `displayName` | string | Required, max 255 |
| `programmatic` | boolean | |
| `trafficker` | string | user resource name |
| `advertiser` | string | company resource name (type ADVERTISER) |
| `agency` | string | company resource name (type AGENCY) |
| `creator` | string | Output only, user |
| `currencyCode` | string | Output only |
| `startTime` | timestamp | Output only (earliest line item start) |
| `endTime` | timestamp | Output only (latest line item end) |
| `endTimeUnlimited` | boolean | Output only |
| `externalOrderId` | integer | |
| `archived` | boolean | Output only |
| `lastModifiedByApp` | string | Output only |
| `updateTime` | timestamp | Output only, last modified |
| `notes` | string | max 65,535 |
| `poNumber` | string | max 63 |
| `status` | enum OrderStatus | `ORDER_STATUS_UNSPECIFIED, DRAFT, PENDING_APPROVAL, APPROVED, DISAPPROVED, PAUSED, CANCELED, DELETED` |
| `salesperson` | string | user |
| `impressionsDelivered` | string (int64) | Output only |
| `totalClicksDelivered` | string (int64) | Output only |
| `totalViewableImpressionsDelivered` | string (int64) | Output only |

### line_items (`LineItem`)

| Field | Type | Notes |
|---|---|---|
| `name` | string | Identifier `networks/{n}/lineItems/{lineItemId}` |
| `frequencyCaps[]` | array<FrequencyCap> | struct (nested fields: TBD, separate reference) |
| `creativePlaceholders[]` | array<CreativePlaceholder> | struct (TBD) |
| `appliedLabels[]` / `effectiveAppliedLabels[]` | array<AppliedLabel> | |
| `customFieldValues[]` | array<CustomFieldValue> | |
| `secondaryGoals[]` | array<Goal> | struct (TBD) |
| `viewabilityProviderCompanies[]` | array<string> | |
| `creativeTargetings[]` | array<CreativeTargeting> | `{creativeTargetingDisplayName: string, targeting: Targeting}` |
| `allowedFormats[]` | array<enum LineItemAllowedFormat> | |
| `order` | string | Required, immutable, `networks/{n}/orders/{id}` |
| `displayName` | string | Required, max 255 |
| `externalLineItemId` | string | |
| `orderDisplayName` | string | Output only |
| `startTime` | timestamp | |
| `targetEndTime` | timestamp | Optional; excludes auto extension days |
| `endTime` | timestamp | Output only; includes auto extension days |
| `autoExtensionDays` | integer | max 7 |
| `endTimeUnlimited` | boolean | |
| `creativeRotationType` | enum CreativeRotationType | |
| `deliveryRateType` | enum LineItemDeliveryRateType | |
| `deliveryForecastSource` | enum | `CUSTOM_PACING_CURVE, FORECASTING, HISTORICAL` |
| `customPacingCurve` | object CustomPacingCurve | `{customPacingGoals[{startTime, useLineItemStartTime, amount(int64 str)}], customPacingGoalUnit: ABSOLUTE\|MILLI_PERCENT}` |
| `roadblockingType` | enum RoadblockingType | |
| `skippableAdType` | enum SkippableAdType | |
| `lineItemType` | enum LineItemType | |
| `priority` | integer | 1..16 |
| `rate` | object Money | |
| `valueCpm` | object Money | |
| `costType` | enum LineItemCostType | |
| `discount` | object LineItemDiscount | `{discountType: ABSOLUTE_VALUE\|PERCENTAGE, discount: number}` |
| `contractedUnitsBought` | string (int64) | |
| `environmentType` | enum EnvironmentType | |
| `companionDeliveryOption` | enum | |
| `stats` | object LineItemStats | Output only: `deliveryData[]` (int64 strings, last 7 days oldest->newest), `impressionsDelivered`, `clicksDelivered`, `videoCompletionsDelivered`, `videoStartsDelivered`, `viewableImpressionsDelivered` (all int64 strings) |
| `deliveryIndicator` | object DeliveryIndicator | Output only (nested: TBD) |
| `budget` | object Money | Output only |
| `status` | enum LineItemComputedStatus | Output only |
| `reservationStatus` | enum | `RESERVED, UNRESERVED` |
| `archived` | boolean | Output only |
| `webPropertyCode` | string | |
| `sameAdvertiserExceptionEnabled` | boolean | |
| `updateSource` | string | Output only |
| `notes` | string | |
| `competitiveConstraintScope` | enum ExclusionScope | `PAGE, STREAM, POD` |
| `updateTime` | timestamp | Output only |
| `createTime` | timestamp | Output only |
| `missingCreatives` | boolean | Output only |
| `thirdPartyMeasurementSettings` | object | (nested: TBD) |
| `youtubeKidsRestricted` | boolean | |
| `maxVideoCreativeDuration` | string (Duration, e.g. `"3.5s"`) | |
| `goal` | object Goal | (nested: TBD) |
| `grpSettings` | object GrpSettings | (nested: TBD) |
| `dealInfo` | object | `{externalDealId: string(int64)}` |
| `childContentEligibility` | enum | `ALLOWED, DISALLOWED` |
| `customVastExtension` | string | |
| `sponsorshipExclusivityEnabled` | boolean | |
| `repeatedCreativeServingEnabled` | boolean | |
| `targeting` | object Targeting | Required; large nested struct (nested definition: TBD; recommend storing as JSON string) |
| `allocationDeliveryProfile` | string | |

Input-only fields (`allowOverbook`, `skipInventoryCheck`, `skipCrossSellingRuleWarningChecks`, `reserveOnCreation`) are write-time flags and never returned on read.

### ad_units (`AdUnit`)

| Field | Type | Notes |
|---|---|---|
| `name` | string | `networks/{n}/adUnits/{adUnitId}` |
| `parentPath[]` | array<AdUnitParent> | Output only; root -> parent (nested fields: TBD) |
| `appliedTeams[]` / `teams[]` | array<string> | |
| `adUnitSizes[]` | array<AdUnitSize> | (nested: TBD) |
| `appliedLabels[]` / `effectiveAppliedLabels[]` | array<AppliedLabel> | |
| `appliedLabelFrequencyCaps[]` / `effectiveLabelFrequencyCaps[]` | array<LabelFrequencyCap> | `{label: string, frequencyCap: FrequencyCap}` |
| `parentAdUnit` | string | Required, immutable; absent for the root ad unit |
| `displayName` | string | max 255 |
| `adUnitCode` | string | Immutable |
| `status` | enum AdUnitStatus | `ACTIVE, INACTIVE, ARCHIVED` |
| `appliedTargetWindow` / `effectiveTargetWindow` | enum TargetWindow | |
| `description` | string | |
| `explicitlyTargeted` | boolean | |
| `hasChildren` | boolean | Output only |
| `updateTime` | timestamp | Output only |
| `externalSetTopBoxChannelId` | string | **Deprecated** |
| `refreshDelay` | string (Duration) | |
| `smartSizeMode` | enum | `NONE, SMART_BANNER, DYNAMIC_SIZE, RESPONSIVE` |
| `appliedAdsenseEnabled` / `effectiveAdsenseEnabled` | boolean | |
| `refreshRateType` | enum | `DISABLED, OPTIMIZED, FIXED_INTERVAL` |
| `ctvApplication` | string | `networks/{n}/applications/{id}` |

### placements (`Placement`)

| Field | Type | Notes |
|---|---|---|
| `name` | string | `networks/{n}/placements/{placementId}` |
| `targetedAdUnits[]` | array<string> | ad unit resource names |
| `displayName` | string | max 255 |
| `description` | string | |
| `placementCode` | string | Output only |
| `status` | enum PlacementStatus | `ACTIVE, INACTIVE, ARCHIVED` |
| `updateTime` | timestamp | Output only |

### companies (`Company`)

| Field | Type | Notes |
|---|---|---|
| `name` | string | `networks/{n}/companies/{companyId}` |
| `appliedLabels[]` | array<AppliedLabel> | |
| `appliedTeams[]` | array<string> | |
| `displayName` | string | max 127 |
| `type` | enum CompanyType | `ADVERTISER, HOUSE_ADVERTISER, AGENCY, HOUSE_AGENCY, AD_NETWORK` |
| `address`, `email`, `fax`, `phone`, `externalId`, `comment` | string | |
| `creditStatus` | enum CompanyCreditStatus | (value list: TBD; includes `ACTIVE`, `ON_HOLD`) |
| `primaryContact` | string | `networks/{n}/contacts/{id}` |
| `thirdPartyCompanyId` | string (int64) | |
| `updateTime` | timestamp | Output only |

### delivery_report_daily

Rows come from an Interactive report, not a resource. The connector defines the report itself, so the schema is the chosen dimension/metric list. Proposed definition (all names verified as valid enum values in the `ReportDefinition` reference):

- `dimensions`: `DATE`, `ORDER_ID`, `ORDER_NAME`, `LINE_ITEM_ID`, `LINE_ITEM_NAME`
- `metrics`: `AD_SERVER_IMPRESSIONS`, `AD_SERVER_CLICKS`, `AD_SERVER_CTR`, `AD_SERVER_ACTIVE_VIEW_VIEWABLE_IMPRESSIONS`, `AD_SERVER_REVENUE`
- `reportType`: `HISTORICAL`; `dateRange`: fixed range (see below); `timeZoneSource` default = network time zone.
- TBD: whether this exact dimension/metric combination is accepted (all listed ones say "Compatible with report types: HISTORICAL", but combination compatibility, e.g. revenue with line-item dimensions, was not verified; the doc says to check compatibility in the UI). Verify against a live network.

Output columns: `date` (date), `order_id` (string), `order_name` (string), `line_item_id` (string), `line_item_name` (string), `ad_server_impressions` (long), `ad_server_clicks` (long), `ad_server_ctr` (double), `ad_server_active_view_viewable_impressions` (long), `ad_server_revenue` (money; see Field Type Mapping).

Row response shape (`fetchRows`): `rows[].dimensionValues[]` (in the order of `dimensions`) and `rows[].metricValueGroups[].primaryValues[]` (in the order of `metrics`; one group per date range, a single group when no comparison range). Each element is a `ReportValue`; the exact `ReportValue` union (e.g. `intValue`, `doubleValue`, `stringValue`, `bytesValue`, `longValue`) was **not** captured: TBD, confirm from the `ReportValue` reference page / a live response.

## **Get Object Primary Keys**

No API call returns key metadata; keys are static:

| Table | Primary key |
|---|---|
| `networks` | `name` (equivalently `networkCode`) |
| `orders` | `name` (numeric id = last path segment) |
| `line_items` | `name` |
| `ad_units` | `name` |
| `placements` | `name` |
| `companies` | `name` |
| `delivery_report_daily` | (`date`, `line_item_id`) — `order_id` is functionally dependent on the line item; the key must be extended if more dimensions are added. |

Example response fragment proving the key (from `GET /v1/networks/123456/orders?pageSize=1`; shape per reference, values illustrative):

```json
{"orders":[{"name":"networks/123456/orders/789","displayName":"Q4 Campaign","status":"APPROVED","updateTime":"2026-11-01T10:00:00Z"}],"nextPageToken":"...","totalSize":42}
```

## **Object's ingestion type**

| Table | Type | Reasoning |
|---|---|---|
| `networks` | `snapshot` | No `updateTime`, no filter, tiny. |
| `orders` | `cdc` | `updateTime` is filterable and orderable. Deletes are soft: `status = DELETED`, `archived = true`; there is no deleted-records feed. Caveat: it is not documented whether delivery counters (`impressionsDelivered`, ...) bump `updateTime` (TBD); use `snapshot` for these counters if not. |
| `line_items` | `cdc` | `updateTime` filterable. Soft-deletes through `archived`/`status`. Same caveat for `stats.*`. |
| `ad_units` | `cdc` | `updateTime` filterable; `status = ARCHIVED` is the soft delete. |
| `placements` | `cdc` | `updateTime` filterable; `status = ARCHIVED`. |
| `companies` | `cdc` | `updateTime` filterable; no status/archive field, so hard deletes (if possible) would not be detected: a periodic full refresh is advisable (TBD). |
| `delivery_report_daily` | `cdc` (cursor `date`, key `date` + `line_item_id`; late-arriving restatement handled with a lookback re-read and upsert on the key) | New days are added; recent days can be revised. |

None of the tables is `cdc_with_deletes`: no endpoint returns hard-deleted records (not found in docs; TBD for completeness).

## **Read API for Data Retrieval**

### List endpoints (networks, orders, line_items, ad_units, placements, companies)

`GET https://admanager.googleapis.com/v1/networks/{networkCode}/{collection}` where collection is `orders | lineItems | adUnits | placements | companies`.

Query parameters (identical across these methods):

| Param | Required | Description |
|---|---|---|
| `pageSize` | no | Default 50, max 1000 (larger values coerced to 1000; negative = `INVALID_ARGUMENT`). |
| `pageToken` | no | From the previous `nextPageToken`. All other params must be identical to the call that produced the token, else `INVALID_ARGUMENT`. |
| `filter` | no | Filter expression (below), must be URL-encoded. |
| `orderBy` | no | Sort expression (syntax at `/ad-manager/api/beta/filters#order`). Not offered on `networks.list`. |
| `skip` | no | Number of resources to skip while paginating. |

`GET /v1/networks` (list) takes only `pageSize`, `pageToken`, `skip` and returns `{networks[], nextPageToken, totalSize}`. `GET /v1/networks/{networkCode}` returns a single Network.

Response: `{ "<collection>": [...], "nextPageToken": "...", "totalSize": N }`. The absence of `nextPageToken` (empty) is the only end-of-collection signal; a page may be short or empty and still have a next page.

Pagination loop: request with `pageSize=1000`, follow `nextPageToken` until empty.

Filter syntax (summary): double-quoted strings only, RFC 3339 timestamps, comparison operators (`=`, `>`, `<`, `>=`, `<=`, `:` for contains), uppercase `AND` / `OR` / `NOT`; note `OR` binds tighter than `AND`; use parentheses. Examples from the docs: `orders.updateTime > "2024-01-01T00:00:00-5:00"` (resource-prefixed form shown in docs), `displayName:"video"`. The per-method reference documents field names unprefixed (e.g. `updateTime`). Which form the server accepts for a bare field is TBD; verify live.

Filterable fields per table:

- orders: advertiser, agency, appliedTeams, archived, creator, displayName, endTime, externalOrderId, impressionsDelivered, name, poNumber, programmatic, salesperson, secondarySalespeople, secondaryTraffickers, startTime, status, totalClicksDelivered, totalViewableImpressionsDelivered, trafficker, **updateTime**
- line_items: archived, contractedUnitsBought, costType, createTime, dealInfo.externalDealId, deliveryRateType, displayName, endTime, environmentType, externalLineItemId, goal.units, lineItemType, missingCreatives, name, notes, order, orderDisplayName, priority, roadblockingType, startTime, stats.clicksDelivered, stats.impressionsDelivered, stats.viewableImpressionsDelivered, status, targeting.* (ad unit / placement / app), updateSource, **updateTime**, webPropertyCode
- ad_units: adUnitCode, ctvApplication, displayName, effectiveAdsenseEnabled, explicitlyTargeted, externalSetTopBoxChannelId, hasChildren, name, parentAdUnit, status, teams, **updateTime**
- placements: description, displayName, name, placementCode, status, targetedAdUnits, **updateTime**
- companies: address, comment, creditStatus, displayName, email, externalId, fax, name, phone, thirdPartyCompanyId, type, **updateTime**

Incremental read for the `cdc` tables:

- cursor: `updateTime` (stored as the max `updateTime` seen);
- request: `filter=updateTime > "<cursor>"` (or `>=` with a small overlap), `orderBy=updateTime` (ascending default direction: TBD, check the `order` section of the filters page), `pageSize=1000`;
- on first run omit the filter;
- keep upsert semantics by primary key `name`; re-reading the overlap is idempotent.
- Include archived/deleted rows: the docs do not say list hides archived resources by default (TBD); if hidden, add a filter such as `status = ARCHIVED` OR-ed with the active filter, or `archived = true` for orders/line items.

Example:

```bash
curl -G -H "Authorization: Bearer $T" \
  "https://admanager.googleapis.com/v1/networks/123456/lineItems" \
  --data-urlencode 'pageSize=1000' \
  --data-urlencode 'filter=updateTime > "2026-12-01T00:00:00Z"' \
  --data-urlencode 'orderBy=updateTime'
```

Get-by-id (used rarely): `GET /v1/networks/{n}/orders/{id}` etc. (`name` path param, empty body, same scopes). `get` methods exist for every resource above.

### delivery_report_daily (asynchronous report)

Steps (all under `https://admanager.googleapis.com/v1`):

1. **Create** (once; or reuse): `POST /v1/networks/{networkCode}/reports` with body

```json
{
  "displayName": "lakeflow_delivery_report_daily",
  "visibility": "HIDDEN",
  "reportDefinition": {
    "dimensions": ["DATE","ORDER_ID","ORDER_NAME","LINE_ITEM_ID","LINE_ITEM_NAME"],
    "metrics": ["AD_SERVER_IMPRESSIONS","AD_SERVER_CLICKS","AD_SERVER_CTR","AD_SERVER_ACTIVE_VIEW_VIEWABLE_IMPRESSIONS","AD_SERVER_REVENUE"],
    "dateRange": { "relative": "YESTERDAY" },
    "reportType": "HISTORICAL"
  }
}
```

(The body structure — `displayName`, `reportDefinition.dimensions/metrics/dateRange.relative/reportType` — is taken from the official create-report samples. The fixed-range form of `dateRange` (start/end date objects) is defined on the `DateRange` reference: exact field names TBD.) The report can also be patched (`PATCH`) per run with a new date range, or a new report created per run: TBD which is preferable. The create call is a write; whether `admanager.readonly` allows `reports.create`/`run` is not stated in the pages read: TBD, likely requires `admanager` scope. Needs verification live.
2. **Run**: `POST /v1/networks/{n}/reports/{reportId}:run` (empty body). Returns a long-running `Operation`.
3. **Poll**: `GET /v1/{operation.name}` (`networks.operations.get`). Docs: "Poll every 5 seconds initially, with an exponential backoff". When `done` is true, `response` is a `RunReportResponse` with `reportResult` = `networks/{n}/reports/{reportId}/results/{resultId}`.
4. **Fetch**: `GET /v1/networks/{n}/reports/{reportId}/results/{resultId}:fetchRows?pageSize=10000&pageToken=...`. `pageSize` default 1000, max 10000. Response: `rows[]`, `runTime`, `dateRanges[]`, `comparisonDateRanges[]`, `totalRowCount` and `dateRanges` only on the first page, `nextPageToken`. Rows are returned in the report's `sorts` order.

Incremental strategy: cursor = `date`; each run re-reads from `max(date) - lookback` through yesterday (lookback default suggestion: 3 days, a connector option; ad-server numbers, e.g. clicks, take ~30 minutes to appear and recent days can be restated), upsert on (`date`, `line_item_id`). First run: start from a configurable `start_date`. The current partial day is excluded.

Deleted records: not applicable (aggregate facts).

Rate limits / quotas: **TBD** — the REST docs pages read (reference, authentication, pagination, reports, filters) state no numeric quota. The report-run guidance (poll every 5 s with exponential backoff) is the only throttle guidance. Implement exponential backoff on HTTP 429 / 5xx and honor `Retry-After` when present.

## **Field Type Mapping**

| API type | Spark / standard type | Notes |
|---|---|---|
| string | StringType | resource names kept verbatim; add derived numeric id columns optionally |
| string (int64 format) | LongType | int64 values arrive as JSON strings; cast |
| integer | LongType (or IntegerType for `priority`, `autoExtensionDays`) | |
| number | DoubleType | e.g. `LineItemDiscount.discount` |
| boolean | BooleanType | |
| string (Timestamp, RFC 3339) | TimestampType | parse incl. 0/3/6/9 fractional digits and offsets |
| string (Duration `"3.5s"`) | StringType (or DoubleType seconds) | |
| enum | StringType | keep the enum name |
| `Money` | StructType | exact fields (`currencyCode`, `units` int64 string, `nanos`) not captured in the pages read: TBD; follows the standard Google `Money` type |
| repeated string | ArrayType(StringType) | |
| repeated message / nested object (`appliedLabels`, `targeting`, `frequencyCaps`, ...) | ArrayType(StructType) or StringType JSON | recommend JSON string for `targeting`, `creativePlaceholders`, `customFieldValues` given depth and TBD nested definitions |
| report `DATE` dimension | DateType | |
| report metric, Data format INTEGER | LongType | |
| report metric, Data format PERCENT / DOUBLE | DoubleType | |
| report metric, Data format MONEY | LongType micros or DecimalType | TBD: the money representation inside `ReportValue` was not captured |

Notes: "Output only" fields are always populated by the server; `input only` fields never appear in reads. Missing optional fields are omitted from JSON (treat as null). Unknown future enum values must be tolerated (the API states new values may be added).

## Known Quirks and Open Questions

- Auth used by the connector: OAuth web-application flow with a stored `client_id` / `client_secret` / `refresh_token` (scope `https://www.googleapis.com/auth/admanager`), exchanged at `https://oauth2.googleapis.com/token` with plain HTTP. The service-account flow described above is not implemented by the connector.
- The REST API is new (GA 2026-12-08); some docs still sit under `/api/beta/`. Re-verify before implementation.
- `OR` binds tighter than `AND` in filter expressions.
- Visibility: `HIDDEN` reports created via the API do not appear in the UI.
- Data scope depends on the service account user's Ad Manager role and teams; missing rows often mean missing team access, not an API fault.
- Pages can be empty/short while `nextPageToken` is still set.
- Deprecated field: `AdUnit.externalSetTopBoxChannelId`.
- `Order.effectiveAppliedLabels` and other derived fields are assigned by Google.

## Deferred Tables

None of the requested tables were deferred. Other REST resources noted but out of scope: `adUnitSizes`, `lineItemTemplates`, `lineItems.creatives`, `proposalLineItems`, `contacts`, `teams`, `users`, `labels`, `customFields`.

## **Sources and References**

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|---|---|---|---|---|
| Official Docs | https://developers.google.com/ad-manager/api/beta/reference/rest | 2026-12-17 | High | Resource list, base URL `admanager.googleapis.com/v1` |
| Official Docs | https://developers.google.com/ad-manager/api/beta/reference/rest/v1/networks | 2026-12-17 | High | Network schema |
| Official Docs | https://developers.google.com/ad-manager/api/beta/reference/rest/v1/networks/get and /list | 2026-12-17 | High | Network get/list params, scopes |
| Official Docs | https://developers.google.com/ad-manager/api/beta/reference/rest/v1/networks.orders and /list | 2026-12-17 | High | Order schema, status enum, list params, filterable fields |
| Official Docs | https://developers.google.com/ad-manager/api/beta/reference/rest/v1/networks.lineItems and /list | 2026-12-17 | High | LineItem schema, filterable fields |
| Official Docs | https://developers.google.com/ad-manager/api/beta/reference/rest/v1/networks.adUnits and /list | 2026-12-17 | High | AdUnit schema, filterable fields |
| Official Docs | https://developers.google.com/ad-manager/api/beta/reference/rest/v1/networks.placements and /list | 2026-12-17 | High | Placement schema, filterable fields |
| Official Docs | https://developers.google.com/ad-manager/api/beta/reference/rest/v1/networks.companies and /list | 2026-12-17 | High | Company schema, filterable fields |
| Official Docs | https://developers.google.com/ad-manager/api/beta/reference/rest/v1/networks.reports (and /run, networks.reports.results/fetchRows, networks.operations/get) | 2026-12-17 | High | ReportDefinition, dimension/metric enums, run/poll/fetch protocol, pageSize limits |
| Official Docs | https://developers.google.com/ad-manager/api/beta/reports | 2026-12-17 | High | Create/run/poll/fetch walkthrough, row shape |
| Official Docs | https://developers.google.com/ad-manager/api/beta/authentication | 2026-12-17 | High | OAuth2, scopes, service account user setup |
| Official Docs | https://developers.google.com/ad-manager/api/beta/pagination | 2026-12-17 | High | pageSize/nextPageToken semantics |
| Official Docs | https://developers.google.com/ad-manager/api/beta/filters | 2026-12-17 | High | Filter grammar, `OR` precedence, URL encoding |
| Official Docs | https://developers.google.com/ad-manager/api/docs/release-notes | 2026-12-17 | High | REST API GA, SOAP deprecation |
| Third-party connectors | not consulted | n/a | n/a | Not researched in this pass; all content is from official Google docs only. Cross-referencing against a second source was therefore not done (the official reference is authoritative and self-consistent across the pages above). |

Conflicts: none found between official pages. Gaps are marked `TBD:`/"TBD" inline.
