# **Amazon Ads API Documentation**

Scope of this document (Sponsored Products only): `profiles`, `sp_campaigns`, `sp_ad_groups`, `sp_keywords`, `sp_campaigns_report_daily`. Other objects in comparable connectors are listed under "Deferred Tables".

## **Authorization**

- **Preferred (only) method: Login with Amazon (LWA) OAuth 2.0 refresh-token flow.** The connector does not run a user-facing OAuth flow. It **stores** `client_id`, `client_secret`, `refresh_token` and exchanges them for an access token at runtime. Users obtain the refresh token once, outside the connector (Amazon Ads "generate API tokens" guide).
- Token refresh: `POST https://api.amazon.com/auth/o2/token` (the reference connector uses this NA host for all regions), `Content-Type: application/x-www-form-urlencoded`, body `grant_type=refresh_token&refresh_token=...&client_id=...&client_secret=...`. Response contains `access_token` (Bearer, ~3600 s), `token_type`, `expires_in`. the reference connector treats HTTP 400/401 with `error` in (`invalid_grant`, `invalid_permissions`) as a config error. Regional LWA hosts (`api.amazon.co.uk`, `api.amazon.co.jp`) exist; the connector should use the NA host as the reference connector does (TBD: not verified that EU/FE refresh tokens work against NA host in every case; the reference connector relies on it).
- Headers on every Ads API call:
  - `Authorization: Bearer <access_token>`
  - `Amazon-Advertising-API-ClientId: <client_id>`
  - `Amazon-Advertising-API-Scope: <profileId>` — required for every call except `GET /v2/profiles`.
- Regional API host (config `region`, default `NA`): NA `https://advertising-api.amazon.com`, EU `https://advertising-api-eu.amazon.com`, FE `https://advertising-api-fe.amazon.com`. A profile listing only returns profiles of the region whose host is called.
- Connector config: `client_id`, `client_secret`, `refresh_token`, `region`, optional `start_date` (YYYY-MM-DD), optional `profiles` (list of profile IDs), optional `marketplace_ids`, optional `look_back_window` (default 3 days).

Example:
```
curl -X GET "https://advertising-api.amazon.com/v2/profiles?profileTypeFilter=seller,vendor&accessLevel=view" \
  -H "Authorization: Bearer $ACCESS_TOKEN" -H "Amazon-Advertising-API-ClientId: $CLIENT_ID"
```
Alternatives (not used): none documented for Ads API other than LWA OAuth.

## **Object List**

Static list (no discovery API). Profiles is the parent; all other objects are read **per profile** (loop over profiles, send each `profileId` in `Amazon-Advertising-API-Scope`).

| Table | Endpoint | Layer |
|---|---|---|
| `profiles` | `GET /v2/profiles` | top level |
| `sp_campaigns` | `POST /sp/campaigns/list` | child of profile |
| `sp_ad_groups` | `POST /sp/adGroups/list` | child of profile |
| `sp_keywords` | `POST /sp/keywords/list` | child of profile |
| `sp_campaigns_report_daily` | `POST /reporting/reports` (reportTypeId `spCampaigns`, timeUnit `DAILY`) | child of profile |

Profile filtering: the reference connector reads `v2/profiles?profileTypeFilter=seller,vendor&accessLevel=view` (agency-type profiles ignored) and keeps profiles matching config `profiles` OR `marketplace_ids` (no filter = all).

## **Object Schema**

Schemas are static (no schema API). Fields below are from the the reference connector manifest JSON schemas (Medium confidence); nested objects are returned as-is by the API.

### profiles
| Field | Type |
|---|---|
| `profileId` | integer (int64) |
| `countryCode` | string |
| `currencyCode` | string |
| `dailyBudget` | number |
| `timezone` | string |
| `accountInfo` | struct: `marketplaceStringId` string, `id` string, `type` string (seller/vendor/agency), `name` string, `subType` string, `validPaymentMethod` boolean |

Example response item:
```json
{"profileId":1234567890,"countryCode":"US","currencyCode":"USD","timezone":"America/Los_Angeles",
 "accountInfo":{"marketplaceStringId":"ATVPDKIKX0DER","id":"A1SELLER","type":"seller","name":"Acme","validPaymentMethod":true}}
```

### sp_campaigns (response key `campaigns`)
`campaignId` string, `portfolioId` string, `name` string, `targetingType` string (`MANUAL`/`AUTO`), `state` string (`ENABLED`/`PAUSED`/`ARCHIVED`), `startDate` string (YYYY-MM-DD), `endDate` string, `budget` object, `dynamicBidding` object, `tags` object (string map), `extendedData` object.
the reference connector declares `budget`, `dynamicBidding`, `extendedData` as free-form objects. Typical content from Amazon's SP v3 docs: `budget {budgetType, budget}`, `dynamicBidding {strategy, placementBidding[{placement, percentage}]}`, `extendedData {creationDateTime, lastUpdateDateTime, servingStatus, servingStatusDetails[]}` — TBD: sub-field lists not verified against the official OpenAPI (page is JS-rendered and could not be fetched); store these as structs/JSON string and verify in live test. `extendedData` is only populated when `includeExtendedDataFields=true` in the request (TBD: verify; reported by a secondary source).
`profileId` is not in the response; the connector must add it from the request scope.

### sp_ad_groups (response key `adGroups`)
`adGroupId` string, `campaignId` string, `name` string, `defaultBid` number, `state` string, `extendedData` object.

### sp_keywords (response key `keywords`)
`keywordId` string, `campaignId` string, `adGroupId` string, `keywordText` string, `state` string, `nativeLanguageLocale` string, `extendedData` object.
TBD: the API also returns `matchType` (EXACT/PHRASE/BROAD), `bid` and `nativeLanguageKeyword` per Amazon SP v3 docs, but the reference connector's schema omits them; confirm in live run and include if present.

### sp_campaigns_report_daily
Columns requested (the report file contains exactly the requested columns, keys equal column names). Types per the reference connector schema:
- strings: `date` (YYYY-MM-DD), `campaignName`, `campaignId`, `campaignStatus`, `campaignApplicableBudgetRuleId`, `campaignApplicableBudgetRuleName`
- numbers: `campaignBudgetAmount`, `campaignRuleBasedBudgetAmount`, `cost`, `sales1d`, `sales7d`, `sales14d`, `sales30d`, `attributedSalesSameSku1d`, `attributedSalesSameSku7d`, `attributedSalesSameSku14d`, `attributedSalesSameSku30d`
- integers: `impressions`, `clicks`, `purchases1d`, `purchases7d`, `purchases14d`, `purchases30d`, `purchasesSameSku1d`, `purchasesSameSku7d`, `purchasesSameSku14d`, `purchasesSameSku30d`, `unitsSoldClicks1d`, `unitsSoldClicks7d`, `unitsSoldClicks14d`, `unitsSoldClicks30d`, `unitsSoldSameSku1d`, `unitsSoldSameSku7d`, `unitsSoldSameSku14d`, `unitsSoldSameSku30d`
- Added by the connector (not in the API file): `profileId` (from request scope). The reference connector additionally adds `reportDate` (= slice end date; not needed).

## **Get Object Primary Keys**

Static (no API):
- `profiles`: `profileId`
- `sp_campaigns`: `profileId` + `campaignId`
- `sp_ad_groups`: `profileId` + `adGroupId`
- `sp_keywords`: `profileId` + `keywordId`
- `sp_campaigns_report_daily`: `profileId` + `date` + `campaignId` (reference connector)

`profileId` (added by the connector from the request scope) is part of the child-table keys to avoid cross-profile ID collisions.

## **Object's ingestion type**

| Table | Type | Rationale |
|---|---|---|
| `profiles` | `snapshot` | No cursor, tiny list. |
| `sp_campaigns` | `snapshot` | The list API is read in full per profile each run; the incremental cursor is not used because the documented list filters (state, ids, name, portfolio) have no updated-since option. Deletes are soft: archived campaigns stay in the list with `state=ARCHIVED`, so a full snapshot that includes `ARCHIVED` captures them. |
| `sp_ad_groups` | `snapshot` | Same. |
| `sp_keywords` | `snapshot` | Same. |
| `sp_campaigns_report_daily` | `append` | Daily rows keyed by `date`; late attribution restates recent days, so re-read a lookback window and upsert on PK (if the framework needs `cdc`, treat as `cdc` with cursor `date`, no deletes). Recommended: `cdc` semantic with PK `profileId,date,campaignId`. |
| `sp_campaigns_report_daily` | `append` | Daily rows keyed by `date`; cursor `date` with a lookback window (default 3 days) re-read each run. Late attribution can restate recent days, and the PK `profileId,date,campaignId` lets re-read rows overwrite earlier ones. No deletes. |
## **Read API for Data Retrieval**

### profiles
`GET {host}/v2/profiles?profileTypeFilter=seller,vendor&accessLevel=view`; no pagination; response is a JSON array (extract path `[]`). No scope header.

### sp_campaigns / sp_ad_groups / sp_keywords (list endpoints)
`POST {host}/sp/campaigns/list`, `/sp/adGroups/list`, `/sp/keywords/list`. Headers: scope + client id + versioned media types (a plain `application/json` may return 415):

| Table | Content-Type / Accept | Response array |
|---|---|---|
| sp_campaigns | `application/vnd.spCampaign.v3+json` | `campaigns` |
| sp_ad_groups | `application/vnd.spAdGroup.v3+json` | `adGroups` |
| sp_keywords | `application/vnd.spKeyword.v3+json` | `keywords` |

Body (JSON): `maxResults` (int, the reference connector uses 100; max 100 per secondary source), `nextToken` (string, from previous response; absent on the last page), optional `stateFilter: {"include": ["ENABLED","PAUSED","ARCHIVED"]}` (TBD: official form is an array; the reference connector renders a comma-joined string — use an array), optional id filters (`campaignIdFilter`, `adGroupIdFilter`, etc.).
```
curl -X POST https://advertising-api.amazon.com/sp/campaigns/list \
 -H "Authorization: Bearer $T" -H "Amazon-Advertising-API-ClientId: $C" -H "Amazon-Advertising-API-Scope: $PROFILE" \
 -H "Accept: application/vnd.spCampaign.v3+json" -H "Content-Type: application/vnd.spCampaign.v3+json" \
 -d '{"maxResults":100,"stateFilter":{"include":["ENABLED","PAUSED","ARCHIVED"]}}'
```
Response: `{"campaigns":[...],"nextToken":"...","totalResults":N}`. Loop sending `nextToken` until absent. Full snapshot per profile each run.
Error handling (reference connector): 429 -> honor `Retry-After` (cap 900 s); 500/502/503/504 -> retry with backoff; for ad-group-related requests 400/404/422 are ignored per profile (profile may not support the call); a profile that fails with "Not authorized to access scope" is a config error (skip/flag).

### sp_campaigns_report_daily (async Reporting v3)
1. Create: `POST {host}/reporting/reports`, headers scope + client id, `Content-Type: application/vnd.createasyncreportrequest.v3+json`. Body:
```json
{"name":"campaigns report daily 2026-11-01","startDate":"2026-11-01","endDate":"2026-11-30",
 "configuration":{"adProduct":"SPONSORED_PRODUCTS","reportTypeId":"spCampaigns","groupBy":["campaign"],
  "columns":["date","campaignName","campaignId","campaignStatus","campaignBudgetAmount","campaignRuleBasedBudgetAmount","campaignApplicableBudgetRuleId","campaignApplicableBudgetRuleName","impressions","clicks","cost","purchases1d","purchases7d","purchases14d","purchases30d","purchasesSameSku1d","purchasesSameSku7d","purchasesSameSku14d","purchasesSameSku30d","unitsSoldClicks1d","unitsSoldClicks7d","unitsSoldClicks14d","unitsSoldClicks30d","sales1d","sales7d","sales14d","sales30d","attributedSalesSameSku1d","attributedSalesSameSku7d","attributedSalesSameSku14d","attributedSalesSameSku30d","unitsSoldSameSku1d","unitsSoldSameSku7d","unitsSoldSameSku14d","unitsSoldSameSku30d"],
  "filters":[],"timeUnit":"DAILY","format":"GZIP_JSON"}}
```
   Response: `{"reportId":"...","status":"PENDING",...}`. HTTP 425 on create means a duplicate report request already exists (the reference connector ignores 425 and reuses; TBD: the duplicate's reportId is in the error `detail` text).
2. Poll: `GET {host}/reporting/reports/{reportId}` (scope + client id headers). `status`: `PENDING`/`PROCESSING` (running), `COMPLETED`, `FAILED`. Completed response has `url` (pre-signed). Poll every ~30-60 s with backoff; generation can take minutes to hours. 401 during polling: refresh token and retry.
3. Download: `GET <url>` with **no** Authorization header; body is gzip-compressed JSON array (decode gzip -> JSON list; the reference connector applies GzipDecoder, possibly twice, so check magic bytes `1f 8b`).

Incremental strategy (reference connector): cursor `date`; window step 30 days (max report span per request: TBD, the reference connector uses 30); `lookback_window` default 3 days subtracted from stored cursor; start = config `start_date` or yesterday, clamped to not earlier than today-60 days (the reference connector's min; another connector vendor states SP v3 retention is 95 days — use 60 by default, TBD configurable up to 95); end = today (UTC; today's data is partial — consider end = yesterday, TBD). Reports are per profile; dates are in the profile's timezone. Each request covers one profile and yields one row per campaign per day with activity (days with no activity are absent). Deletes: none.

Rate limits: not published as fixed numbers in sources reviewed (TBD). Amazon throttles per-endpoint with HTTP 429 and `Retry-After`; the reporting API additionally limits concurrent/duplicate report requests. Run profiles sequentially or with small parallelism (the reference connector default 14 workers).

## **Field Type Mapping**

| Amazon type | Spark type |
|---|---|
| profileId (int64) | LongType |
| string IDs (campaignId, adGroupId, keywordId, portfolioId) | StringType (API returns them as strings) |
| string enums (state, targetingType, campaignStatus) | StringType |
| `date` / `startDate` / `endDate` (YYYY-MM-DD) | StringType, or DateType for report `date` |
| money/metric decimals (cost, sales*, defaultBid, budget amounts, dailyBudget) | DoubleType (TBD: DecimalType if precision needed) |
| counts (impressions, clicks, purchases*, unitsSold*) | LongType |
| objects (accountInfo, budget, dynamicBidding, extendedData) | StructType / MapType; `tags` is a string map |
| boolean (validPaymentMethod) | BooleanType |

Notes: all the reference connector fields are nullable. Currency is per profile (`currencyCode`). Attribution windows (1d/7d/14d/30d) are separate columns; column availability varies by marketplace.

## Known Quirks
- Versioned vendor media types are mandatory for SP v3 list calls.
- `/v2/profiles` is the only call without a scope header; region host must match the profile's region.
- Agency-type profiles are unsupported (filter to seller/vendor).
- Report data retention (60 days in the reference connector config, 95 days per vendor-comparison docs) limits historical backfill.
- Official Amazon docs pages are JavaScript-rendered and could not be fetched in this session, so schemas rest on the reference connector's manifest plus secondary summaries; items marked TBD should be verified in the live run.

## Deferred Tables
Portfolios; sponsored_product_ads, negative keywords, campaign negative keywords, targetings; all Sponsored Brands and Sponsored Display objects (different endpoints, offset paging, 60-day caps); other report variants (ad groups, keywords, search terms, ads, targets, ASINs, non-daily) — same async flow as `sp_campaigns_report_daily`, easy to add later; bid recommendation / attribution reports.

## Sources and References

| Source | URL | Confidence | Used for |
|---|---|---|---|
| Reference connector implementation (manifest/source dir) | n/a | Medium | Endpoints, headers, pagination, schemas, PKs, report body/columns, cursor/lookback, error handling, OAuth |
| Reference connector implementation (manifest/source dir) | n/a | Medium | Reference |
| Amazon Ads API docs (SP v3 openapi; page not renderable here) | https://advertising.amazon.com/API/docs/en-us/sponsored-products/3-0/openapi/prod | High (not read) | Pointer for TBD verification |
| Amazon Ads report types | https://advertising.amazon.com/API/docs/en-us/guides/reporting/v3/report-types | High (not read directly) | Via run baseline |
| Amazon Ads generate API tokens | https://advertising.amazon.com/API/docs/en-us/get-started/generate-api-tokens | High (not read directly) | Auth flow pointer |
| Login with Amazon auth-code grant | https://developer.amazon.com/docs/login-with-amazon/authorization-code-grant.html | High (via search summary) | Token refresh |
| Reference connector implementation (manifest/source dir) | n/a | Medium | Retention, deletes |
| Web-search summaries (withone.ai, deltologic, techesthete, python-amazon-ad-api docs) | e.g. https://python-amazon-ad-api.readthedocs.io/en/latest/api/reports.html | Low | Content-Type, report flow cross-check |

Conflict handling: the reference connector's `stateFilter` is a comma-joined string while secondary sources show an array; the array form is the documented one and is preferred. the reference connector's keyword schema omits `matchType`/`bid`; flagged TBD.
