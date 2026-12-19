# **Apple Search Ads (Apple Ads Campaign Management API v5) API Documentation**

> **LIFECYCLE WARNING (read first).** Apple's docs state that the *Apple Ads Campaign Management API* (v5, base `https://api.searchads.apple.com/api/v5`, documented here) is **deprecated and will be sunset on January 26, 2027**. It is superseded by the *Apple Ads Platform API* (v1, base `https://api.ads.apple.com/v1`, first released August 2026; v1.1 current). This document specifies the six requested tables against v5 because that is what the reference implementation and the available schemas cover. See "Known Quirks / Migration" at the end for what changes in the Platform API. A connector built only on v5 stops working after the sunset date.

## **Authorization**

**Preferred (only) method: OAuth 2.0 client-credentials grant with an ES256-signed JWT client secret.** Apple documents this as the sole supported method for the v5 API (it replaced the older key/certificate auth).

One-time user setup (done outside the connector, in the Apple Ads UI):
1. An account administrator invites a user with an API role (e.g. "API Account Read Only" is sufficient for read; "API Account Manager" also works).
2. Generate an EC key pair: `openssl ecparam -genkey -name prime256v1 -noout -out private-key.pem`; extract the public key (`openssl ec -in private-key.pem -pubout -out public-key.pem`); upload the public key under Account Settings > API. Apple then shows `clientId`, `teamId`, `keyId`.
3. Build a client-secret JWT: header `{"alg":"ES256","kid":"<keyId>"}`; payload `{"iss":"<teamId>","iat":<unix now>,"exp":<unix, < 180 days after iat>,"aud":"https://appleid.apple.com","sub":"<clientId>"}`; sign with the private key.

Connector inputs (stored in the connection; the connector does **not** run any user-facing flow):
- `org_id` (integer) - the organization id, sent on every API call
- `client_id` (string) - e.g. `SEARCHADS.<uuid>`
- `client_secret` (string, secret) - the signed JWT (max validity 180 days; must be regenerated and re-entered before expiry)
- optional: `start_date`, `lookback_window` (days), `timezone` (`UTC` or `ORTZ`)

TBD: whether the connector should instead accept the private key + team id + key id and mint the JWT itself (would remove the 180-day manual rotation). Official docs describe JWT creation as the caller's job; the reference implementation takes a pre-made JWT.

Token request (exchange at runtime; token TTL is 3600 s, re-request when expired or on 401):
```bash
curl -X POST 'https://appleid.apple.com/auth/oauth2/token' \
  -H 'Host: appleid.apple.com' \
  -H 'Content-Type: application/x-www-form-urlencoded' \
  --data-urlencode 'grant_type=client_credentials' \
  --data-urlencode 'scope=searchadsorg' \
  --data-urlencode 'client_id=<CLIENT_ID>' \
  --data-urlencode 'client_secret=<CLIENT_SECRET_JWT>'
```
(Apple's own example puts the same four parameters in the query string of the POST URL; the reference implementation does that too. Both are form-style parameters.) Response:
```json
{"access_token":"<opaque>","token_type":"Bearer","expires_in":3600,"scope":"searchadsorg"}
```

Authenticated API call - two headers are required on every call:
```bash
curl 'https://api.searchads.apple.com/api/v5/campaigns?limit=1000&offset=0' \
  -H 'Authorization: Bearer <access_token>' \
  -H 'X-AP-Context: orgId=<org_id>'
```
`X-AP-Context` is not needed for Get-User-ACL / Get-Me-Details. Errors: 401 (token invalid/expired -> refresh and retry once; if it persists the client-secret JWT has probably expired), 403 (API user lacks a role on that org), 429 (rate limited), 500 (retry).

## **Object List**

The object list is **static** (the API exposes no endpoint that enumerates tables). The six tables in scope, and how they are layered:

| Table | Source endpoint | Layering |
|---|---|---|
| `campaigns` | `GET /campaigns` | top level (per org) |
| `ad_groups` | `GET /campaigns/{campaignId}/adgroups` | child of campaigns (iterate every campaign id) |
| `keywords` | `GET /campaigns/{campaignId}/adgroups/{adGroupId}/targetingkeywords` | child of ad_groups (iterate every campaign/ad group pair) |
| `ads` | `GET /campaigns/{campaignId}/adgroups/{adGroupId}/ads` | child of ad_groups |
| `campaign_report_daily` | `POST /reports/campaigns` | org-level report, one request per day (or date range) |
| `keyword_report_daily` | `POST /reports/campaigns/{campaignId}/keywords` | child of campaigns (one report request per campaign per day/range) |

The v5 API also has ad-group reports (`POST /reports/campaigns/{campaignId}/adgroups`), ad reports (`POST /reports/campaigns/{campaignId}/ads`), search-term reports, impression-share reports, negative keywords, creatives, budget orders etc. These are out of scope for this batch (see Deferred Tables).

Note: the reference implementation names the streams `adgroups`, `campaigns_report_daily`, `keywords_report_daily`; this connector uses the table names `ad_groups`, `campaign_report_daily`, `keyword_report_daily` as requested.

## **Object Schema**

There is no schema-discovery endpoint; schemas are static and documented in Apple's data-object pages (Campaign, AdGroup, Keyword, Ad, ReportingCampaign, ReportingKeyword, SpendRow/ExtendedSpendRow). Field types below combine Apple's docs (field names/semantics) with the reference implementation's JSON schema (types; it was validated against live data). Money is always an object `Money = {amount: string, currency: string}` (amount is a decimal **string**). Timestamps are ISO-8601 strings without timezone in some responses (e.g. `2024-04-08T16:53:17.457`) and with `Z` in others (e.g. `2024-10-08T00:18:37.606Z`); all are UTC.

### campaigns (`GET /campaigns`)
| Field | Type | Notes |
|---|---|---|
| id | integer | campaign id (primary key) |
| orgId | integer | owning org |
| name | string | unique within org |
| adamId | integer | App Store app id |
| adChannelType | string | `SEARCH`, `DISPLAY` (see AdChannelType) |
| billingEvent | string | e.g. `TAPS`, `IMPRESSIONS` |
| biddingStrategy | string/null | `MANUAL_CPT` (default) or `MAX_CONVERSIONS` |
| targetCpa | Money/null | required when `biddingStrategy=MAX_CONVERSIONS` |
| budgetAmount | Money/null | total budget |
| dailyBudgetAmount | Money | daily budget |
| budgetOrders | array | budget order ids (line-of-credit campaigns only); element type TBD (docs say "budget orders", reference schema untyped array) |
| countriesOrRegions | array<string> | alpha-2 codes |
| countryOrRegionServingStateReasons | object (map) | per-country reasons the campaign isn't running; value shape TBD |
| creationTime | string | |
| modificationTime | string | |
| startTime | string | |
| endTime | string/null | |
| deleted | boolean | soft-delete flag |
| displayStatus | string | resolved status |
| servingStatus | string | |
| servingStateReasons | array/null | reference schema types it as null; docs say "list of reasons" |
| status | string | user-controlled `ENABLED`/`PAUSED` |
| paymentModel | string | `PAYG` or `LOC` |
| locInvoiceDetails | object | `billingContactEmail`, `buyerEmail`, `buyerName`, `clientName` (nullable), `orderNumber` (nullable) |
| sapinLawResponse | string | present in live data / reference schema; not in the Campaign doc page |
| supplySources | array<string> | e.g. `APPSTORE_SEARCH_RESULTS` |

### ad_groups (`GET /campaigns/{campaignId}/adgroups`)
| Field | Type | Notes |
|---|---|---|
| id | integer | ad group id (primary key) |
| campaignId | integer | parent |
| orgId | integer | |
| name | string | |
| automatedKeywordsOptIn | boolean | Search Match |
| automatedKeywordsRequired | boolean/null | read-only: automated ad group |
| biddingStrategy | string/null | |
| cpaGoal | Money/null | reference schema types as null |
| defaultBidAmount | Money | |
| pricingModel | string | e.g. `CPC`, `CPM` |
| paymentModel | string | documented in AdGroup doc; not in reference schema (TBD if returned) |
| creationTime | string | in reference schema; not in AdGroup doc page |
| modificationTime | string | |
| startTime | string | |
| endTime | string/null | |
| deleted | boolean | |
| displayStatus | string | |
| servingStatus | string | |
| servingStateReasons | array<string>/null | |
| status | string | |
| targetingDimensions | object | keys: `adminArea`, `age`, `appCategories`, `appDownloaders`, `country`, `daypart`, `deviceClass`, `gender`, `locality`. Each is null or `{included: [...], excluded: [...]}`; `age.included[]` elements are `{minAge: int/null, maxAge: int/null}`; `appCategories` lists are integers; others are strings. Store as a nested struct or JSON string (`additionalProperties` is open). |

### keywords (`.../targetingkeywords`)
| Field | Type | Notes |
|---|---|---|
| id | integer | keyword id (primary key) |
| adGroupId | integer | parent |
| campaignId | integer | in Keyword doc/reference schema; not shown in Apple's list example response - TBD if always present, otherwise inject from the parent slice |
| text | string | keyword text |
| matchType | string | `BROAD` / `EXACT` |
| bidAmount | Money | null -> ad group default bid |
| status | string | `ACTIVE` / `PAUSED` |
| creationTime | string | in reference schema; absent in Apple's example response |
| modificationTime | string | |
| deleted | boolean | |

Example (Apple docs):
```json
{"id":542370642,"adGroupId":542317095,"text":"targeting keyword example 1","status":"ACTIVE","matchType":"BROAD","bidAmount":{"amount":"100","currency":"USD"},"modificationTime":"2024-04-08T16:53:17.457","deleted":false}
```

### ads (`.../adgroups/{adGroupId}/ads`)
| Field | Type | Notes |
|---|---|---|
| id | integer | ad id (primary key) |
| orgId | integer | |
| campaignId | integer | |
| adGroupId | integer | |
| creativeId | integer | |
| name | string | |
| creativeType | string | e.g. `CUSTOM_PRODUCT_PAGE`, `DEFAULT_PRODUCT_PAGE` |
| status | string | |
| servingStatus | string | |
| servingStateReasons | array<string>/null | |
| deleted | boolean | |
| creationTime | string | |
| modificationTime | string | |

Example (Apple docs): `{"id":573408745,"orgId":39872140,"campaignId":570798765,"adGroupId":570798765,"creativeId":94895512,"name":"Trip Trek custom product page variation","creativeType":"CUSTOM_PRODUCT_PAGE","status":"PAUSED","servingStatus":"NOT_RUNNING","servingStateReasons":["PAUSED_BY_USER"],"deleted":false,"creationTime":"2024-10-08T00:18:37.606Z","modificationTime":"2024-10-09T00:18:37.606Z"}`

### campaign_report_daily (`POST /reports/campaigns`)
Response envelope: `{"data":{"reportingDataResponse":{"row":[ ... ],"grandTotals":...}},"pagination":{...},"error":null}`. Each `row`:
| Field | Type | Notes |
|---|---|---|
| metadata | object | ReportingCampaign: `adChannelType`, `app{adamId:int, appName:string}`, `billingEvent`, `biddingStrategy`, `targetCpa` (Money), `campaignId` int, `campaignName`, `campaignStatus`, `countriesOrRegions` array<string>, `countryOrRegion` string (present because of groupBy), `countryOrRegionServingStateReasons` object, `dailyBudget` Money, `totalBudget` Money/null, `deleted` bool, `displayStatus`, `modificationTime`, `orgId` int, `servingStateReasons`, `servingStatus`, `supplySources` array<string> |
| granularity | array<DailyRow> | one element per day in the requested range (with `granularity: DAILY`) |
| other | boolean | true for the aggregate "other" bucket (records collapsed when too small) |
| total | object | present only if `returnRowTotals=true`; not used |

Each `granularity[]` element (ExtendedSpendRow): `date` (string; **docs say format `MM-DD-YYYY HH`, reference schema treats as string - TBD verify actual format on live response**), `impressions` int, `taps` int, `ttr` number, `localSpend` Money, `avgCPT` Money, `avgCPM` Money, `tapInstalls` int, `tapNewDownloads` int, `tapRedownloads` int, `tapInstallCPI` Money, `tapInstallRate` number, `latOnInstalls` int, `latOffInstalls` int. Newer documented fields (also on SpendRow): `totalInstalls`, `totalNewDownloads`, `totalRedownloads`, `totalAvgCPI`, `totalInstallRate`, `viewInstalls`, `viewNewDownloads`, `viewRedownloads`, `tapPreOrdersPlaced`, `viewPreOrdersPlaced`, `totalPreOrdersPlaced`. The campaign-level reference schema lists only the first set; the second set is documented by Apple (TBD: whether returned for every campaign type; treat as nullable).

Derived by the connector for flattening (the reference implementation does this): `campaignId` = `metadata.campaignId`, `countryOrRegion` = `metadata.countryOrRegion`, `date` = the day requested.

### keyword_report_daily (`POST /reports/campaigns/{campaignId}/keywords`)
Same envelope. Each `row`:
| Field | Type | Notes |
|---|---|---|
| metadata | object | ReportingKeyword: `keywordId` int, `keyword` string, `keywordStatus`, `keywordDisplayStatus`, `matchType`, `bidAmount` Money, `adGroupId` int, `adGroupName`, `adGroupDeleted` bool, `deleted` bool, `countryOrRegion` string, `modificationTime`. (Apple also documents `campaignId`, `orgId` on ReportingKeyword; the reference schema omits them - TBD.) |
| granularity | array<DailyRow> | fields as above minus `avgCPM` (not in the reference keyword schema): `date`, `impressions`, `taps`, `ttr`, `localSpend`, `avgCPT`, `tapInstalls`, `tapNewDownloads`, `tapRedownloads`, `tapInstallCPI`, `tapInstallRate`, `latOnInstalls`, `latOffInstalls` |
| insights | object | `bidRecommendation{bidMin, bidMax, suggestedBidAmount}` each Money or null |
| other | boolean | |

Derived: `keywordId` = `metadata.keywordId`, `countryOrRegion`, `date`.

## **Get Object Primary Keys**

Static (no API to retrieve):
- `campaigns`: `id`
- `ad_groups`: `id`
- `keywords`: `id`
- `ads`: `id`
- `campaign_report_daily`: (`campaignId`, `date`, `countryOrRegion`). The reference implementation notes that using the whole `metadata` object as key creates duplicates when metadata changes, and moved to `countryOrRegion` + date + campaignId.
- `keyword_report_daily`: (`keywordId`, `date`, `countryOrRegion`). Keyword ids are unique within an org per Apple ("specific to a particular ad group and match type"), so `adGroupId` is not required but may be added defensively.

## **Object's ingestion type**

| Table | Type | Rationale |
|---|---|---|
| `campaigns` | `snapshot` | GET list has no filter; full re-read each run. Rows carry `modificationTime` and soft-delete flag `deleted`, and Apple's `POST /campaigns/find` selector supports `modificationTime GREATER_THAN` (per Campaign doc), so `cdc` is possible; TBD whether Find returns soft-deleted rows (docs for ad groups say responses omit deleted ones) and so whether deletes can be synced. Start with snapshot. |
| `ad_groups` | `snapshot` | same (Find-Ad-Groups exists; same TBD) |
| `keywords` | `snapshot` | same (Find-Targeting-Keywords-in-a-Campaign exists) |
| `ads` | `snapshot` | same (Find-Ads exists) |
| `campaign_report_daily` | `cdc` (upsert by PK, cursor = `date`) | Metrics for recent days get restated (installs attributed within a 30-day window), so re-read a lookback window and upsert. Reports do not delete rows. |
| `keyword_report_daily` | `cdc` (upsert by PK, cursor = `date`) | same |

Deleted records: entity tables expose a boolean `deleted` (soft delete); whether deleted rows come back from the plain GET lists is not stated for campaigns/keywords/ads - TBD, verify live. Hard-deleted data is not signalled.

## **Read API for Data Retrieval**

### Entity list endpoints (`campaigns`, `ad_groups`, `keywords`, `ads`)
- Method `GET`; headers `Authorization: Bearer <token>`, `X-AP-Context: orgId=<org_id>`.
- Query params: `limit` (int, default 20, **max 1000**), `offset` (int, default 0). Apple lists these two for campaigns, ad groups and targeting keywords. The Get-All-Ads page lists **no** limit/offset parameters; the reference implementation sends them anyway - TBD verify they are accepted/ignored for ads.
- Pagination: offset-based. Request `offset=0,1000,2000,...` until a page returns fewer than `limit` items (the response also carries a `pagination` object `{totalResults, startIndex, itemsPerPage}` - field names from the Apple response convention, TBD verify). The response body is `{"data":[...],"pagination":{...}}`; records are in `data`. (Apple's per-endpoint examples render the array only; reference implementation extracts `data`.)
- Fan-out: list campaigns first; for each `campaign.id` GET ad groups; for each ad group GET keywords and ads. Number of requests = 1 + C + 2*G pages - respect rate limits and consider bounded parallelism (reference default 2 workers, max 20).
- Example:
```bash
curl 'https://api.searchads.apple.com/api/v5/campaigns/570798765/adgroups?limit=1000&offset=0' \
  -H 'Authorization: Bearer <token>' -H 'X-AP-Context: orgId=39872140'
```
- A 404 can occur mid-sync if a campaign/ad group was deleted while iterating; treat as "skip".
- Partial fetch (field selection) exists per Apple but is not needed.

### Report endpoints (`campaign_report_daily`, `keyword_report_daily`)
- Method `POST` with JSON body; same two headers.
- URLs: `/reports/campaigns` and `/reports/campaigns/{campaignId}/keywords`.
- Body (ReportingRequest):
  - `startTime`, `endTime` (required, `YYYY-MM-DD`, inclusive-style dates)
  - `granularity`: `DAILY` (also HOURLY, WEEKLY, MONTHLY)
  - `timeZone`: `ORTZ` (default; org time zone) or `UTC`
  - `groupBy`: optional list of dimensions; the reference implementation uses `["countryOrRegion"]` to split rows per country
  - `selector`: required (`orderBy` [{field, sortOrder}], optional `conditions`, `fields`, `pagination {offset, limit}`)
  - `returnRowTotals`, `returnGrandTotals`, `returnRecordsWithNoMetrics` booleans (default false). Constraint: with `granularity` set, `returnGrandTotals` must be false; with `groupBy` of age/gender/geo, totals must be false.
- Pagination: inside the body, `selector.pagination.offset` / `limit` (limit max 1000); stop when a page returns fewer rows than `limit`.
- Example:
```bash
curl -X POST 'https://api.searchads.apple.com/api/v5/reports/campaigns' \
  -H 'Authorization: Bearer <token>' -H 'X-AP-Context: orgId=39872140' -H 'Content-Type: application/json' \
  -d '{"startTime":"2026-11-01","endTime":"2026-11-01","granularity":"DAILY","timeZone":"UTC",
       "groupBy":["countryOrRegion"],
       "selector":{"orderBy":[{"field":"countryOrRegion","sortOrder":"ASCENDING"}],"pagination":{"offset":0,"limit":1000}},
       "returnRecordsWithNoMetrics":false,"returnRowTotals":false,"returnGrandTotals":false}'
```
- Response rows: `data.reportingDataResponse.row[]` (see schemas).
- Windowing: the reference implementation issues one request per day (`startTime == endTime`), hence `date` = the requested day and each row has a single `granularity` element. A multi-day range with `granularity: DAILY` returns one `granularity[]` element per day inside each row; the connector may explode `granularity[]` into one record per day. Which is cheaper is TBD; the per-day approach is the verified one.
- **Retention limit:** the reference implementation's error text states Apple serves daily reports for **the last 90 days only** (400 otherwise). Apple's ReportingRequest doc states 7-day/30-day limits only for search-term reports. Treat 90 days as TBD-but-assumed; so initial history backfill beyond 90 days is not possible, and `start_date` must be clamped.
- Keyword report quirk: a 400/404 with message containing `CAMPAIGN DOES NOT CONTAIN KEYWORD` is returned for campaigns without keywords (e.g. Search Match-only); the reference implementation ignores that error and returns no records.
- Reports can lag; the Apple attribution window is 30 days, so re-read the trailing N days (default 30, configurable 1-30) on every run.

### Incremental strategy
- Reports: cursor = report `date`; on each run start from `max(date_seen) - lookback_window` (bounded below by `start_date` and by today-90d), end at today (or optional `end_date`); upsert by PK. Late attribution changes land inside the lookback window.
- Entity tables: full snapshot each run (optionally move to Find endpoints with `modificationTime > cursor` later).
- Delete handling: reports never delete; entity deletions appear only as `deleted=true` if returned, else disappear (snapshot semantics handle it).

### Rate limits
Apple's v5 documentation states that rate limits exist but publishes **no numeric quota** (TBD). Required behavior: on 429 / 5xx use exponential backoff starting at 2 s doubling (2, 4, 8, 16 s), cap at 16 s, then keep the cap. The reference implementation retries report requests up to 10 times with an exponential factor of 5 and runs 2 concurrent workers by default. The Platform API (v1) instead returns `RateLimit-Limit/-Remaining/-Reset` headers.

## **Field Type Mapping**

| API type | Spark/standard type | Notes |
|---|---|---|
| integer ids (`id`, `campaignId`, `adGroupId`, `keywordId`, `orgId`, `adamId`, `creativeId`) | LongType | 64-bit; the reference ads schema uses `number` for these; use LongType |
| string enums (`status`, `servingStatus`, `matchType`, `adChannelType`, ...) | StringType | open enums; do not validate |
| `Money {amount: string, currency: string}` | StructType(amount StringType, currency StringType) | amount is a decimal string; keep as string to avoid precision loss (or Decimal on a later transform) |
| boolean (`deleted`, `other`, `automatedKeywordsOptIn`) | BooleanType | |
| timestamps (`creationTime`, `modificationTime`, `startTime`, `endTime`) | StringType (ISO-8601, UTC), optionally TimestampType | formats vary (with/without `Z`, millis) |
| report `date` | DateType derived from the requested day | Apple's per-granularity `date` string format is `MM-DD-YYYY HH` per docs - TBD |
| counts (`impressions`, `taps`, `tapInstalls`, ...) | LongType | |
| rates (`ttr`, `tapInstallRate`, `totalInstallRate`) | DoubleType | |
| arrays of strings (`countriesOrRegions`, `supplySources`, `servingStateReasons`) | ArrayType(StringType) | |
| `countryOrRegionServingStateReasons`, `targetingDimensions`, `locInvoiceDetails` | StructType / MapType(String, ...) or JSON StringType | open `additionalProperties`; sparse nulls |
| `granularity[]` | ArrayType(StructType) or exploded to rows | |

Special behaviors: `deleted` is a soft-delete flag; `servingStatus`/`displayStatus` are system-resolved, `status` is user-controlled; null `bidAmount` on a keyword means "use ad group `defaultBidAmount`"; the `other: true` row in reports is the aggregated remainder bucket and has no real entity id (exclude or keep with null ids; it breaks the PK so filter it out).

## **Known Quirks / Migration / Deferred Tables**

- **Sunset:** v5 sunsets 2027-01-26 (Apple docs). The Apple Ads Platform API v1 (`https://api.ads.apple.com/v1`) replaces it with a different shape: ad-account-scoped (`X-AP-Context: adAccountId=<id>` instead of `orgId`), same OAuth token endpoint and `scope=searchadsorg`, list endpoints are `POST /v1/<resource>/query` with `filters`, reports are `POST /v1/reports/apps/{campaigns|adgroups|ads|keywords|searchterms}/query`, and rate-limit headers. Field-level schemas of the Platform API were **not** researched here (TBD); no open-source reference implementation of it was found. Decision needed from the operator on whether to build against v5 now (matches reference connector, usable only until Jan 2027) or against the Platform API.
- Auth alternatives: older key/certificate auth is replaced by OAuth 2 and not documented as supported; not used.
- Org id: the `org_id` can be obtained from `GET /acls` (Get-User-ACL, no `X-AP-Context` needed); not part of the six tables.
- Currency: report money fields are in the organization's currency; `localSpend` etc. are strings.
- Time zone: `timeZone=ORTZ` makes daily boundaries follow the org time zone; `UTC` is the reference default.
- `keywords` and `ads` queries are N+1 per ad group; large accounts need parallelism.
- Deferred tables (not in this batch): `adgroups_report_daily`, `ads_report_daily` (same pattern as the two report tables), search-term reports, negative keywords (campaign/ad-group level), creatives, product pages, budget orders, impression-share reports, ACLs/me details.

## **Sources and References**

| Source | URL | Confidence | What it confirmed |
|---|---|---|---|
| Apple official docs - Implementing OAuth for the Apple Ads API (accessed 2026-12-07) | https://developer.apple.com/documentation/apple_ads/implementing-oauth-for-the-apple-search-ads-api | Highest | JWT client secret, token endpoint, `scope=searchadsorg`, 3600 s TTL, 180-day cap, deprecation notice |
| Apple official docs - Calling the Apple Ads API | https://developer.apple.com/documentation/apple_ads/calling-the-apple-search-ads-api | Highest | Base URL, `Authorization` + `X-AP-Context` headers, 401/403, backoff guidance, sunset 2027-01-26 |
| Apple official docs - Get all Campaigns / Get all Ad Groups / Get All Targeting Keywords in an Ad Group / Get All Ads | https://developer.apple.com/documentation/apple_ads/get-all-campaigns (and `get-all-ad-groups`, `get-all-targeting-keywords-in-an-ad-group`, `get-all-ads`) | Highest | Paths, `limit`/`offset` (max 1000), examples |
| Apple official docs - Campaign, AdGroup, Keyword, Ad objects | https://developer.apple.com/documentation/apple_ads/campaign (and `adgroup`, `keyword`, `ad`) | Highest | Field names and semantics |
| Apple official docs - Get Campaign-Level Reports, ReportingRequest, ReportingCampaign, ReportingKeyword, SpendRow, ExtendedSpendRow, Pagination | https://developer.apple.com/documentation/apple_ads/get-campaign-level-reports (and `reportingrequest`, `reportingcampaign`, `reportingkeyword`, `spendrow`, `extendedspendrow`, `pagination`) | Highest | Report request body, constraints, metric definitions |
| Apple official docs - Apple Ads Platform API (overview, calling, reports, rate limits, changelog) | https://developer.apple.com/documentation/apple-ads-platform-api | Highest | Successor API, base URL, query-endpoint pattern, rate-limit headers, v5 sunset date |
| Open-source third-party reference connector (declarative manifest for the same six+2 streams, (`manifest.yaml` of the open-source `source-apple-search-ads` connector; accessed 2026-12-07) | recorded in the run directory research notes | Medium-High | Stream paths, parent/child fan-out, offset pagination size 1000, report body (`groupBy countryOrRegion`, DAILY, per-day slicing), cursor `date`, lookback 30 d, 90-day report limit, keyword-report ignore rule, PKs, JSON schemas used for types |
| Conflicts | - | - | Official docs > reference connector. Where the reference schema has fields Apple's object page lacks (e.g. `sapinLawResponse`, ad group `creationTime`) they are kept and marked. Report `date` format and ads pagination params are unresolved (TBD). |
