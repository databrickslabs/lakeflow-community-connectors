# **Snapchat Ads (Snap Marketing API) API Documentation**

Scope: `organizations`, `ad_accounts`, `campaigns`, `ad_squads`, `ads`, `creatives`, `campaign_stats_daily`, `ad_stats_daily`. READ operations only.

Evidence note: the research tooling available returned synthesized summaries of the official docs (developers.snap.com), not raw page fetches. Items I could not confirm to field level are marked `TBD:`. Verify those against a live response (record-mode) before relying on them.

## **Authorization**

- Preferred (only) method: OAuth 2.0 with a stored refresh token.
- The connector **stores** `client_id`, `client_secret`, `refresh_token` and exchanges them for an access token at runtime. It **does not** run the user-facing authorization flow.
- Token exchange: `POST https://accounts.snapchat.com/login/oauth2/access_token`, body `application/x-www-form-urlencoded`:
  - `grant_type=refresh_token`
  - `refresh_token=<refresh_token>`
  - `client_id=<client_id>`
  - `client_secret=<client_secret>`
- Response JSON: `access_token`, `token_type` (`Bearer`), `expires_in` (about 3600 s), `scope`, and possibly a rotated `refresh_token`. TBD: whether the refresh token is rotated on refresh; the connector should keep using the stored one and tolerate a new one in the response.
- The refresh token does not expire on its own. It stops working if the granting user loses access or revokes the app.
- API calls: header `Authorization: Bearer <access_token>`. On HTTP 401, refresh the token once and retry.
- Required OAuth scope: `snapchat-marketing-api` (TBD: confirm exact scope string).
- Alternative methods (not used): none documented for the Ads API besides this OAuth flow.

```
curl -X POST https://accounts.snapchat.com/login/oauth2/access_token \
  -d grant_type=refresh_token -d refresh_token=$REFRESH_TOKEN \
  -d client_id=$CLIENT_ID -d client_secret=$CLIENT_SECRET

curl https://adsapi.snapchat.com/v1/me/organizations?with_ad_accounts=true \
  -H "Authorization: Bearer $ACCESS_TOKEN"
```

Base URL: `https://adsapi.snapchat.com/v1`

## **Object List**

The object list is static. Parent/child hierarchy: Organization -> Ad Account -> Campaign -> Ad Squad -> Ad; Creative belongs to an Ad Account (referenced by Ad via `creative_id`).

| Table | Endpoint (list) | Parent iteration |
|---|---|---|
| `organizations` | `GET /me/organizations` | none |
| `ad_accounts` | `GET /organizations/{organization_id}/adaccounts` | per organization |
| `campaigns` | `GET /adaccounts/{ad_account_id}/campaigns` | per ad account |
| `ad_squads` | `GET /adaccounts/{ad_account_id}/adsquads` | per ad account |
| `ads` | `GET /adaccounts/{ad_account_id}/ads` | per ad account |
| `creatives` | `GET /adaccounts/{ad_account_id}/creatives` | per ad account |
| `campaign_stats_daily` | `GET /campaigns/{campaign_id}/stats?granularity=DAY` | per campaign |
| `ad_stats_daily` | `GET /ads/{ad_id}/stats?granularity=DAY` | per ad |

Ad account ids come from `/me/organizations?with_ad_accounts=true` or the per-organization endpoint. Campaign/ad ids for the stats tables come from the `campaigns` / `ads` lists.

Other list forms exist (campaign-scoped `/campaigns/{id}/adsquads`, `/campaigns/{id}/ads`, `/adsquads/{id}/ads`, `POST /adaccounts/{id}/get_ads_by_ids`); the ad-account-scoped form is preferred to minimise calls.

Single-object GETs are not used by the connector: the list endpoints above return every field, so ingestion needs no get-by-id calls.

## **Object Schema**

There is no schema-discovery endpoint; schemas are static (described by the docs). Responses wrap objects as:

```json
{"request_status":"SUCCESS","request_id":"...","campaigns":[{"sub_request_status":"SUCCESS","campaign":{...}}],"paging":{"next_link":"https://adsapi.snapchat.com/v1/...?cursor=...&limit=..."}}
```

The wrapper key is the plural resource name (`organizations`, `adaccounts`, `campaigns`, `adsquads`, `ads`, `creatives`); each element holds `sub_request_status` and the singular object (`organization`, `adaccount`, `campaign`, `adsquad`, `ad`, `creative`). Implementation rule: unwrap generically by taking the one key of each element other than `sub_request_status`, so the code does not depend on the singular key spelling. Elements whose `sub_request_status` is not `SUCCESS` are skipped and logged.

### organizations
`id` (string UUID), `updated_at`, `created_at` (timestamps), `name`, `address_line_1`, `locality`, `administrative_district_level_1`, `country`, `postal_code`, `type` (e.g. ENTERPRISE, PARTNER), `state` (e.g. ACTIVE), `roles` (array<string>), `configuration_settings` (object, e.g. `notifications_enabled`), `contact_name`, `contact_email`, `contact_phone`, `accepted_term_version`, `my_display_name`, `my_member_id`, `my_invited_email`, `lifetime_spend_micro`/similar. TBD: the last-listed fields beyond `id, name, address_line_1, country, administrative_district_level_1, type, state, roles, configuration_settings, created_at, updated_at` are from memory of the docs and not confirmed; capture unconfirmed ones as nullable.

### ad_accounts
`id`, `updated_at`, `created_at`, `name`, `type` (e.g. PARTNER), `status` (e.g. ACTIVE), `organization_id`, `currency` (ISO 4217), `timezone` (IANA, e.g. `America/Los_Angeles`), `advertiser`, `advertiser_organization_id`, `billing_type`, `billing_center_id`, `agency_representing_client` (bool), `client_paying_invoices` (bool), `funding_source_ids` (array<string>), `regulations` (object), `test` (bool), `roles` (array). TBD: confirm complete list. `timezone` and `currency` are required for the stats tables.

### campaigns
`id`, `updated_at`, `created_at`, `name`, `ad_account_id`, `status` (ACTIVE, PAUSED), `objective`, `start_time`, `end_time` (nullable), `daily_budget_micro` (int, nullable), `lifetime_spend_cap_micro` (int, nullable), `buy_model`, `delivery_status` (array<string>), `measurement_spec` (object), `regulations` (object), `creation_state`. TBD: the last five are not confirmed. Timestamps are ISO 8601 with milliseconds, e.g. `2026-11-28T09:00:00.123Z`.

### ad_squads
`id`, `updated_at`, `created_at`, `name`, `status`, `campaign_id`, `type` (e.g. SNAP_ADS), `placement_v2` (object), `billing_event`, `bid_micro`, `daily_budget_micro`, `lifetime_budget_micro`, `bid_strategy`, `optimization_goal`, `pacing_type`, `delivery_status` (array<string>), `targeting` (nested object), `start_time`, `end_time`, `auto_bid` (bool), `target_bid` (bool), `child_ad_type`, `forced_view_setting`, `conversion_window`, `pixel_id`, `event_sources`. TBD: from `bid_strategy` on, unconfirmed. `targeting` is nested and variable: store as a struct/JSON string. API param `targeting_v2=ENABLED` requests compact targeting; TBD: confirm parameter name and effect.

### ads
`id`, `updated_at`, `created_at`, `name`, `ad_squad_id`, `creative_id`, `status` (ACTIVE, PAUSED), `type` (SNAP_AD, APP_INSTALL, REMOTE_WEBPAGE, DEEP_LINK, STORY, COLLECTION, LEAD_GENERATION, ...), `review_status` (PENDING, APPROVED, REJECTED), `review_status_reasons` (array), `delivery_status` (array<string>), `render_type` (STATIC, DYNAMIC), `paying_advertiser_name`. TBD: `review_status_reasons`, `paying_advertiser_name` unconfirmed.

### creatives
`id`, `updated_at`, `created_at`, `name`, `ad_account_id`, `type`, `packaging_status`, `review_status`, `review_status_details`, `shareable` (bool), `headline`, `brand_name`, `call_to_action`, `top_snap_media_id`, `top_snap_crop_position`, `ad_product`, `forced_view_eligibility`, `profile_properties` (object), `web_view_properties` (object), `deep_link_properties` (object), `app_install_properties` (object), `longform_video_properties`, `collection_properties`, `dynamic_render_properties`, `preview_properties`, `reminder_properties` (objects, type-specific). TBD: complete per-type list; type-specific objects should be stored as JSON-string/struct columns.

### campaign_stats_daily / ad_stats_daily
Flattened from the stats response (see Read API). Columns:
- Keys/time: `id` (campaign or ad id), `type` (CAMPAIGN / AD), `granularity` (DAY), `start_time`, `end_time` (the day's bounds), `ad_account_id` (added by connector for context), `finalized_data_end_time` and `conversion_data_processed_end_time` (from the response, TBD: confirm location).
- Delivery metrics (always requested): `impressions`, `swipes`, `spend` (micro-currency of the account currency), `video_views`, `view_completion`, `quartile_1`, `quartile_2`, `quartile_3`, `frequency`, `uniques`, `screen_time_millis`, `shares`, `saves`, `story_opens`, `story_completes`. TBD: confirm availability of `story_opens`/`story_completes` at campaign/ad level.
- Conversion metrics (optional extended set, numeric): `total_installs`, `conversion_purchases`, `conversion_purchases_value`, `conversion_add_cart`, `conversion_sign_ups`, `conversion_page_views`, etc. (a larger list exists in third-party connector docs; see Sources.) Conversion metrics are subject to attribution windows and `conversion_source_types`.
- Missing metrics for a day may be absent or zero in the response; treat absent as null.

## **Get Object Primary Keys**

Static (no API):

| Table | Primary key |
|---|---|
| organizations | `id` |
| ad_accounts | `id` |
| campaigns | `id` |
| ad_squads | `id` |
| ads | `id` |
| creatives | `id` |
| campaign_stats_daily | (`id`, `start_time`) i.e. campaign_id + day |
| ad_stats_daily | (`id`, `start_time`) i.e. ad_id + day |

## **Object's ingestion type**

| Table | Type | Cursor | Notes |
|---|---|---|---|
| organizations | `snapshot` | none | Few rows; always full read |
| ad_accounts | `snapshot` | none | Few rows |
| campaigns | `cdc` | `updated_at` | See incremental notes |
| ad_squads | `cdc` | `updated_at` | |
| ads | `cdc` | `updated_at` | |
| creatives | `cdc` | `updated_at` | |
| campaign_stats_daily | `cdc` (upsert by id+day) | `start_time` (day) | Recent days restate; re-read lookback window |
| ad_stats_daily | `cdc` (upsert by id+day) | `start_time` (day) | same |

Incremental caveat for entity tables: the list endpoints are documented with `limit`/`cursor` only. TBD: no server-side `updated_since` filter was found. The safe design is to list each ad account fully and filter client-side on `updated_at > stored cursor` (keeping a small lookback), which still costs a full list per run but yields correct incremental output. If this proves too expensive, `snapshot` is the fallback.

Deletes: deleted entities are omitted from list results by default. A `read_deleted_entities` request parameter (TBD: confirm exact name and accepted value) makes responses include a `deleted` attribute. Using it would allow `cdc_with_deletes`; that is a design decision for the implementer. Documented default here: `cdc` without delete sync. Entity `status` is only ACTIVE/PAUSED, so soft states are visible via `status`/`delivery_status`.

## **Read API for Data Retrieval**

### Entity lists
- Method `GET`, auth header as above.
- Pagination: cursor-based. Optional `limit` query param (the docs describe bounds of 50 to 1000; TBD: confirm, and the default). The response `paging.next_link` is a full URL containing the `cursor`; follow it verbatim until `paging` / `next_link` is absent. Do not build cursors yourself.
- Example:
```
GET /v1/adaccounts/{ad_account_id}/campaigns?limit=500
-> {"request_status":"SUCCESS","campaigns":[{"sub_request_status":"SUCCESS","campaign":{"id":"...","updated_at":"2026-11-28T09:00:00.123Z","name":"...","status":"ACTIVE","ad_account_id":"..."}}],"paging":{"next_link":"https://adsapi.snapchat.com/v1/adaccounts/.../campaigns?cursor=...&limit=500"}}
```
- Organizations: `GET /me/organizations` (optionally `?with_ad_accounts=true` returns nested ad accounts). Ad accounts: iterate organizations, `GET /organizations/{id}/adaccounts`.
- Child tables are read per ad account (campaigns, ad_squads, ads, creatives). Ad accounts are taken only from the organizations the token can list, so no access errors are expected; any non-2xx response other than 401 (refresh and retry once) and 429 (backoff) is raised to the caller rather than silently skipped.

### Stats (daily)
- `GET /campaigns/{campaign_id}/stats` and `GET /ads/{ad_id}/stats` (the ad-level endpoint follows the same per-entity `/{entity}/{id}/stats` pattern as the campaign endpoint). One call per entity per window is the chosen design; breakdown-style account-level stats calls are out of scope.
- Parameters:
  - `granularity=DAY` (required).
  - `start_time`, `end_time`: ISO 8601, must align to midnight in the **ad account's timezone** (include the UTC offset, e.g. `2026-11-01T00:00:00.000-07:00`). `end_time` is exclusive. Use the account's `timezone` from `ad_accounts` to compute offsets (DST changes the offset between days).
  - Max window for DAY granularity: documented as 31 days (some sources say 32); use <= 31 days per request and chunk longer ranges. HOUR granularity is limited to 7 days (not used here).
  - `fields`: comma-separated metrics; default is `impressions,spend`. Always pass the full list explicitly.
  - Optional: `swipe_up_attribution_window` (e.g. `1_DAY`, `7_DAY`, `28_DAY`), `view_attribution_window` (`none`, `1_HOUR`, `3_HOUR`, `6_HOUR`, `1_DAY`, `7_DAY`, `28_DAY`), `action_report_time` (`conversion` or `impression`), `conversion_source_types`, `omit_empty=true`. TBD: confirm the exact parameter names (third-party connectors expose them as config options with the same names).
  - Synchronous responses that are too large fail with error `E9001`; reduce window or fields, or use async (`async=true`, then poll `GET /adaccounts/{id}/stats_report?report_run_id=...` for a signed CSV URL). Async is not needed for daily campaign/ad stats at one entity per call.
- Response (DAY granularity):
```json
{"request_status":"SUCCESS","timeseries_stats":[{"sub_request_status":"SUCCESS","timeseries_stat":{"id":"<entity_id>","type":"CAMPAIGN","granularity":"DAY","start_time":"2026-11-01T00:00:00.000-07:00","end_time":"2026-11-08T00:00:00.000-08:00","finalized_data_end_time":"...","conversion_data_processed_end_time":"...","timeseries":[{"start_time":"...","end_time":"...","stats":{"impressions":100,"swipes":3,"spend":1500000}}]}}]}
```
  Flatten each `timeseries[]` element into one row: `{id, type, ad_account_id, start_time, end_time, **stats}`. TBD: exact nesting (`timeseries_stat` wrapper) to be confirmed against a live response.
- Freshness: non-conversion metrics finalize up to `finalized_data_end_time`; conversion metrics up to `conversion_data_processed_end_time`. Recent days can still change (conversions can restate for the attribution window, up to 28 days). Re-read a lookback window (recommended: 28 days, configurable) on each incremental run and upsert on (`id`, `start_time`). Stats refresh about every 15 minutes.
- Initial history: use a configurable `start_date`; chunk into <=31-day windows. Do not request days in the future; clamp `end_time` to the start of tomorrow in account timezone.
- Entities with no delivery in a window can return empty/zero stats; `omit_empty=true` TBD.

### Rate limits
- App: about 20 requests/second; access token: about 10 requests/second (TBD: confirm figures; the documentation figures were not confirmed on the page). HTTP 429 on exceed. Retry with exponential backoff and jitter; a `Retry-After` header is not guaranteed.
- Stats per-entity calls multiply by (number of campaigns or ads x number of 31-day chunks); throttle to <= ~8 requests/second per token.

## **Field Type Mapping**

| API type | Spark/standard type | Notes |
|---|---|---|
| UUID id fields (`id`, `*_id`) | string | |
| ISO 8601 timestamps (`created_at`, `updated_at`, `start_time`, `end_time`) | timestamp (string parse) | Entity timestamps UTC `Z`; stats timestamps carry account timezone offset. Normalise to UTC and also keep the day for stats |
| `*_micro` (budgets, bids, `spend`, `*_value` conversion values) | long | micro-currency: divide by 1,000,000 for currency units; do not convert in the connector |
| impressions, swipes, counts | long | |
| rates/percent (`swipe_up_percent`, `frequency`, `view_completion`) | double | TBD: some are ratios |
| booleans (`shareable`, `test`) | boolean | |
| enums (`status`, `type`, `objective`, `review_status`) | string | |
| `delivery_status`, `roles`, `funding_source_ids` | array<string> | |
| `targeting`, `placement_v2`, `*_properties`, `configuration_settings`, `regulations` | struct or JSON string | Variable, nested; JSON string is the safer option |

Constraints: none that affect reads. Spend currency is the ad account's `currency`.

## Known Quirks

- Responses are wrapped (`sub_request_status` + singular object) and need unwrapping.
- Stats DAY windows must align to account-timezone midnight; mismatched alignment returns an error.
- Entity list endpoints have no documented updated-since filter: incremental is client-side.
- Deleted entities are hidden by default.
- Token-level and app-level rate limits both apply.
- The doc contains several unverified items marked TBD; the live record-mode run should confirm them.

## Deferred Tables

None within the requested scope. Out of scope (not researched): audiences, pixels, media, ad_squad/adaccount-level stats, hourly/lifetime stats, breakdown (report_dimension) reports, async reports.

## Research Log

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|---|---|---|---|---|
| Official docs (via search summary, not raw fetch) | https://developers.snap.com/marketing-api/Ads-API/api-patterns | 2026-12-08 | Medium | Base URL, list endpoints, pagination `next_link`, limit bounds |
| Official docs (via search summary) | https://developers.snap.com/marketing-api/Ads-API/authentication | 2026-12-08 | Medium | Bearer auth, OAuth refresh flow |
| Official docs (via search summary) | https://marketingapi.snapchat.com/docs/profile.html | 2026-12-08 | Medium | Refresh token request, response fields |
| Official docs (via search summary) | https://developers.snap.com/marketing-api/Ads-API/faq | 2026-12-08 | Medium | Token lifetime, refresh token behavior, deleted entities |
| Official docs (via search summary) | https://developers.snap.com/marketing-api/Ads-API/measurement | 2026-12-08 | Medium | Stats endpoints, DAY alignment, window limits, fields, async, response structure, E9001, finalization |
| Official docs (via search summary) | https://developers.snap.com/marketing-api/Ads-API/campaigns, /ad-squads, /ads, /creatives, /organizations, /ad-accounts, /targeting | 2026-12-08 | Medium/Low | Object fields (partly from memory in the summaries; unconfirmed ones are TBD) |
| Official docs (via search summary) | https://developers.snap.com/marketing-api/Ads-API/rate-limits | 2026-12-08 | Medium | 20 rps app / 10 rps token, 429 |
| Third-party connector docs | (reference only, not linked) | 2026-12-08 | Medium | Stream set, flattened stats metric list, attribution config options |

Conflicts: DAY window max reported as 31 days (summary) vs 32 in some references; 31 used as the safer value.
