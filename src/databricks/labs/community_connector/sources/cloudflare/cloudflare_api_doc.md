# **Cloudflare API Documentation**

Base URL: `https://api.cloudflare.com/client/v4`. Scope of this document: `accounts`, `zones`, `dns_records`, `audit_logs` (read-only).

## **Authorization**
- Preferred method: **API Token** (Bearer). Alternatives (legacy Global API Key via `X-Auth-Email` + `X-Auth-Key`) are not used; see Known Quirks.
- Header: `Authorization: Bearer <api_token>`. Connector parameter: `api_token` (secret).
- Token permissions required (read-only): `Account Settings: Read` (accounts), `Zone: Read` (zones), `DNS: Read` (dns_records), `Account Settings: Read` / `Audit Logs: Read` (audit_logs). Scope the token to the needed accounts/zones.
- Example:
```bash
curl "https://api.cloudflare.com/client/v4/accounts?page=1&per_page=50" \
  -H "Authorization: Bearer $CLOUDFLARE_API_TOKEN"
```
- Response envelope for all endpoints: `success` (bool), `errors` (array), `messages` (array), `result`, `result_info`.

## **Object List**
Static list of objects; two are parent-scoped:

| Object | Endpoint | Layering |
|---|---|---|
| `accounts` | `GET /accounts` | top level |
| `zones` | `GET /zones` | top level (optionally filtered by `account.id`) |
| `dns_records` | `GET /zones/{zone_id}/dns_records` | child of `zones` (iterate over every zone id) |
| `audit_logs` | `GET /accounts/{account_id}/audit_logs` | child of `accounts` (iterate over every account id) |

## **Object Schema**
No schema-discovery API; schemas are static (from the official API reference).

### accounts
`id` string; `name` string; `type` string (`standard`/`enterprise`); `created_on` timestamp (optional); `settings` object (optional); `managed_by` object (optional); `legacy_flags` object (optional).

### zones
`id`, `name`, `status` (`initializing|pending|active|moved`), `type`, `paused` bool; `account` {id, name}; `owner` {id, type, email}; `name_servers` array<string>; `original_name_servers` array<string>; `vanity_name_servers` array<string>; `created_on`, `modified_on`, `activated_on` timestamps; `development_mode` int; `meta` object; `plan` object; `permissions` array<string>; `original_dnshost`, `original_registrar` string; `cname_suffix`, `verification_key` string; `tenant`, `tenant_unit` objects.
TBD: exact sub-field lists of `meta`, `plan`, `tenant`, `tenant_unit` were not verified field-by-field; store as JSON/struct after checking a live response.

### dns_records
`id`, `type`, `name`, `content`, `ttl` (int; 1 = automatic), `proxied` bool, `proxiable` bool, `created_on`, `modified_on` timestamps, `meta` object; optional/type-dependent: `comment`, `comment_modified_on`, `tags` array<string>, `tags_modified_on`, `settings` object, `priority` (MX/SRV/URI), `data` object (SRV, CAA, etc.). `zone_id` is not in the record body in all cases: the connector should add `zone_id` (and `zone_name`) from the parent.
TBD: `data`/`settings` sub-fields vary by record type; keep as JSON string/struct.

### audit_logs (v1, `/accounts/{id}/audit_logs`)
`id` string; `when` timestamp (UTC RFC3339); `action` {`type` string, `result` bool}; `actor` {`id`, `email`, `ip`, `type` (`user|admin|Cloudflare`)}; `interface` string; `metadata` object (action-specific); `newValue` string; `oldValue` string; `owner` {`id`}; `resource` {`id`, `type`}. The connector should add `account_id`.

## **Get Object Primary Keys**
Static: `accounts.id`, `zones.id`, `dns_records.id`, `audit_logs.id`. (`dns_records` ids are unique across Cloudflare; use `id` alone, optionally with `zone_id`.)

## **Object's ingestion type**
| Object | Type | Reason |
|---|---|---|
| `accounts` | `snapshot` | no cursor/filter on change time |
| `zones` | `snapshot` | `modified_on` present but no server-side filter/sort by it (order only by name/status/account.id/account.name/plan.id) |
| `dns_records` | `snapshot` | `modified_on` is orderable but not filterable; no delete feed, so full refresh required for delete sync |
| `audit_logs` | `append` | immutable events, filter by `since`/`before` on `when` |

## **Read API for Data Retrieval**

### accounts — `GET /accounts`
Params (all optional): `name`, `page` (default 1), `per_page` (5–50, default 20), `direction` (`asc|desc`). Pagination: page-based; loop until `result` is empty or `page >= total_pages` (`result_info` documents `count`, `page`, `per_page`, `total_count`; `total_pages` is NOT documented for this endpoint, so stop on a short/empty page).

### zones — `GET /zones`
Params (optional): `account.id`, `name`, `status`, `page` (default 1), `per_page` (5–50, default 20), `match` (`all|any`), `order` (`name|status|account.id|account.name|plan.id`), `direction`. `result_info`: `page, per_page, count, total_count, total_pages`.
```bash
curl --get 'https://api.cloudflare.com/client/v4/zones' -H "Authorization: Bearer $CLOUDFLARE_API_TOKEN" \
  --data-urlencode 'page=1' --data-urlencode 'per_page=50'
```

### dns_records — `GET /zones/{zone_id}/dns_records`
Params (optional): `page` (>=1), `per_page` (1–5,000,000, default 100), `order` (`type|name|content|ttl|proxied|created_on|modified_on`, default `type`), `direction` (default `asc`), filters `name`, `type`, `content` (plus `.exact/.contains/.startswith/.endswith` variants), `proxied`, `comment`, `tag`, `match` (`all|any`), `tag-match`. Alternative cursor pagination: `cursor` (omit for first call; use `result_info.cursor`; do not combine with `page`). Offset `result_info`: `page, per_page, count, total_count, total_pages`.
Recommended: `order=created_on` for more deterministic paging (ordering by `id` is not offered). TBD: confirm cursor pagination availability on all plans.

### audit_logs — `GET /accounts/{account_id}/audit_logs`
Params: `since` (RFC3339, newer than), `before` (RFC3339, older than), `page` (default 1), `per_page` (1–1000, default 100), `direction` (`desc` default | `asc`); optional filters `id`, `action.type`, `actor.ip`, `actor.email`, `zone.name`, `hide_user_logs` (default false), `export`.
Incremental: cursor = `when`; first run omits `since`; later runs pass `since=<max(when) - lookback>` with `direction=asc`, dedupe by `id`. Use a lookback (e.g. 5 min) because late-arriving events are possible (TBD: not documented). Delete handling: none (events immutable).
Note: v1 is documented as the older API; Audit Logs v2 `GET /accounts/{account_id}/logs/audit` (required `since`+`before`, `cursor`, `limit` 1–1000, `direction`; response `result_info.cursor`; fields `action.time`, `actor.ip_address`, `raw.*`, `resource.*`, `zone`, `account`) is the newer alternative. Decision: the connector uses v1 (`/audit_logs`), the endpoint this task specifies, with the field set documented above. The sources consulted do not state that v1 is deprecated, so it is used as is; v2 is the documented fallback if v1 is retired.

### Rate limits
1,200 requests per 5 minutes per user/token (cumulative across dashboard, keys and tokens); 200 requests/second per IP. Exceeding returns HTTP 429; honor `Retry-After`. Headers `Ratelimit`, `Ratelimit-Policy` are returned. Zone/account fan-out multiplies requests; throttle accordingly.

## **Field Type Mapping**
| API type | Spark/standard type |
|---|---|
| string id/name/type | StringType |
| boolean (`paused`, `proxied`, `proxiable`, `action.result`) | BooleanType |
| integer (`ttl`, `priority`, `development_mode`) | LongType |
| RFC3339 timestamp (`created_on`, `modified_on`, `activated_on`, `when`) | TimestampType (parse as UTC) |
| array<string> | ArrayType(StringType) |
| objects (`meta`, `plan`, `settings`, `data`, `metadata`) | StructType or JSON string (`data`/`metadata` vary; prefer string) |
Notes: `ttl = 1` means automatic. Audit `newValue`/`oldValue` are strings. Many fields are optional/nullable.

## **Known Quirks**
- Auth alternatives (Global API Key, legacy) exist; API token chosen.
- `per_page` limits differ per endpoint (accounts/zones max 50; audit_logs max 1000; dns_records up to 5,000,000 but large pages risk timeouts).
- `accounts` `result_info.total_pages` undocumented.
- Dates in audit v1 use camelCase `newValue`/`oldValue`.

## Deferred Tables
None in scope; other Cloudflare resources (firewall rules, workers, logpush, etc.) are out of scope.

## **Sources and References**
## Research Log

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|---|---|---|---|---|
| Official Docs | https://developers.cloudflare.com/api/accounts/methods/list/ | 2026-12-12 | High | accounts params, fields, pagination |
| Official Docs | https://developers.cloudflare.com/api/zones/methods/list/ | 2026-12-12 | High | zones params, fields |
| Official Docs | https://developers.cloudflare.com/api/dns/records/methods/list/ | 2026-12-12 | High | dns_records params, fields, cursor |
| Official Docs | https://developers.cloudflare.com/api/audit-logs/methods/list/ | 2026-12-12 | High | audit_logs v1 params/fields |
| Official Docs | https://developers.cloudflare.com/api/accounts/logs/audit/methods/list/ | 2026-12-12 | High | audit v2 alternative |
| Official Docs | https://developers.cloudflare.com/fundamentals/api/reference/limits/ | 2026-12-12 | High | rate limits |
| Official Docs | https://developers.cloudflare.com/fundamentals/api/get-started/create-token/ | 2026-12-12 | High | API token auth (reachable; content summarized from search) |

Caveat: facts were obtained through a web-search summarizer of the official pages, not by reading the full pages; third-party connector cross-references were not consulted (no Cloudflare connector verified). Confidence is therefore medium-high; verify against live responses.
