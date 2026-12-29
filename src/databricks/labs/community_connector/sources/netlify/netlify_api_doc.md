# **Netlify API Documentation**

Scope: `accounts`, `sites`, `deploys`, `forms`, `submissions` (READ only). Base URL: `https://api.netlify.com/api/v1`.

## **Authorization**
- Preferred method: **Personal Access Token (PAT)** sent as a bearer token. The connector stores one credential, `api_token`. (Alternative: OAuth2 implicit flow per the OpenAPI `netlifyAuth` definition; it is user-facing and not suitable for the connector. Not used.)
- Header: `Authorization: Bearer <api_token>`. Also send `Accept: application/json`.
- A PAT is created by the user in Netlify UI: User settings > Applications > Personal access tokens. The token sees every account/site the user belongs to.

```bash
curl -H "Authorization: Bearer $NETLIFY_TOKEN" https://api.netlify.com/api/v1/accounts
```
- 401 = bad/expired token (fail the sync, do not retry).

## **Object List**
The object list is static (5 tables). Parent/child layout:

| Table | Endpoint | Level |
|---|---|---|
| `accounts` | `GET /accounts` | top level |
| `sites` | `GET /sites` | top level (all sites the token can access; `filter=all|owner|guest`, default all) |
| `deploys` | `GET /sites/{site_id}/deploys` | child of `sites` (fan out per site id) |
| `forms` | `GET /sites/{site_id}/forms` | child of `sites` |
| `submissions` | `GET /sites/{site_id}/submissions` | child of `sites` (alternative: `GET /forms/{form_id}/submissions`, one form only) |

Site ids come from `GET /sites` (`id`). Form ids come from `GET /sites/{site_id}/forms`.

Not in scope (candidates for later): builds, dns_zones, build_hooks, account members (`GET /{account_slug}/members`).

## **Object Schema**
There is no schema endpoint; schemas are static (from the official OpenAPI spec `swagger.yml`, definitions `accountMembership`, `site`, `deploy`, `form`, `submission`). Timestamps are ISO-8601 strings (e.g. `2024-05-01T12:34:56.789Z`).

### accounts (definition `accountMembership`; `GET /accounts` returns an array, not paginated in the spec)
| Field | Type |
|---|---|
| id | string |
| name | string |
| slug | string |
| type | string |
| capabilities | object: `sites` and `collaborators`, each `{included: integer, used: integer}` |
| billing_name | string |
| billing_email | string |
| billing_details | string |
| billing_period | string |
| payment_method_id | string |
| type_name | string |
| type_id | string |
| owner_ids | array<string> |
| roles_allowed | array<string> |
| created_at | datetime |
| updated_at | datetime |

### sites (definition `site`)
| Field | Type |
|---|---|
| id | string |
| state | string |
| plan | string |
| name | string |
| custom_domain | string |
| domain_aliases | array<string> |
| branch_deploy_custom_domain | string |
| deploy_preview_custom_domain | string |
| password | string (sensitive; the connector should not persist it) |
| notification_email | string |
| url | string |
| ssl_url | string |
| admin_url | string |
| screenshot_url | string |
| created_at | datetime |
| updated_at | datetime |
| user_id | string |
| session_id | string |
| ssl | boolean |
| force_ssl | boolean |
| managed_dns | boolean |
| deploy_url | string |
| published_deploy | object (a full `deploy`, fields below) |
| account_id | string |
| account_name | string |
| account_slug | string |
| git_provider | string |
| deploy_hook | string |
| capabilities | object (free-form map of objects) |
| processing_settings | object: `html.pretty_urls` boolean |
| build_settings | object (`repoInfo`): id integer, provider, deploy_key_id, repo_path, repo_branch, dir, functions_dir, cmd (strings), allowed_branches array<string>, public_repo bool, private_logs bool, repo_url string, env map<string,string> (moved to the env-vars endpoint; treat as sensitive), installation_id integer, stop_builds bool |
| id_domain | string |
| default_hooks_data | object: `access_token` string (sensitive; do not persist) |
| build_image | string |
| prerender | string |
| functions_region | string |
| prevent_non_git_prod_deploys | boolean |

### deploys (definition `deploy`)
| Field | Type |
|---|---|
| id | string |
| site_id | string |
| user_id | string |
| build_id | string |
| state | string |
| name | string |
| url | string |
| ssl_url | string |
| admin_url | string |
| deploy_url | string |
| deploy_ssl_url | string |
| screenshot_url | string |
| review_id | number |
| draft | boolean |
| required | array<string> |
| required_functions | array<string> |
| required_edge_functions | array<string> |
| required_server | array<string> |
| error_message | string |
| branch | string |
| commit_ref | string |
| commit_url | string |
| skipped | boolean |
| created_at | datetime |
| updated_at | datetime |
| published_at | datetime |
| title | string |
| context | string |
| locked | boolean |
| review_url | string |
| framework | string |
| skew_protection_token | string (sensitive) |
| function_schedules | array<{name string, cron string}> |
| functions_region | string |
| functions_region_overrides | array<{name string, region string}> |

### forms (definition `form`)
| Field | Type |
|---|---|
| id | string |
| site_id | string |
| name | string |
| paths | array<string> |
| submission_count | integer |
| fields | array<object> (free-form field descriptors, e.g. `{"name":"email","type":"email"}`) |
| created_at | datetime |

### submissions (definition `submission`)
| Field | Type |
|---|---|
| id | string |
| number | integer |
| email | string |
| name | string |
| first_name | string |
| last_name | string |
| company | string |
| summary | string |
| body | string |
| data | object (free-form submitted key/values) |
| created_at | datetime |
| site_url | string |

Note: the submission object has no `site_id` / `form_id` in the OpenAPI definition. TBD: confirm against a live response whether `form_id` / `site_id` are returned (the live API is believed to include `form_id`, `ip`, `user_agent`, `ordered_human_fields`, `human_fields`, but they are not in the official definition). The connector should add the parent `site_id` itself when fanning out.

## **Get Object Primary Keys**
No API; static. All five tables: primary key `id` (string). For child tables the connector injects `site_id` from the fan-out loop if absent (deploys, forms already carry `site_id`).

## **Object's ingestion type**
| Table | Type | Cursor | Notes |
|---|---|---|---|
| accounts | `snapshot` | none | small list, no change filter |
| sites | `cdc` | `updated_at` | no server-side filter: full listing each run, filter client-side |
| deploys | `cdc` | `updated_at` | deploys mutate state (building -> ready); per-site fan-out, client-side filter |
| forms | `snapshot` | none | no pagination/filter params in spec; `submission_count` changes without a changed timestamp, so a snapshot is the safe choice (an incremental read on `created_at` would miss count updates) |
| submissions | `append` | `created_at` | immutable once created; client-side filter |

No delete feed exists for any object (see Read API / deletes). `cdc_with_deletes` is not available.

## **Read API for Data Retrieval**

### Common
- Method: `GET`. Responses are JSON arrays (no envelope).
- Pagination: `page` (integer, 1-based) and `per_page` (integer, **max 100**) query params. Responses also carry an RFC 5988 `Link` header with `rel="next"` / `rel="last"`. Algorithm: request `page=1&per_page=100`, follow `Link rel="next"` if present, else increment `page` until an empty array or fewer than `per_page` items are returned.
- There is **no server-side `since`/`updated_after` filter** on any of these list endpoints. Incremental reads fetch every page and filter client-side.
- Ordering: not documented. Netlify is observed to return newest first for deploys and submissions, but this is TBD/unverified, so do not stop paging early; paginate fully and filter by cursor. Track the max cursor seen and persist it only after the full pass.
- Lookback: re-read with a small overlap (e.g. subtract a few minutes from the stored cursor) and dedupe by `id` on upsert; ISO-8601 strings in a single timezone (UTC, `Z`) compare lexically.
- Rate limit: about 500 requests/min per token (general API). Responses include `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset`. On `429`, wait using `Retry-After` if present, else `X-RateLimit-Reset`, else exponential backoff. Retry on 429/500/502/503/504 (bounded tries with exponential backoff). A `404` on a child endpoint (site deleted mid-run) should be treated as empty. Other 4xx fail the sync. Fan-out cost = (number of sites) x (pages) per child table, so throttle.

### accounts
`GET /accounts` — optional `minimal` query param is marked `x-internal`; do not use.
```bash
curl -H "Authorization: Bearer $T" "https://api.netlify.com/api/v1/accounts"
```
Example response (truncated):
```json
[{"id":"5f1...","name":"Acme","slug":"acme","type_name":"Starter","capabilities":{"sites":{"included":500,"used":3},"collaborators":{"included":1,"used":1}},"created_at":"2020-01-01T00:00:00.000Z","updated_at":"2024-05-01T00:00:00.000Z"}]
```
Snapshot each run. Not paginated per spec; still tolerate `Link` headers.

### sites
`GET /sites?page=1&per_page=100` — optional `name` (string filter), `filter` (`all` | `owner` | `guest`; default `all`).
```bash
curl -H "Authorization: Bearer $T" "https://api.netlify.com/api/v1/sites?page=1&per_page=100&filter=all"
```
Example response (truncated): `[{"id":"abc","name":"my-site","state":"current","url":"http://my-site.netlify.app","account_slug":"acme","created_at":"...","updated_at":"..."}]`

### deploys
`GET /sites/{site_id}/deploys?page=1&per_page=100`. Decision: the connector sends only `page` and `per_page`, the two parameters the official OpenAPI spec lists for this endpoint. Netlify's guides mention extra filters (`deploy-previews`, `production`, `state`, `branch`, `latest-published`), but they are not in the spec, so the connector does not use them and reads all deploy contexts.
```bash
curl -H "Authorization: Bearer $T" "https://api.netlify.com/api/v1/sites/abc/deploys?page=1&per_page=100"
```
Example: `[{"id":"d1","site_id":"abc","state":"ready","branch":"main","commit_ref":"9f2...","context":"production","created_at":"...","updated_at":"...","published_at":"..."}]`

### forms
`GET /sites/{site_id}/forms` — the spec lists only the `site_id` path param and no pagination params. Decision: the connector sends no `page`/`per_page`, reads the single response array, and follows a `Link rel="next"` header only if one is returned.
Example: `[{"id":"f1","site_id":"abc","name":"contact","paths":["/contact"],"submission_count":12,"fields":[{"name":"email","type":"email"}],"created_at":"..."}]`

### submissions
`GET /sites/{site_id}/submissions?page=1&per_page=100` (all forms of a site, verified/non-spam submissions). Optional `state=spam` returns spam submissions (documented in Netlify's guide, not in the OpenAPI parameter list; TBD verify). Alternative per form: `GET /forms/{form_id}/submissions`.
Example: `[{"id":"s1","number":5,"email":"a@b.com","name":"A","body":"hi","data":{"email":"a@b.com","message":"hi"},"created_at":"2024-05-01T10:00:00.000Z","site_url":"https://my-site.netlify.app"}]`

### Deletes
Deleted sites, deploys, forms or submissions simply disappear from list responses. There is no tombstone, events feed, or `deleted` flag in the core API. Deletes cannot be detected incrementally; snapshot tables (accounts, forms) reflect them on each run, incremental tables retain stale rows.

## **Field Type Mapping**
| API type | Spark/standard type |
|---|---|
| string (ids, names, urls, enums like `state`, `context`) | StringType |
| string, format dateTime (`created_at`, `updated_at`, `published_at`) | TimestampType (parse ISO-8601 with `Z`; or keep StringType and cast downstream) |
| integer (`number`, `submission_count`, `included`, `used`, `installation_id`) | LongType |
| number (`review_id`) | LongType (value is integral in practice; TBD) |
| boolean | BooleanType |
| array<string> | ArrayType(StringType) |
| array<object>, free-form object (`fields`, `data`, `capabilities`, `function_schedules`) | StringType holding JSON (free-form keys) or Struct where fixed (`capabilities.sites`, `build_settings`) |
| nested `published_deploy` (site) | Struct of deploy fields, or JSON string |

Notes: fields may be absent or `null` on any record; treat all as nullable. Sensitive fields (`password`, `default_hooks_data.access_token`, `build_settings.env`, `skew_protection_token`) should be dropped or kept out of persisted output.

## Sources and References
| Source | URL | Confidence |
|---|---|---|
| Netlify OpenAPI spec (swagger.yml) | https://raw.githubusercontent.com/netlify/open-api/master/swagger.yml | Official, highest (schemas, params, base URL, auth) |
| Netlify API docs / get started | https://docs.netlify.com/api-and-cli-guides/api-guides/get-started-with-api/ | Official, high (rate limits, submissions `state=spam`) |
| Netlify API reference | https://open-api.netlify.com/ | Official, high |
| Community reference connector (public GitHub) | netlify/connector.py, README.md | Medium (tables, page/per_page=100, retry, client-side incremental) |
| Other integration catalogs | n/a | No Netlify connector found; not used |

Conflicts: A reference connector treats `forms` as incremental on `created_at`; this doc recommends snapshot because `submission_count` changes without a timestamp change (reasoned from the schema, not verified live). Items marked TBD need confirmation against a live account (ordering, extra submission fields, deploy filters, forms pagination).

## Research Log
| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|---|---|---|---|---|
| Official OpenAPI | https://raw.githubusercontent.com/netlify/open-api/master/swagger.yml | 2026-12-12 | High | Endpoints, page/per_page params, all field schemas, bearer/OAuth2 auth |
| Official docs | https://docs.netlify.com/api-and-cli-guides/api-guides/get-started-with-api/ | 2026-12-12 | High (via search summary) | Rate limits ~500/min, rate-limit headers, spam state |
| Community reference connector | public GitHub repository | 2026-12-12 | Medium | Table set, pagination to empty page, retries on 429/5xx, 404 -> empty, client-side cursors |
| Other integration catalogs | n/a | 2026-12-12 | n/a | No Netlify connector found (from baseline.md) |
