# **Front API Documentation**

Scope of this batch: `conversations`, `contacts`, `accounts`, `teammates`, `inboxes`, `tags` (Front Core API, read-only).

## **Authorization**

- **Preferred method: API token (Bearer).** An admin creates a company-level API token in Front (Settings > Developers > API tokens) and grants it the scopes: `conversations:read`, `contacts:read`, `accounts:read`, `teammates:read`, `inboxes:read`, `tags:read`. Tokens are company-level (not tied to a user).
- Alternative (not used): OAuth for partner apps. Note in Known Quirks; the connector only stores the API token.
- Header: `Authorization: Bearer <api_token>`; `Accept: application/json`.
- Base URL: `https://api2.frontapp.com`. (Responses use company-specific `https://<company>.api.frontapp.com/...` links in `_links` / `_pagination.next`; these are usable as-is.)

```bash
curl -H "Authorization: Bearer $FRONT_API_TOKEN" -H "Accept: application/json" \
  "https://api2.frontapp.com/teammates"
```

Connection parameter: `api_token` (secret). Optional: `start_date` (ISO 8601, initial incremental cursor), `page_limit` (<=100).

## **Object List**

The object list is **static** (no discovery endpoint is used):

| Table | Endpoint | Notes |
|---|---|---|
| `conversations` | `GET /conversations` | Top-level |
| `contacts` | `GET /contacts` | Top-level |
| `accounts` | `GET /accounts` | Top-level |
| `teammates` | `GET /teammates` | Top-level, not paginated |
| `inboxes` | `GET /inboxes` | Top-level, not paginated |
| `tags` | `GET /tags` | Top-level; includes company, team and teammate tags |

Get-by-id variants exist (`GET /conversations/{id}`, `/contacts/{id}`, `/accounts/{id}`, `/teammates/{id}`, `/inboxes/{id}`, `/tags/{id}`) but are not needed for table reads.

### Deferred Tables
Child resources, deferred (need per-parent fan-out, heavier rate-limit cost): `conversation_events`/`events` (`GET /events`, `GET /conversations/{id}/events`), `conversation_messages`, `conversation_comments`, `conversation_followers`, `inbox_channels`, `inbox_conversations`, `account_contacts`, `links`, `channels`, `contact_lists`/groups, `teams`, `message_template`s, `shifts`.

## **Object Schema**

No schema API; schemas are static, taken from the official OpenAPI definitions (list endpoints). Timestamps are Unix **seconds** (floating point possible; other clients accept both seconds and milliseconds formats). Every record also has `_links` (`self`, and `related.*` for conversations); it is not needed as a column.

### conversations
| Field | Type | Notes |
|---|---|---|
| id | string | e.g. `cnv_yo1kg5q` |
| type | string | `conversation`, `discussion`, `task` |
| subject | string | |
| status | string | `archived`, `unassigned`, `deleted`, `assigned` |
| status_id | string | only if ticketing enabled |
| status_category | string | `open`, `waiting`, `resolved`; ticketing only |
| ticket_ids | array<string> | |
| assignee | struct (teammate) | id, email, username, first_name, last_name, is_admin, is_available, is_blocked, type, custom_fields; may be null |
| recipient | struct | name (nullable), handle, role (`from`,`to`,`cc`,`bcc`,`reply-to`) |
| tags | array<struct> | id, name, description, highlight, is_private, is_visible_in_conversation_lists, created_at, updated_at |
| links | array<struct> | id, name, type, external_url, custom_fields |
| custom_fields | map<string, any> | keys are field names in Front UI; store as JSON string/map |
| created_at | number | |
| updated_at | number | |
| waiting_since | number | oldest unreplied message |
| is_private | boolean | |
| is_closed | boolean | |
| scheduled_reminders | array<struct> | created_at, scheduled_at, updated_at |
| description | string, nullable | tasks only |
| due_at | number, nullable | tasks only |
| metadata | struct | external_conversation_ids: array<string> |

### contacts
| Field | Type | Notes |
|---|---|---|
| id | string | `crd_...` |
| name | string | |
| description | string | |
| avatar_url | string | |
| links | array<string> | |
| groups | array<struct> | deprecated; id, name, is_private |
| lists | array<struct> | id, name, is_private |
| handles | array<struct> | handle (string), source (`twitter`,`email`,`phone`,`facebook`,`intercom`,`front_chat`,`custom`) |
| custom_fields | map<string, any> | |
| is_private | boolean | |

Note: the official list-contacts response schema has no `created_at`/`updated_at` field, although `updated_at` is a valid `sort_by` value and `q[updated_after]`/`q[updated_before]` are valid filters. Decision: the contacts cursor is a connector-side watermark (the UTC epoch seconds at which the previous run started, minus a 60 s lookback), not a record field. Each run requests `q[updated_after]=<watermark>`; records are upserted by `id`. A record-level `updated_at` cursor is not relied on.

### accounts
| Field | Type | Notes |
|---|---|---|
| id | string | |
| name | string | |
| logo_url | string, nullable | |
| description | string, nullable | |
| domains | array<string> | |
| external_id | string, nullable | |
| custom_fields | map | |
| created_at | number | |
| updated_at | number | |

### teammates
id, email, username, first_name, last_name (strings); is_admin, is_available, is_blocked (boolean); type (`user`,`visitor`,`ai`,`api`,`application`,`bulk_reply`,`csat`,`integration`,`macro`,`rule`,`smart_csat`); custom_fields (map).

### inboxes
id (string), name (string), is_private (boolean), is_public (boolean), custom_fields (map).

### tags
id, name (string); description, highlight (string, nullable); is_private, is_visible_in_conversation_lists (boolean); created_at, updated_at (number).

Example (conversations, abridged):
```json
{"_pagination":{"next":"https://acme.api.frontapp.com/conversations?limit=25&page_token=abc"},
 "_results":[{"id":"cnv_yo1kg5q","type":"discussion","subject":"Hi","status":"assigned",
  "assignee":{"id":"tea_1","email":"a@b.com"},"recipient":{"handle":"x@y.com","role":"from"},
  "tags":[],"created_at":1701806790.536,"updated_at":1701806800.1,"is_private":false,"is_closed":false}]}
```

## **Get Object Primary Keys**

No API; static. Primary key is `id` for all six tables.

## **Object's ingestion type**

| Table | Type | Reason |
|---|---|---|
| conversations | `cdc` | `updated_at` present; no delete feed (deleted conversations show `status = deleted`, so they arrive as updates) |
| contacts | `cdc` | server filter `q[updated_after]` with a connector-side watermark (see Contacts note); deletions not reported |
| accounts | `cdc` | `updated_at` present in records; `sort_by=updated_at` is documented as valid, so sort `updated_at desc` and stop below the cursor minus lookback |
| teammates | `snapshot` | tiny, unpaginated, no timestamps |
| inboxes | `snapshot` | unpaginated, no timestamps |
| tags | `snapshot` | `updated_at` exists but only `sort_by=id` and no filter; small table |

## **Read API for Data Retrieval**

All reads are `GET`, response envelope `{"_pagination": {"next": <url|null>}, "_links": {...}, "_results": [...]}`.

### Pagination
Query `limit` (max 100) and `page_token`. Follow `_pagination.next` (a full URL containing the `page_token`) until it is null. `teammates` and `inboxes` return the whole list in one response (no `_pagination`, no `limit`).

### conversations — `GET /conversations`
- Params: `q` (object; `q[statuses][]` = `assigned|unassigned|archived|trashed`; with ticketing `q[status_categories][]` or `q[status_ids][]`), `limit`, `page_token`, `sort_by` (only `date`), `sort_order` (`asc`/`desc`).
- Default order: most recently updated first, respecting the company's bump settings.
- **Status filter:** the docs do not state the default status set, so the connector always passes all four statuses explicitly: `q[statuses][]=assigned&q[statuses][]=unassigned&q[statuses][]=archived&q[statuses][]=trashed`. With ticketing enabled the same statuses still apply.
- Incremental strategy: there is **no server-side `updated_after` filter** on list. Options: (a) scan newest-first and stop at the first page whose records all have `updated_at` < stored cursor minus lookback (bump settings can reorder conversations relative to `updated_at`, so the stop rule uses a 1-hour lookback and never stops on the first old record; it stops only after a full page whose records are all older than the cursor minus lookback); (b) `GET /conversations/search/{query}` with `after:<unix>` (matches conversations with *messages or comments* after that time, not metadata changes; limited to 40% of company rate limit). Preferred: (a) with lookback of 1 hour, cursor `updated_at`; fallback full snapshot if the first run has no cursor. A client-side `created_at` cursor would miss updates.
- Deletes: `status = deleted` rows appear as records.

### contacts — `GET /contacts`
- Params: `q[updated_after]`, `q[updated_before]` (seconds, up to 3 decimals), `limit`, `page_token`, `sort_by` (`created_at`|`updated_at`), `sort_order`.
- Incremental: `q[updated_after]=<cursor>&sort_by=updated_at&sort_order=asc`, cursor = max `updated_at` seen. Lookback small (e.g. 60 s).

### accounts — `GET /accounts`
- Params: `limit`, `page_token`, `sort_by` (`created_at`|`updated_at`), `sort_order`. No filter. Incremental by sorting `updated_at desc` and stopping below the cursor; or snapshot (small table).

### tags — `GET /tags`; params `limit`, `page_token`, `sort_by` (`id` only), `sort_order`. Snapshot.
### teammates — `GET /teammates`; no params. Snapshot.
### inboxes — `GET /inboxes`; no params. Snapshot.

### Rate limits
Default 50 requests/minute per company (all tokens share it; higher on paid tiers/add-on). Partner OAuth integrations 120 rpm separately. Response headers: `x-ratelimit-limit`, `x-ratelimit-remaining`, `x-ratelimit-reset` (unix time, <=1 min away). On `429` honour `retry-after` (seconds) and retry. Search endpoints are limited to 40% of the company limit. Use `limit=100` to minimise calls.

## **Field Type Mapping**

| Front type | Spark type |
|---|---|
| string | StringType |
| boolean | BooleanType |
| number (unix timestamp, seconds, may be fractional) | DoubleType in raw form; convert to TimestampType (seconds to timestamp) for `created_at`/`updated_at`/`waiting_since`/`due_at`/`scheduled_*` |
| array<string> | ArrayType(StringType) |
| object | StructType |
| custom_fields (free-form object) | MapType(String, String) or JSON string (values can be heterogeneous) |

Enums are plain strings. Nullable fields: assignee, recipient.name, description, highlight, logo_url, external_id, due_at.

## **Known Quirks**
- OAuth is an alternative; only API token documented here.
- Search-based filters on conversations apply to message activity, not conversation metadata.
- `groups` on contacts is deprecated in favour of `lists`.
- Rate limit is per company and shared with other tokens.

## **Research Log**

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|---|---|---|---|---|
| Official Docs | https://dev.frontapp.com/reference/list-conversations | 2026-12-12 | High | params, schema |
| Official Docs | https://dev.frontapp.com/reference/list-contacts | 2026-12-12 | High | `q[updated_after]`, schema |
| Official Docs | https://dev.frontapp.com/reference/list-accounts | 2026-12-12 | High | params, schema |
| Official Docs | https://dev.frontapp.com/reference/list-teammates | 2026-12-12 | High | schema |
| Official Docs | https://dev.frontapp.com/reference/list-inboxes | 2026-12-12 | High | schema |
| Official Docs | https://dev.frontapp.com/reference/list-tags | 2026-12-12 | High | params, schema |
| Official Docs | https://dev.frontapp.com/docs/pagination | 2026-12-12 | High | limit max 100, `_pagination.next` |
| Official Docs | https://dev.frontapp.com/docs/rate-limiting | 2026-12-12 | High | 50 rpm, headers, 429/retry-after |
| Official Docs | https://dev.frontapp.com/docs/create-and-revoke-api-tokens | 2026-12-12 | High | API token model |
| Official Docs | https://dev.frontapp.com/docs/query-object-q | 2026-12-12 | High | `q[...]` syntax |
| Official Docs | https://dev.frontapp.com/docs/search-1 | 2026-12-12 | High | `after`/`before` semantic |
| Community connector | existing open-source Front connector | 2026-12-12 | Medium | streams, `_results`, cursor choices, 429 handling |
