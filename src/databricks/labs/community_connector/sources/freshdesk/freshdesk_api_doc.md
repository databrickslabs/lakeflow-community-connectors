# **Freshdesk API Documentation**

Scope of this document: `tickets`, `conversations`, `time_entries`, `satisfaction_ratings`, `contacts`, `companies`, `agents`, `groups` (REST API v2, read operations only).

## **Authorization**

- **Preferred method: API key over HTTP Basic auth.** The API key is the username and any dummy string (conventionally `X`) is the password. The `Authorization` header is `Basic base64("<api_key>:X")`.
- Connector inputs: `domain` (the helpdesk host, e.g. `acme.freshdesk.com`; it must be a Freshdesk domain, not a custom CNAME) and `api_key`.
- Base URL: `https://{domain}/api/v2/`.
- The API key is in the Support Portal under Profile settings. Access follows the permissions of the user that owns the key, so an agent with limited rights sees only the data those rights allow.
- Alternatives (note only): OAuth 2.0 scopes (e.g. `freshdesk.tickets.view_all`) are listed in the docs. The connector uses the API key only.

```bash
curl -v -u <api_key>:X -H "Content-Type: application/json" \
  -X GET 'https://acme.freshdesk.com/api/v2/tickets?per_page=100'
```

- A 401 means bad credentials. A 403 means the user lacks permission for the resource. A 429 means the rate limit was exceeded (see Rate limits).

## **Object List**

The object list is static. No API endpoint enumerates the tables.

| Table | Endpoint | Layered under |
|---|---|---|
| `tickets` | `GET /api/v2/tickets` | top level |
| `conversations` | `GET /api/v2/tickets/{ticket_id}/conversations` | child of `tickets` (one call per ticket) |
| `time_entries` | `GET /api/v2/time_entries` (also `GET /api/v2/tickets/{id}/time_entries`) | top level |
| `satisfaction_ratings` | `GET /api/v2/surveys/satisfaction_ratings` (also `GET /api/v2/tickets/{id}/satisfaction_ratings`) | top level |
| `contacts` | `GET /api/v2/contacts` | top level |
| `companies` | `GET /api/v2/companies` | top level |
| `agents` | `GET /api/v2/agents` | top level |
| `groups` | `GET /api/v2/groups` | top level |

Single-object GET endpoints (`/tickets/{id}`, `/contacts/{id}`, `/companies/{id}`, `/agents/{id}`, `/groups/{id}`) exist and return the same shape as the list items. The connector does not need them.

## **Object Schema**

There is no schema-discovery endpoint for these tables. Schemas are static, as documented below. Only custom fields vary per account (`custom_fields` is a free-form object). Fields that are blank are returned as `null`, not omitted. Timestamps are UTC ISO-8601 (`YYYY-MM-DDTHH:MM:SSZ`). Some endpoints return an offset form such as `2014-01-08T09:08:53+05:30` (seen in the company and group examples).

Field lists combine the official response samples with a third-party reference schema. Fields that appear in only one of the two are marked.

### tickets
`id` (int), `subject` (string), `description` (string, HTML; only with `include=description`), `description_text` (string; only with `include=description`), `structured_description` (object; official sample only), `status` (int), `priority` (int), `source` (int), `source_info` (int/object; official sample only, TBD: exact type), `type` (string, nullable), `requester_id` (int), `responder_id` (int), `group_id` (int), `company_id` (int), `product_id` (int), `email_config_id` (int), `association_type` (int; reference only), `associated_tickets_count` (int; reference only), `cc_emails`, `fwd_emails`, `reply_cc_emails`, `ticket_cc_emails` (array of string; the last is reference only), `to_emails` (array of string), `spam` (bool), `is_escalated` (bool), `fr_escalated` (bool), `nr_escalated` (bool; reference only), `due_by`, `fr_due_by`, `nr_due_by` (datetime; `nr_due_by` reference only), `tags` (array of string; reference only), `custom_fields` (object), `created_at`, `updated_at` (datetime), `requester` (object; `include=requester`: `id`, `name`, `email`, `mobile`, `phone`), `stats` (object; `include=stats`: `closed_at`, `resolved_at`, `first_responded_at`, ...). TBD: the full key list of `stats` is not spelled out in the docs.

### conversations
`id` (int), `ticket_id` (int), `user_id` (int), `body` (string, HTML), `body_text` (string), `structured_body` (object; official sample only), `incoming` (bool), `private` (bool), `source` (int), `category` (int; reference only), `support_email` (string), `from_email` (string), `to_emails`, `cc_emails`, `bcc_emails` (array of string), `attachments` (array of object), `source_additional_info` (object; reference only), `last_edited_at` (datetime; official sample only), `last_edited_user_id` (int; official sample only), `created_at`, `updated_at` (datetime).

### time_entries
`id` (int), `ticket_id` (int), `agent_id` (int), `company_id` (int; reference only), `billable` (bool), `note` (string), `timer_running` (bool), `time_spent` (string `HH:MM`), `executed_at` (datetime), `start_time` (datetime), `created_at`, `updated_at` (datetime).

### satisfaction_ratings
`id` (int), `survey_id` (int), `ticket_id` (int), `user_id` (int), `agent_id` (int), `group_id` (int, nullable), `feedback` (string), `ratings` (object mapping question key such as `default_question` or `question_<n>` to an int score, e.g. `-102`), `created_at`, `updated_at` (datetime).

### contacts
`id` (int), `name`, `email`, `phone`, `mobile`, `twitter_id`, `unique_external_id` (string; reference only), `address`, `description`, `job_title`, `language`, `time_zone` (string), `company_id` (int), `other_companies` (array; official sample only, TBD: element shape), `active` (bool), `deleted` (bool; present in some official samples), `contact_type` (string; official sample only), `social_handler` (array; official sample only), `facebook_id` (int; reference only), `csat_rating` (int; reference only), `preferred_source` (string; reference only), `custom_fields` (object), `created_at`, `updated_at` (datetime).

### companies
`id` (int), `name`, `description`, `note` (string), `domains` (array of string), `health_score`, `account_tier`, `industry` (string), `renewal_date` (datetime), `custom_fields` (object), `created_at`, `updated_at` (datetime).

### agents
`id` (int), `available` (bool), `available_since` (datetime), `occasional` (bool), `signature` (string), `ticket_scope` (int: 1 global, 2 group, 3 restricted), `type` (string, e.g. `support_agent`), `focus_mode` (bool; official sample only), `last_active_at` (datetime; reference only), `contact` (nested object: `active`, `email`, `job_title`, `language`, `last_login_at`, `mobile`, `name`, `phone`, `time_zone`, `created_at`, `updated_at`), `created_at`, `updated_at` (datetime).

### groups
`id` (int), `name`, `description` (string), `business_hour_id` (int), `escalate_to` (int), `unassigned_for` (string, e.g. `30m`), `auto_ticket_assign` (int), `group_type` (string; reference only), `created_at`, `updated_at` (datetime).

## **Get Object Primary Keys**

There is no API for primary keys. All eight tables use the static key `id`. the reference connector also uses `id` alone for conversations, time entries and satisfaction ratings (source: its manifest). Decision: use `id` as the key, as the docs and the reference connector do. The docs do not say outright that these ids are unique across tickets, so the connector keeps `ticket_id` as a column and does not rely on it for the key.

## **Object's ingestion type**

| Table | Type | Cursor | Reason |
|---|---|---|---|
| `tickets` | `cdc` | `updated_at` | Server-side `updated_since` filter. Deleted and spam tickets are excluded by default. |
| `conversations` | `cdc` | `updated_at` | Child of tickets. Only tickets updated since the cursor are re-fetched. Decision: follow the reference connector, which re-reads conversations only for tickets returned by the incremental tickets read. This assumes a reply or note bumps the ticket's `updated_at`; the docs do not state it, so it is an assumption, not a verified fact. |
| `time_entries` | `snapshot` | none | The only date filters are `executed_after` and `executed_before`, which filter on `executed_at`, not on a modification time. Edits to old entries would be missed. the reference connector also reads it without a cursor. |
| `satisfaction_ratings` | `cdc` | `updated_at` (filter is `created_since`) | The only server-side date filter is `created_since`. Use a lookback window (the reference connector uses 14 days by default) to pick up updated ratings. Treated as upserts by `id`. |
| `contacts` | `cdc` | `updated_at` | `_updated_since` filter (the name used by the reference connector). |
| `companies` | `snapshot` | none | The `updated_since` filter is not confirmed to be honored, and the reference connector reads companies without a cursor. Small table, read in full each run. |
| `agents` | `snapshot` | none | No date filter. Small table. |
| `groups` | `snapshot` | none | No date filter. Small table. |

Deletes: none of these tables has a delete feed in the list API. Deleted tickets are available only with `filter=deleted` on `/tickets`, and contacts with `state=deleted`. These are not `cdc_with_deletes`. A connector may read them separately, but that is out of scope here. Decision: deleted records are not propagated; the connector reads only non-deleted tickets and contacts.

## **Read API for Data Retrieval**

### Pagination (all list endpoints)
- `per_page` defaults to 30 and the maximum is 100. Larger or invalid values return an error.
- `page` starts at 1. The `link` response header carries `<url>; rel="next"` while more pages exist and is absent on the last page. Prefer following `link` over counting pages.
- **Tickets limit:** at most 300 pages (30,000 tickets) are returned per query. Beyond that the API returns HTTP 400 (message: "You cannot access tickets beyond the 300th page", as handled in the reference connector). Work around it by advancing `updated_since` to the last `updated_at` seen, using `order_by=updated_at&order_type=asc`, and starting again at page 1.

### tickets
`GET /api/v2/tickets`

| Param | Notes |
|---|---|
| `updated_since` | ISO-8601 UTC. Without it, **only tickets created in the last 30 days** are returned. Always send it. |
| `order_by` | `created_at` (default), `due_by`, `updated_at`, `status` |
| `order_type` | `asc` or `desc` (default `desc`) |
| `include` | `stats`, `requester`, `description`, comma-separated. Each include costs 2 extra API credits. For accounts created after 2018-11-30 the description is returned only with `include=description`. |
| `filter` | `new_and_my_open`, `watching`, `spam`, `deleted` |
| `requester_id`, `email`, `unique_external_id`, `company_id` | filters |
| `per_page`, `page` | pagination |

Incremental read: `updated_since=<cursor>&order_by=updated_at&order_type=asc&include=description,requester,stats&per_page=100`. The reference connector sends the same parameters, with a default start 3650 days back when no `start_date` is configured.

```bash
curl -u <api_key>:X 'https://acme.freshdesk.com/api/v2/tickets?updated_since=2024-01-01T00:00:00Z&order_by=updated_at&order_type=asc&include=description,stats&per_page=100'
```

Credits: a call with N includes costs 1 + 2N credits.

### conversations
`GET /api/v2/tickets/{ticket_id}/conversations?per_page=100&page=N`. Returns replies and notes for one ticket. Ticket creation itself is not in this list (the first message is the ticket description). There is no top-level conversations endpoint and no date filter. Read it by iterating tickets (the parent's incremental set) and calling this endpoint per ticket. This is expensive: one request per ticket against the rate limit.

### time_entries
`GET /api/v2/time_entries`. Filters: `company_id`, `agent_id`, `executed_after`, `executed_before`, `billable=true|false`. Paginated as above. Per-ticket variant: `GET /api/v2/tickets/{id}/time_entries`.

### satisfaction_ratings
`GET /api/v2/surveys/satisfaction_ratings`. Filters: `created_since` (ISO-8601 UTC), `user_id`. Per-ticket variant: `GET /api/v2/tickets/{ticket_id}/satisfaction_ratings`. Requires the satisfaction survey feature on the plan. Decision: the connector surfaces any 401/403/404 from this endpoint as an error that names the table, and does not silently return zero rows.

### contacts
`GET /api/v2/contacts`. Filters: `email`, `mobile`, `phone`, `company_id`, `state` (`blocked`, `deleted`, `unverified`, `verified`), `contact_type` (`contact`, `visitor`), `_updated_since`. By default blocked and deleted contacts are excluded. Conflict: the official docs name the parameter `updated_since`, while the reference connector manifest sends `_updated_since`. Decision: send `_updated_since`, the form the reference connector uses in production. Sending the unverified name risks a server that silently ignores it and returns the full table, so the connector also drops rows older than the requested start and logs it.

### companies
`GET /api/v2/companies`. Filter: `updated_since`. All companies are returned by default. `GET /api/v2/companies/autocomplete?name=` is a search endpoint and is not used.

### agents
`GET /api/v2/agents`. Filters: `email`, `mobile`, `phone`, `state` (`fulltime`, `occasional`). Alphabetical by default. Agents are returned in full on every read.

### groups
`GET /api/v2/groups`. No filters. `GET /api/v2/groups/{id}/agents` lists a group's members and is not needed.

### Example response (time_entries)
```json
[{"id": 1, "billable": true, "note": null, "timer_running": false, "agent_id": 5,
  "ticket_id": 20, "time_spent": "01:30", "executed_at": "2015-08-24T13:21:49Z",
  "start_time": "2015-08-24T13:21:49Z", "created_at": "2015-08-24T13:21:50Z",
  "updated_at": "2015-08-24T13:21:50Z"}]
```

### Rate limits
- Per-minute and account-wide, set by plan (older plans use hourly limits). Trials get 50 calls per minute. Per-minute totals are Growth 100, Pro 400, Enterprise 700. Older plans: Blossom 100, Garden 200, Estate 400, Forest 700. The hourly plan figures are 3000 for Blossom and Garden, and 5000 for Estate and Forest.
- Per-endpoint sub-limits for list endpoints: Tickets List and Contacts List are 40 (Growth), 100 (Pro), and 200 (Enterprise) per minute.
- Invalid requests count too. Includes cost extra credits (above).
- On 429 the response has a `Retry-After` header (seconds). Wait and retry. Rate-limit headers are returned on every response (`X-Ratelimit-Total`, `X-Ratelimit-Remaining`, and per-API variants). TBD: exact header names should be checked against a live response.
- Conversations are the heaviest table (1 call per ticket). Throttle based on the plan's per-minute limit.

## **Field Type Mapping**

| API type | Spark type |
|---|---|
| integer ids and enum codes (`status`, `priority`, `source`, `ticket_scope`, ...) | LongType |
| string | StringType |
| boolean | BooleanType |
| datetime (UTC ISO-8601, sometimes with offset) | TimestampType (parse offsets, normalise to UTC) |
| `time_spent` (`HH:MM`) | StringType (keep as returned) |
| array of string (`cc_emails`, `tags`, `domains`, ...) | ArrayType(StringType) |
| `custom_fields`, `ratings`, `stats`, `requester`, `structured_*`, `source_additional_info` | StructType where fixed, else MapType(StringType, StringType) or a JSON string. `custom_fields` and `ratings` have account-specific keys, so store them as a map or JSON string. |
| `contact` (agents) | StructType (fields above) |
| `attachments`, `other_companies`, `social_handler` | ArrayType of struct or a JSON string |

Enums (from the ticket docs, to verify on live data, TBD): `status` 2 Open, 3 Pending, 4 Resolved, 5 Closed; `priority` 1 Low to 4 Urgent; `source` 1 Email, 2 Portal, 3 Phone, 7 Chat, 9 Feedback Widget, 10 Outbound Email. Custom statuses may add more values. Unknown fields should be tolerated, and missing ones read as `null`.

## **Known Quirks**

- `tickets` without `updated_since` returns only the last 30 days.
- The 300-page cap (30,000 records) applies to ticket listing and needs cursor advancement as described above.
- The description is not returned by default for accounts created after 2018-11-30. Use `include=description`.
- The ticket's `include` options each cost 2 extra credits.
- Contacts' filter name is documented inconsistently (`updated_since` vs `_updated_since`); the connector sends `_updated_since` and guards against it being ignored.
- `satisfaction_ratings` can filter only by `created_since`, so updates to old ratings need a lookback window.
- Time entries cannot be filtered by modification time.
- Alternative auth (OAuth 2.0) exists but is not used.

## Sources and References

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|---|---|---|---|---|
| Official docs | https://developers.freshdesk.com/api/ | 2026-12-10 | Highest | Auth, pagination, rate limits, list endpoints, filters, sample responses for all eight tables |
| Third-party reference connector manifest | (public source-freshdesk connector manifest) | 2026-12-10 | High | Endpoint paths, primary keys, cursor fields and request params, 300-page reset, conversations as ticket substream, extra schema fields, lookback for ratings |

Conflicts and how they were settled: the official docs take priority except where a filter name is unverified. For contacts the connector uses the reference connector's `_updated_since`; for companies it follows the reference connector and reads without a cursor. No user-provided documentation was supplied.
