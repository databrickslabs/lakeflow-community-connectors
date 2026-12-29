# **Calendly API Documentation**

Base URL: `https://api.calendly.com` (API v2, JSON). Scope of this doc: `scheduled_events`, `event_invitees`, `event_types`, `organization_memberships` (read-only).

## **Authorization**
- Preferred method: **Personal Access Token (PAT)** sent as a bearer token. (OAuth 2.0 also works against the same endpoints; see Known Quirks.)
- Header: `Authorization: Bearer <token>` on every request. No query/body auth parameters.
- Connector config: `api_key` (the PAT). Alternative OAuth 2.0 (not preferred): the connector would store `client_id`, `client_secret`, `refresh_token` and exchange them at runtime at `POST https://auth.calendly.com/oauth/token` (`grant_type=refresh_token`, client credentials sent as HTTP Basic). The connector does not run user-facing OAuth flows.

```bash
curl -H "Authorization: Bearer $CALENDLY_TOKEN" https://api.calendly.com/users/me
```

The `GET /users/me` response (`resource.uri`, `resource.current_organization`) gives the **user URI** and **organization URI** that all list endpoints below need. The connector should call it once at start to discover `current_organization` (unless the organization URI is supplied in config).

Organization-wide listing (`organization=` filter on scheduled_events / event_types / memberships) requires the token's user to be an **admin or owner**; regular users only see their own data (`user=` filter). 

## **Object List**
Static list (no discovery API) for this scope:

| Table | Endpoint | Layering |
|---|---|---|
| `scheduled_events` | `GET /scheduled_events` | top-level, filtered by `organization` |
| `event_invitees` | `GET /scheduled_events/{event_uuid}/invitees` | child of `scheduled_events` (one request series per event) |
| `event_types` | `GET /event_types` | top-level, filtered by `organization` |
| `organization_memberships` | `GET /organization_memberships` | top-level, filtered by `organization` |

`{event_uuid}` is the last path segment of the scheduled event `uri` (`https://api.calendly.com/scheduled_events/<uuid>`).

## **Object Schema**
There is no schema-discovery endpoint; schemas are static (below). Fields are taken from official response examples and a third-party reference manifest. All nested objects/arrays can be null.

### scheduled_events
| Field | Type | Notes |
|---|---|---|
| `uri` | string | primary key; full URL |
| `id` | string | NOT returned by the API; derived from last segment of `uri` (a connector-derived field) |
| `name` | string | event name |
| `status` | string | `active` or `canceled` |
| `start_time` | timestamp | UTC ISO-8601 with ms |
| `end_time` | timestamp | |
| `event_type` | string | event type URI |
| `created_at` | timestamp | |
| `updated_at` | timestamp | |
| `meeting_notes_plain` | string | |
| `meeting_notes_html` | string | |
| `location` | struct | `type` (string), `location` (string), `join_url` (string), `status` (string), `additional_info` (string), `data` (object, free-form) |
| `invitees_counter` | struct | `active`, `limit`, `total` (numbers) |
| `event_memberships` | array<struct> | `user` (uri), `user_email`, `user_name`, `buffered_start_time`, `buffered_end_time` |
| `event_guests` | array<struct> | `email`, `created_at`, `updated_at` |
| `calendar_event` | struct | `kind`, `external_id` |
| `cancellation` | struct | `canceled_by`, `canceler_type`, `reason`, `created_at` |

### event_invitees
| Field | Type | Notes |
|---|---|---|
| `uri` | string | primary key |
| `id` | string | derived from last segment of `uri` (not in API response) |
| `scheduled_event_id` | string | injected by connector: the parent event uuid (not in API response) |
| `event` | string | parent scheduled event URI |
| `email`, `name`, `first_name`, `last_name` | string | |
| `status` | string | `active` / `canceled` |
| `timezone` | string | |
| `created_at`, `updated_at` | timestamp | |
| `rescheduled` | boolean | |
| `old_invitee`, `new_invitee` | string | invitee URIs when rescheduled |
| `cancel_url`, `reschedule_url` | string | |
| `text_reminder_number` | string | |
| `invitee_scheduled_by` | string | user URI that scheduled on behalf of invitee |
| `scheduling_method` | string | |
| `routing_form_submission` | string | URI |
| `questions_and_answers` | array<struct> | `question`, `answer`, `position` (int) |
| `tracking` | struct | `utm_campaign`, `utm_source`, `utm_medium`, `utm_content`, `utm_term`, `salesforce_uuid` (all string) |
| `payment` | struct | `external_id`, `provider`, `amount` (number), `currency`, `terms`, `successful` (boolean) |
| `no_show` | struct | `uri`, `created_at` |
| `reconfirmation` | struct | `created_at`, `confirmed_at` |
| `cancellation` | struct | `canceled_by`, `canceler_type`, `reason`, `created_at` |

### event_types
| Field | Type | Notes |
|---|---|---|
| `uri` | string | primary key |
| `name`, `slug`, `color`, `kind`, `type`, `pooling_type`, `booking_method`, `locale`, `internal_note` | string | |
| `active`, `admin_managed`, `secret`, `is_paid` | boolean | |
| `duration` | number | minutes |
| `duration_options` | array<integer> | |
| `position` | integer | |
| `scheduling_url` | string | |
| `description_plain`, `description_html` | string | |
| `created_at`, `updated_at`, `deleted_at` | timestamp | `deleted_at` set on soft-deleted types |
| `profile` | struct | `type`, `name`, `owner` (strings) |
| `locations` | array<struct> | `kind`, `location`, `additional_info`, `phone_number` |
| `custom_questions` | array<struct> | `type`, `name`, `position` (int), `enabled`, `required`, `include_other` (bool), `answer_choices` (array<string>) |

### organization_memberships
| Field | Type | Notes |
|---|---|---|
| `uri` | string | primary key |
| `role` | string | `owner`, `admin`, `user` |
| `organization` | string | organization URI |
| `created_at`, `updated_at` | timestamp | |
| `user` | struct | `uri`, `name`, `email`, `slug`, `avatar_url`, `scheduling_url`, `timezone`, `locale`, `time_notation`, `created_at`, `updated_at` |

## **Get Object Primary Keys**
Static, no API. All four tables use `uri` (globally unique URL string). Each response `resource` includes `uri`. `event_invitees.uri` is unique across events, so `uri` alone suffices.

## **Object's ingestion type**
| Table | Type | Cursor |
|---|---|---|
| `scheduled_events` | `cdc` (upserts; no delete feed — canceled events stay with `status=canceled`) | `updated_at` (client-side filter; see below) |
| `event_invitees` | `cdc` | invitee `updated_at` (client-side); all events' invitees are requested each run |
| `event_types` | `cdc` (soft deletes visible via `deleted_at` only if returned) | `updated_at` (client-side) |
| `organization_memberships` | `snapshot` (small table; removed members vanish, no delete feed) | none |

No endpoint supports an `updated_since` filter, so every "incremental" read is a server-side narrowing (where available) plus a client-side cursor filter.

## **Read API for Data Retrieval**

All are `GET`, JSON, response shape:
```json
{"collection": [ {...}, ... ],
 "pagination": {"count": 20, "next_page": "https://api.calendly.com/...&page_token=XYZ", "previous_page": null, "next_page_token": "XYZ", "previous_page_token": null}}
```

**Pagination (all four):** `count` (1–100, default 20; use 100) and `page_token`. Loop: request, then pass `pagination.next_page_token` as `page_token` while it is non-null, **keeping all other query parameters identical**.

### scheduled_events — `GET /scheduled_events`
| Param | Req | Notes |
|---|---|---|
| `organization` | one of organization/user/group required | org URI (admin/owner needed) |
| `user`, `group` | alt | |
| `status` | no | `active` or `canceled`; omit to get both (needed to capture cancellations) |
| `min_start_time`, `max_start_time` | no | UTC ISO-8601; filter on the meeting **start time**, not booking/update time |
| `invitee_email` | no | |
| `sort` | no | `start_time:asc` or `start_time:desc` |
| `count`, `page_token` | no | |

Incremental strategy: there is no server-side `updated_at` filter and no sort by `updated_at`. The connector requests `sort=start_time:asc` with `min_start_time=<start_date>`, drains every page, and filters client-side on `updated_at >= cursor` (rows equal to the cursor are read again; upserts make that safe). Rows with `updated_at` later than the connector's start time are left for the next run, so the cursor never passes an update written into an already-read page. There is no lookback window: a re-read that returns only rows older than the saved cursor ends at an unchanged offset, which the framework treats as no data. Using `min_start_time = cursor` instead would miss cancellations/edits of meetings that already started before the cursor, so it is not safe for update capture; the scan is full each run and cost grows with history.

Example:
```bash
curl --get https://api.calendly.com/scheduled_events -H "Authorization: Bearer $T" \
  --data-urlencode "organization=https://api.calendly.com/organizations/ORG" \
  --data-urlencode "min_start_time=2024-01-01T00:00:00.000000Z" \
  --data-urlencode "sort=start_time:desc" --data-urlencode "count=100"
```
TBD: any maximum `min_start_time`/`max_start_time` window size is not confirmed in sources.

### event_invitees — `GET /scheduled_events/{uuid}/invitees`
| Param | Req | Notes |
|---|---|---|
| `uuid` (path) | yes | event uuid |
| `status` | no | `active` / `canceled` |
| `email` | no | |
| `sort` | no | `created_at:asc` or `created_at:desc` |
| `count`, `page_token` | no | |

Fan-out: one paginated series per parent event (N+1 requests). Decision: read the invitees of every parent `scheduled_events` record on each run and keep those whose own `updated_at` is at or after the cursor; upsert by `uri`. The API does not document whether invitee changes (cancel, reschedule, no-show) bump the parent event's `updated_at`, so the parent cursor cannot be trusted and a `created_at` cursor would miss those changes. Skip a parent event that returns **404** (event removed mid-sync) rather than failing. Inject `scheduled_event_id` from the parent.

```bash
curl -H "Authorization: Bearer $T" "https://api.calendly.com/scheduled_events/AAAA-BBBB/invitees?count=100"
```

### event_types — `GET /event_types`
| Param | Req | Notes |
|---|---|---|
| `organization` / `user` | one required | |
| `active` | no | boolean; omit to include inactive types |
| `admin_managed` | no | boolean |
| `user_availability_schedule` | no | URI |
| `sort` | no | e.g. `updated_at:desc` (used by a reference implementation; official docs list sortable fields — TBD exact list) |
| `count`, `page_token` | no | |

Incremental: no server-side filter; client-side filter on `updated_at`. Table is small; a full snapshot read each run is acceptable. Deleted types: TBD — whether `GET /event_types` returns soft-deleted types (`deleted_at`) is unconfirmed; assume not.

### organization_memberships — `GET /organization_memberships`
| Param | Req | Notes |
|---|---|---|
| `organization` | no (org, user or email filters) | |
| `user`, `email`, `role` | no | `role` in owner/admin/user |
| `count`, `page_token` | no | |
A reference implementation also sends `sort=updated_at:desc`; TBD: not shown in official sort docs, omit unless verified.

### Rate limits and errors
- Calendly documents rate limits per token with 429 responses; the retry wait is given by the `X-RateLimit-Reset` header (seconds). Exact quota (commonly cited as 500 requests/minute) — TBD: not verified from fetched sources. Back off on 429 and 5xx.
- 401: bad/expired token. 403: insufficient role (org-wide listing without admin/owner) or plan-gated. 404: parent event gone.

## **Field Type Mapping**
| API type | Spark type |
|---|---|
| string (URIs, ids, enums) | StringType |
| string, ISO-8601 UTC (`2024-01-01T10:00:00.000000Z`) | TimestampType (or keep ISO string for cursor) |
| boolean | BooleanType |
| integer (`position`) | LongType |
| number (`duration`, `amount`, counters) | DoubleType (counters are integral in practice; the reference schema types them number) |
| object | StructType (fields above) |
| array of objects/strings | ArrayType |
| free-form `location.data` | StringType (JSON-serialized) or MapType |

Enumerations: `status` (active/canceled), `role` (owner/admin/user), `canceler_type` (host/invitee). Nested fields may be absent or null — treat all nested fields as nullable.

## Known Quirks
- OAuth vs PAT both use bearer headers; PAT chosen for simplicity.
- `id` and `scheduled_event_id` are connector-derived, not API fields.
- Date filters on events apply to start time, not update time.
- No delete feed anywhere; cancellations are status changes on events/invitees.
- Org-wide queries require admin/owner; otherwise iterate `user` filter (TBD).
- Official Calendly pages could not be fetched directly in this environment (only through a search summary), so parameter details rely on that summary plus a third-party reference manifest.

## Deferred Tables
Not in this batch: groups, teams, group_relationships, event_type_memberships, availability schedules, locations, organization_invitations, webhook_subscriptions, routing_forms and submissions, contacts, outgoing_communications, activity_log_entries, meeting_recaps (plan-gated or fan-out heavy).

## Sources and References
| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|---|---|---|---|---|
| Official docs (via search summary) | https://developer.calendly.com/api-docs/calendly-api/scheduled-events/list-scheduled-events | 2026-12-12 | High (secondhand) | params, pagination, min_start_time semantics |
| Official docs (via search summary) | https://developer.calendly.com/api-docs/calendly-api/scheduled-events/list-event-invitees | 2026-12-12 | High (secondhand) | invitee params |
| Official docs (via search summary) | https://developer.calendly.com/api-docs/calendly-api/event-types/list-event-types | 2026-12-12 | High (secondhand) | event type params |
| Official docs (via search summary) | https://developer.calendly.com/api-docs/calendly-api/organizations/list-organization-memberships | 2026-12-12 | High (secondhand) | membership params |
| Third-party reference manifest | (public connector manifest for Calendly) | 2026-12-12 | Medium-High | endpoints, schemas, pagination, auth, cursors, 404 handling |
