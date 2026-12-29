# **Brevo API Documentation**

Scope: `contacts`, `lists`, `email_campaigns`, `senders`, `email_events` (READ only). Base URL: `https://api.brevo.com/v3`.

## **Authorization**
- Preferred (only) method: **API key** sent in the `api-key` request header. (Alternative: OAuth 2.0 client_credentials bearer token via `Authorization: Bearer ...`; not used. Noted in Known Quirks.)
- Connector config: `api_key` (secret). Optional `start_date` (ISO 8601 UTC) for initial incremental sync.
- Keys are created at https://app.brevo.com/settings/keys/api.

```bash
curl -H "api-key: $BREVO_API_KEY" -H "accept: application/json" "https://api.brevo.com/v3/senders"
```
Errors: 401 invalid key, 400 invalid parameter, 429 rate limited.

## **Object List**
Static list (no discovery endpoint). Connector table name -> endpoint:

| Table | Endpoint | Response array key |
|---|---|---|
| `contacts` | `GET /contacts` | `contacts` |
| `lists` | `GET /contacts/lists` | `lists` |
| `email_campaigns` | `GET /emailCampaigns` | `campaigns` |
| `senders` | `GET /senders` | `senders` |
| `email_events` | `GET /smtp/statistics/events` | `events` |

Not layered under another object. (Another implementation additionally reads contacts per list via `/contacts/lists/{listId}/contacts`; not needed because `contacts.listIds` carries membership.)

## **Object Schema**
No schema API; schemas are static (from the official response docs and a reference manifest).

### contacts
| Field | Type | Notes |
|---|---|---|
| id | long | primary key |
| email | string | nullable (SMS-only contacts) |
| emailBlacklisted | boolean | |
| smsBlacklisted | boolean | |
| whatsappBlacklisted | boolean | |
| createdAt | string (UTC datetime) | |
| modifiedAt | string (UTC datetime) | cursor |
| listIds | array<long> | |
| listUnsubscribed | array<long> | nullable |
| consentGroups | array | nullable (reference manifest) |
| attributes | object | account-specific custom attributes (keys uppercase, e.g. FIRST_NAME, LAST_NAME, SMS). Dynamic per account; store as map<string,string> / JSON string. Attribute definitions available from `GET /contacts/attributes` (not in scope). |

### lists
| Field | Type | Notes |
|---|---|---|
| id | long | primary key |
| name | string | |
| folderId | long | |
| totalSubscribers | long | being deprecated by Brevo (will return 0) |
| totalBlacklisted | long | being deprecated by Brevo (will return 0) |
| uniqueSubscribers | long | |

### email_campaigns
Top-level fields (official docs list 43 properties incl. nested; below from reference schema, cross-checked with doc example):
`id` (long, PK), `name`, `subject`, `subjectA`, `subjectB`, `type` (`classic`|`trigger`), `status` (`draft, sent, archive, queued, suspended, in_process, in_review, cancelling, cancelled`), `createdAt`, `modifiedAt`, `scheduledAt`, `sentDate` (strings, UTC datetime), `htmlContent`, `header`, `footer`, `previewText`, `replyTo`, `toField`, `tag`, `shareLink`, `testSent` (bool), `abTesting` (bool), `mirrorActive` (bool), `inlineImageActivation` (bool), `sendAtBestTime` (bool), `splitRule` (long), `winnerCriteria` (string), `winnerDelay` (long), `utmCampaignValue`, `utmMedium`, `utmSource` (strings),
`sender` {`id` long, `name`, `email`}, `recipients` {`lists` array<long>, `exclusionLists` array<long>, `segments` array<long>, `excludedSegments` array<long>}, `emailExpirationDate` {`duration` long, `unit` string},
`statistics` {`globalStats` object, `campaignStats` array<object>, `linksStats` object (url->count), `statsByDomain` object (domain->stats), `mirrorClick` long, `remaining` long}.
globalStats/campaignStats fields: appleMppOpens, clickers, complaints, delivered, hardBounces, softBounces, opensRate, sent, trackableViews, trackableViewsRate, uniqueClicks, uniqueViews, unsubscriptions, viewed, estimatedViews, deferred, listId (campaignStats only).
TBD: remaining ~10 fields of the official 43 (e.g. SMS/Apple-MPP extras) not visible in the rendered docs; confirm against a live response.

### senders
`id` (long, PK), `name` (string), `email` (string), `active` (boolean), `ips` (array<{`ip` string, `domain` string, `weight` long}>; empty on non-dedicated-IP accounts).

### email_events
`date` (UTC datetime string), `email`, `event` (enum below), `messageId`, `from`, `ip`, `link`, `reason`, `subject`, `tag` (strings), `templateId` (long).
`event` values: `bounces, hardBounces, softBounces, delivered, spam, requests, opened, clicks, invalid, deferred, blocked, unsubscribed, error, loadedByProxy`.
Only `date, email, event, messageId` are guaranteed; others are conditional (`ip`/`link` for opened/clicks, `reason` for bounces).

Example (events):
```json
{"events":[{"date":"2017-03-12T12:30:00Z","email":"john.smith@example.com","event":"deferred","messageId":"<201798300811.5787683@example.domain.com>","from":"john@example.com","reason":"Error connection timeout","tag":"OrderConfirmation","templateId":4}]}
```

## **Get Object Primary Keys**
Static; no API.
- contacts, lists, email_campaigns, senders: `id`.
- email_events: no id in the API. Decision: composite primary key `(messageId, event, date, email, link)`. `link` is only present for `requests`/`opened`/`clicks`; the connector normalizes a missing `link` to an empty string so the key is never null. Including `link` keeps several clicks on different links of one message at the same second distinct.

## **Object's ingestion type**
| Table | Type | Rationale |
|---|---|---|
| contacts | `cdc` | `modifiedSince` server-side filter, cursor `modifiedAt`. No delete feed (deleted contacts vanish; not detectable incrementally) so not `cdc_with_deletes`. |
| lists | `snapshot` | No timestamps or filter. Small. |
| email_campaigns | `cdc` | Records carry `modifiedAt` but the API has NO modified-since filter (only `startDate/endDate` on sent date). Connector must page through all (sort=asc) and filter client-side on `modifiedAt` (a common approach). Full snapshot is an acceptable fallback. |
| senders | `snapshot` | No timestamps; small list. |
| email_events | `append` | Immutable events; filter by `startDate`/`endDate` (day granularity), cursor `date`. |

## **Read API for Data Retrieval**
All GET, JSON. Pagination is offset/limit; stop when a page returns fewer than `limit` items (the `count` field is the total, not the page size).

### contacts — `GET /contacts`
- `limit` 1-1000 (default 50), `offset` (default 0), `sort` asc|desc (default desc by creation), `modifiedSince` / `createdSince` (UTC `YYYY-MM-DDTHH:mm:ss.SSSZ`), `ids` (max 20), `listIds` or `segmentId` (not both), `filter` (e.g. `equals(FIRSTNAME,"x")`).
- Incremental: `modifiedSince=<cursor>&sort=asc&limit=1000`. Note `sort` orders by creation, not modification, so track max `modifiedAt` seen and commit it only after the full run. Use a small lookback (e.g. re-read from cursor minus a few seconds) since `modifiedSince` is exclusive/strict-ish (TBD: verify boundary live).
- Offset pagination on very large accounts: offset deep paging may be slow/limited (TBD: verify cap).

```
GET /v3/contacts?limit=1000&offset=0&sort=asc&modifiedSince=2024-01-01T00:00:00.000Z
```

### lists — `GET /contacts/lists`
- `limit` 0-50 (default 10; use 50), `offset`, `sort`. Response `{"count": n, "lists": [...]}`.

### email_campaigns — `GET /emailCampaigns`
- `limit` 1-100 (default 50), `offset`, `sort` asc|desc, `type` (classic|trigger), `status` (suspended, archive, sent, queued, draft, inProcess, inReview, cancelling, cancelled), `startDate`+`endDate` (both required together; UTC datetime; only with status unset or `sent`; range ≤ 2 years; not in future), `statistics` (globalStats|linksStats|statsByDomain; only last 6 months of events), `excludeHtmlContent` (bool), `excludePdfAttachment` (bool).
- Note status filter uses `inProcess`/`inReview` while response uses `in_process`/`in_review`.
- Without the `statistics` param, the response includes statistics for the campaign (per reference schema). Use `excludeHtmlContent=true` to shrink payloads if htmlContent is not needed (config option TBD).
```
GET /v3/emailCampaigns?limit=100&offset=0&sort=asc
```

### senders — `GET /senders`
- Optional `ip` (dedicated-IP accounts only), `domain`. No pagination: single response `{"senders":[...]}`.

### email_events — `GET /smtp/statistics/events`
- `limit` 0-5000 (default 2500), `offset`, `startDate`/`endDate` (`YYYY-MM-DD`, both required together, start ≤ end), or `days` (≤90; incompatible with dates; defaults to 30 when nothing is passed), `email`, `event` (enum above), `tags`, `messageId`, `templateId`, `sort` asc|desc.
- **Window max 90 days**; Brevo retains event data for a limited time (TBD: retention). Incremental: windows of ≤30 days (a reference implementation uses 30-day steps, formatted `%Y-%m-%d`) from cursor date to today, paging with offset inside each window, `sort=asc`. Re-read the cursor's day (granularity is 1 day) and dedupe on the composite key.
```
GET /v3/smtp/statistics/events?startDate=2024-01-01&endDate=2024-01-30&limit=5000&offset=0&sort=asc
```

### Deletes
No delete feeds for any of these tables.

### Rate limits (official, general tier)
- `GET /smtp/statistics/events`: **5 requests/minute**, 2 RPS. Throttle ≥12 s between calls; at limit 5000 this is the binding constraint.
- All `/smtp/{…}` endpoints: 300 requests/hour (general tier) — applies to events; keep calls ≤ 300/h.
- All `/contacts/{…}` endpoints: 36,000/hour, 10 RPS (contacts, lists).
- Other endpoints (`/emailCampaigns`, `/senders`): TBD, not listed in the general table; treat conservatively.
- On 429 honor header `x-sib-ratelimit-reset` (seconds until reset), then exponential backoff. Headers also: `x-sib-ratelimit-limit`, `x-sib-ratelimit-remaining`.

## **Field Type Mapping**
| Brevo | Spark |
|---|---|
| long / integer | LongType |
| string | StringType |
| boolean | BooleanType |
| number (float, e.g. `opensRate`) | DoubleType |
| UTC date-time string (`2017-05-01T17:05:03Z`; contacts may include millis `.fffZ`) | TimestampType (parse) or keep StringType |
| array<long> | ArrayType(LongType) |
| objects (`sender`, `recipients`, `statistics`, `emailExpirationDate`) | StructType (statsByDomain/linksStats are dynamic-key maps -> MapType) |
| contact `attributes` | MapType(String, String) (values may be string/number/bool/date) |

Notes: fields may be absent/null; keep nullable. Cursor datetime formats seen: `%Y-%m-%dT%H:%M:%S.%f%z` and `%Y-%m-%dT%H:%M:%S%z`.

## Known Quirks
- Alternate auth: OAuth client_credentials bearer; not used.
- `lists` totals deprecated -> may be 0.
- `sort` is by creation date, not modification.
- Events API: 90-day window cap, 5 RPM.
- A reference implementation's `transactional_email_events` stream is the equivalent of `email_events`; its schema omits `ip`-style conditionals differently — official docs took priority.

## Sources and References

| Source | URL | Accessed (UTC) | Confidence | Confirmed |
|---|---|---|---|---|
| Official docs | https://developers.brevo.com/reference/getcontacts-1 | 2026-12-12 | High | contacts params, response |
| Official docs | https://developers.brevo.com/reference/getlists-1 | 2026-12-12 | High | lists params, deprecation |
| Official docs | https://developers.brevo.com/reference/getemailcampaigns-1 | 2026-12-12 | High | campaign params/schema |
| Official docs | https://developers.brevo.com/reference/get-senders.md | 2026-12-12 | High | senders schema |
| Official docs | https://developers.brevo.com/reference/getemaileventreport-1 (and get-email-event-report.md) | 2026-12-12 | High | events params, enum, 90-day cap |
| Official docs | https://developers.brevo.com/docs/api-limits | 2026-12-12 | High | rate limits |
| Reference connector manifest | (public connector manifest for Brevo) | 2026-12-12 | Medium-High | api-key header, pagination, cursors, schemas, 30-day event step |

Conflicts: official docs preferred over the reference implementation (e.g. page sizes: it uses 50 for lists, 100 campaigns, 5000 events; consistent with documented maxima).
