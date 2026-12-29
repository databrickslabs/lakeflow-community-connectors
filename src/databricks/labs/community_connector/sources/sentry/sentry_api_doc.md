# **Sentry API Documentation**

Scope of this document: `projects`, `teams`, `issues`, `releases`, `organization_members` (READ operations only). API version: Sentry Web API `/api/0/` (the only version; stable).

## **Authorization**

- **Preferred method: Bearer auth token** (an Internal Integration token, or a personal/org auth token). OAuth and DSN keys are not used. Alternatives (user auth tokens, OAuth) are noted in Known Quirks.
- Header: `Authorization: Bearer <auth_token>` on every request.
- Connector configuration:
  - `auth_token` (secret, required)
  - `organization` (required): organization slug.
  - `hostname` (optional, default `sentry.io`): for self-hosted Sentry, or regional hosts (e.g. `de.sentry.io`, `us.sentry.io`). Base URL: `https://{hostname}/api/0/`.
  - `projects` (optional list of project slugs): restricts `issues` (and optionally `releases`) to those projects. Empty means all projects accessible to the token.
- Required token scopes per table (token must have at least one of):
  - projects: `org:read` (or `org:write`, `org:admin`)
  - teams: `org:read` (or `org:write`, `org:admin`)
  - issues: `event:read` (or `event:write`, `event:admin`)
  - releases: `project:releases` (or `project:read`, `project:write`, `project:admin`, `org:ci`)
  - organization_members: `member:read` (or `member:write`, `member:admin`)
- Example:

```bash
curl https://sentry.io/api/0/organizations/acme/projects/ \
  -H 'Authorization: Bearer <auth_token>'
```

## **Object List**

The object list is **static** (there is no API to enumerate tables). All tables are children of one organization (the configured `organization` slug):

| Table | Endpoint | Layering |
|-------|----------|----------|
| `projects` | `GET /api/0/organizations/{org}/projects/` | org-level |
| `teams` | `GET /api/0/organizations/{org}/teams/` | org-level |
| `issues` | `GET /api/0/organizations/{org}/issues/` | org-level; optionally filtered by `project` param |
| `releases` | `GET /api/0/organizations/{org}/releases/` | org-level; optionally filtered by `project` param |
| `organization_members` | `GET /api/0/organizations/{org}/members/` | org-level |

Per-object GET endpoints (not needed for ingestion, since list responses are complete): `GET /api/0/projects/{org}/{project}/`, `GET /api/0/teams/{org}/{team}/`, `GET /api/0/organizations/{org}/issues/{issue_id}/`, `GET /api/0/organizations/{org}/releases/{version}/`, `GET /api/0/organizations/{org}/members/{member_id}/`.

Organizations themselves can be listed with `GET /api/0/organizations/` (useful to validate the token / discover the slug), but the organization is a connector option, not a table.

Deferred (out of the requested scope, not researched in depth): `events` (project events, heavy, `full=true` capped at 10 per page), `project_detail`, `issue events`, `deploys`, `environments`, `monitors`.

## **Object Schema**

There is no schema-discovery endpoint; schemas are static and derived from the documented responses (docs.sentry.io examples) and published open-source connector schemas. Nested objects should be kept as structs; fields that Sentry may omit are nullable.

### projects (`GET /organizations/{org}/projects/`)
- `id` string; `slug` string; `name` string; `dateCreated` datetime (ISO-8601 with ms/µs, `Z`); `firstEvent` datetime|null; `platform` string|null; `isBookmarked` bool; `isMember` bool; `hasAccess` bool; `access` array<string>; `features` array<string>; `environments` array<string>; `status` string (`active`...); `color` string; `isPublic` bool; `isInternal` bool; `firstTransactionEvent` bool; `platforms` array<string>
- `team` struct{`id`,`name`,`slug`}; `teams` array<struct{`id`,`name`,`slug`}>
- `latestRelease` struct|null; `latestDeploys` struct|null (omitted when `collapse=latestDeploys`)
- Booleans: `hasSessions`, `hasProfiles`, `hasReplays`, `hasFlags`, `hasMinifiedStackTrace`, `hasMonitors`, `hasFeedbacks`, `hasNewFeedbacks`, `hasUserReports`, `hasInsightsHttp`, `hasInsightsDb`, `hasInsightsAssets`, `hasInsightsAppStart`, `hasInsightsScreenLoad`, `hasInsightsVitals`, `hasInsightsCaches`, `hasInsightsQueues`, `hasInsightsAgentMonitoring`, `hasInsightsMCP`, `hasLogs`, `hasTraceMetrics`, `hasAiConversations`
- `avatar` struct{`avatarType`,`avatarUuid`}
- Note: the exact field set varies by Sentry version/plan (the `has*` flags are added over time); `status`, `color`, `isPublic`, `isInternal`, `avatar` appear in the team-embedded project example and published open-source connector schemas. Decision: the connector declares the fields listed here as nullable and ignores any extra fields Sentry returns.

### teams (`GET /organizations/{org}/teams/`)
- `id` string; `slug` string; `name` string; `dateCreated` datetime; `isMember` bool; `teamRole` string|null; `flags` struct{`idp:provisioned` bool}; `access` array<string>; `hasAccess` bool; `isPending` bool; `memberCount` int; `avatar` struct{`avatarType`,`avatarUuid`,`avatarUrl`}
- `projects` array<project object> — only included when `detailed` is not `"0"` (default includes projects). Embedded project objects carry the project fields above (`id`,`slug`,`name`,`platform`,`dateCreated`,`isBookmarked`,`isMember`,`features`,`firstEvent`,`firstTransactionEvent`,`access`,`hasAccess`, `has*` flags, `isInternal`,`isPublic`,`avatar`,`color`,`status`).
- Recommendation: send `detailed=0` and store `projects` out (smaller payload, avoids duplicating projects). Decision: send `detailed=0`; the `teams` table does not carry the `projects` column (projects are in the `projects` table, which lists `teams`).

### issues (`GET /organizations/{org}/issues/`)
- Identity: `id` string; `shortId` string; `title` string; `culprit` string|null; `permalink` string; `type` string; `issueCategory` string; `issueType` string; `platform` string; `level` string; `logger` string|null
- State: `status` string (`unresolved|resolved|ignored`); `substatus` string|null; `statusDetails` struct; `priority` string|null; `priorityLockedAt` datetime|null; `isPublic` bool; `isBookmarked` bool; `isSubscribed` bool; `hasSeen` bool; `isUnhandled` bool; `shareId` string|null; `subscriptionDetails` struct|null
- Counters/time: `count` string (note: **string**, cast to bigint); `userCount` int; `numComments` int; `firstSeen` datetime; `lastSeen` datetime; `sessionCount` int (only with `expand=sessions`); `filtered` struct|null; `lifetime` struct{`count` string,`userCount` int,`firstSeen`,`lastSeen`}
- Relations: `project` struct{`id`,`name`,`slug`,`platform`}; `assignedTo` struct|null{`type`,`id`,`name`,`email`}; `owners` array<struct{`type`,`owner`,`date_added`}>|null (needs `expand=owners`); `annotations` array; `integrationIssues` array; `sentryAppIssues` array
- Other: `metadata` struct (free-form: `title`,`type`,`value`,`filename`,`function`... varies by issue type; store as JSON string or loose struct); `stats` struct{`24h`|`14d`: array<[epoch_seconds, count]>} (controlled by `groupStatsPeriod`); `latestEventHasAttachments` bool; `matchingEventId` string|null; `matchingEventEnvironment` string|null; `seerAutofixLastTriggered`, `seerExplorerAutofixLastTriggered` datetime|null; `seerFixabilityScore` number|null; `derivedData` struct{`blocker`,`progress`,`status`,`viewCount`,`hasOpenFixPr`,`isAssigned`,`hasRootCause`,`lastCompletedAutofixStep`,`lastProgressedAt`}
- Recommendation: pass `collapse=stats` (and optionally `filtered`,`lifetime`,`base`) to cut payload and avoid volatile time series.

### releases (`GET /organizations/{org}/releases/`)
- `id` int; `version` string; `shortVersion` string; `status` string (`open|archived`); `versionInfo` struct{`package` string|null,`version` struct{`raw`,`major`,`minor`,`patch`,`pre`,`buildCode`,`components`},`description`,`buildHash`}; `ref` string|null; `url` string|null; `dateReleased` datetime|null; `dateCreated` datetime; `data` struct; `newGroups` int; `owner` struct|null; `commitCount` int; `lastCommit` struct|null; `deployCount` int; `lastDeploy` struct|null; `authors` array<struct{`id`,`name`,`username`,`email`,...}>; `projects` array<struct{`id` int,`slug`,`name`,`newGroups` int,`platform`,`platforms` array<string>,`hasHealthData` bool}>; `firstEvent` datetime|null; `lastEvent` datetime|null; `currentProjectMeta` struct; `userAgent` string|null
- `projects[].healthData` is only present with `health=1`; not ingested by default.

### organization_members (`GET /organizations/{org}/members/`)
- `id` string; `email` string; `name` string; `orgRole` string; `role` string (legacy alias present on older versions only; nullable); `pending` bool; `expired` bool; `flags` struct{`idp:provisioned`,`idp:role-restricted`,`sso:linked`,`sso:invalid`,`member-limit:restricted`,`partnership:restricted`} (all bool); `dateCreated` datetime; `inviteStatus` string; `inviterName` string|null; `teams` array<string> and `teamRoles` array<struct> (present in some versions, absent from the docs example; nullable); `user` struct|null (null for pending invites): {`id`,`name`,`username`,`email`,`avatarUrl`,`isActive`,`isSuspended`,`hasPasswordAuth`,`isManaged`,`dateJoined`,`lastLogin`,`has2fa`,`lastActive`,`isSuperuser`,`isStaff`,`experiments` struct,`emails` array<struct{`id`,`email`,`is_verified`}>,`avatar` struct{`avatarType`,`avatarUuid`},`canReset2fa` bool}
- `user` contains sensitive-ish data (emails, 2FA flag); no secrets.

Example request/response (members):

```bash
curl https://sentry.io/api/0/organizations/acme/members/ -H 'Authorization: Bearer <auth_token>'
```
```json
[{"id":"57377908165","email":"rockhopper@antarcticarocks.com","name":"Rockhopper","user":null,"orgRole":"member","pending":true,"expired":false,"flags":{"idp:provisioned":false,"sso:linked":false},"dateCreated":"2021-07-07T21:13:01.120263Z","inviteStatus":"approved","inviterName":"maininviter@antarcticarocks.com"}]
```

## **Get Object Primary Keys**

Static; no API to retrieve them. All objects have a unique `id` assigned by Sentry:

| Table | Primary key |
|-------|-------------|
| projects | `id` (also unique: `slug` within org) |
| teams | `id` (`slug` unique within org) |
| issues | `id` (`shortId` is also unique within org) |
| releases | `id` (`version` is unique within org; note a release spanning projects is one row with `projects` array) |
| organization_members | `id` |

Note types: `id` is a string for projects/teams/issues/members and an **integer** for releases (confirmed by docs example; other open-source connectors use `id` as primary key for releases).

## **Object's ingestion type**

| Table | Type | Rationale |
|-------|------|-----------|
| projects | `snapshot` | No `updated`/`lastModified` field; only `dateCreated`. Edits (rename, platform change) are undetectable incrementally. Small table. Other open-source connectors filter by `dateCreated` (append-style), which misses edits. |
| teams | `snapshot` | Same: only `dateCreated`, memberCount changes unobservable. |
| organization_members | `snapshot` | Only `dateCreated`; role changes, removals, invite acceptance are not observable incrementally. No delete feed. |
| releases | `append` | `start`/`end` filter on **`dateCreated`**; results newest first (`sort=date`). Mutable fields (`dateReleased`, `commitCount`, `deployCount`, `lastDeploy`, `status`) changed after creation are not picked up. Decision: `append` (matches the `dateCreated` data feed of other open-source connectors); users needing fresh mutable fields run a full refresh. |
| issues | `cdc` | Incremental via `query=lastSeen:>{cursor}` and cursor field `lastSeen`. Upserts by `id`. Caveats: status changes (resolve/ignore/assign) done without a new event do not bump `lastSeen`, so are missed until the next event; deletes (issue removal / merges) are not exposed (no `cdc_with_deletes`). |

Cursor fields: issues `lastSeen`; releases `dateCreated`; others none.

## **Read API for Data Retrieval**

### Common behavior
- Method: `GET`; JSON array response (no envelope); records are the top-level array items.
- **Pagination**: cursor-based via the `Link` response header, e.g.
  `Link: <https://sentry.io/api/0/organizations/acme/projects/?&cursor=1420837590:0:1>; rel="previous"; results="false", <https://sentry.io/api/0/organizations/acme/projects/?&cursor=1420837533:0:0>; rel="next"; results="true"`.
  Loop: request, read the `rel="next"` entry; if `results="true"`, repeat with `cursor=<its cursor value>`; stop when `results="false"` (a `next` link is always emitted even when empty). Keep all original query params on each request.
- Page size: `per_page` (projects, teams, releases; default and max 100). For issues the param is `limit` (max 100). `organization_members` documents only `cursor` and `query`: the connector does not send `per_page` there and relies on the server default page size, following the `Link` header.
- Errors: `401` bad token, `403` missing scope, `404` unknown org/project slug (permanent config error, fail fast), `400` invalid params, `429` rate limited.
- **Rate limits**: Sentry limits per caller and endpoint, both requests-per-window and concurrent requests; exceeding returns `429`. Per-endpoint numbers are not published, so the connector makes sequential requests only and, on `429`, waits for the `Retry-After` header value if present, otherwise uses exponential backoff, then retries.

### projects
`GET /api/0/organizations/{org}/projects/`
- Query params: `cursor`, `per_page` (≤100), `query` (filter by name/slug), `collapse` (`latestDeploys`, `unusedFeatures`).
- Full snapshot each run (page through all). Optional: `collapse=latestDeploys` to reduce payload.

```bash
curl 'https://sentry.io/api/0/organizations/acme/projects/?per_page=100' -H 'Authorization: Bearer <auth_token>'
```

### teams
`GET /api/0/organizations/{org}/teams/`
- Query params: `cursor`, `per_page` (≤100), `query`, `detailed` (`"0"` to omit `projects`).

### organization_members
`GET /api/0/organizations/{org}/members/`
- Query params: `cursor`, `query` (e.g. `isInvited:true`, `role:admin`; no filter by date). Includes pending invites (`pending: true`, `user: null`).

### issues
`GET /api/0/organizations/{org}/issues/`
- Query params: `project` (repeatable; ids or slugs; `-1` = all accessible), `environment`, `query`, `sort` (`date|freq|new|recommended|trends|user`), `limit` (≤100), `cursor`, `expand` (`inbox`,`integrationIssues`,`latestEventHasAttachments`,`owners`,`sentryAppIssues`,`sessions`), `collapse` (`base`,`filtered`,`lifetime`,`stats`,`unhandled`), `statsPeriod`/`start`/`end` (time window for the query), `groupStatsPeriod` (`14d|24h|auto`), `shortIdLookup`.
- **Gotcha**: the org endpoint applies a default `is:unresolved` query only when no query is set. The connector always sends an explicit `query` (`lastSeen:>{cursor}`, or an empty `query=` on the first full read), so all statuses are returned.
- **Time window**: the org endpoint's `statsPeriod`/`start`/`end` window applies to event time and can hide old issues. Decision: the connector reads issues from the project-level endpoint `GET /api/0/projects/{org}/{project}/issues/` (the endpoint other open-source connectors uses) with `query=lastSeen:>{cursor}` and no time window, once per project slug. Slugs come from the `projects` option, or if empty from listing `GET /organizations/{org}/projects/`. Params as for the org endpoint (`query`, `sort`, `limit`... `cursor`, `collapse`, `expand`; `project` is not used).
- Sort `sort=date` (last seen desc) with cursor pagination is stable for incremental reads; track max `lastSeen` seen and advance the cursor after a full read (results are newest-first, so do not checkpoint mid-read).
- Lookback: subtract a small overlap (e.g. 1 min) from the stored cursor and dedupe on `id`.

```bash
curl -G 'https://sentry.io/api/0/organizations/acme/issues/' \
  --data-urlencode 'query=lastSeen:>2024-01-01T00:00:00' \
  --data-urlencode 'project=backend' --data-urlencode 'sort=date' \
  --data-urlencode 'limit=100' --data-urlencode 'collapse=stats' \
  -H 'Authorization: Bearer <auth_token>'
```

### releases
`GET /api/0/organizations/{org}/releases/`
- Query params: `project` (repeatable ids/slugs; `-1`), `environment`, `start` + `end` (ISO-8601, must be sent together, filter by creation time), `statsPeriod` (overrides start/end), `query` (case-insensitive version substring), `sort` (`date` default, `build`, `semver`, `adoption`, `sessions`, `users`, `crash_free_*`, `*_24h`), `flatten` (`0|1`; `1` = one row per release and project), `status` (`open|archived`; the connector sends no `status`, so it takes the server default, which the docs do not state; archived releases are out of scope for this connector), `health` (`1`), `adoptionStages` (`1`), `summaryStatsPeriod`, `healthStatsPeriod`, `healthStat`, `per_page` (≤100), `cursor`.
- Incremental: pass `start={cursor}` and `end={now}` (both required together); order `sort=date` (newest first). Cursor = max `dateCreated`. Keep default `flatten=0` so one row per release (PK `id`).
- Do not use session-based sorts (they drop releases and can duplicate).

```bash
curl -G 'https://sentry.io/api/0/organizations/acme/releases/' \
  --data-urlencode 'start=2024-01-01T00:00:00Z' --data-urlencode 'end=2026-12-12T00:00:00Z' \
  --data-urlencode 'per_page=100' -H 'Authorization: Bearer <auth_token>'
```

### Deletes
Sentry's list endpoints do not expose deleted records. Deleted projects/teams/members disappear from snapshots (snapshot tables handle this). Issues and releases have no delete feed.

## **Field Type Mapping**

| Sentry type | Spark type | Notes |
|-------------|-----------|-------|
| id (projects/teams/issues/members) | StringType | numeric strings |
| release `id`, `newGroups`, `commitCount`, `deployCount`, `userCount`, `numComments`, `memberCount` | LongType | |
| issue `count` / `lifetime.count` | StringType in API → cast to LongType | API returns string |
| ISO-8601 datetimes (`dateCreated`, `firstSeen`, `lastSeen`, `dateReleased`, ...) | TimestampType (or StringType) | `Z` suffix, with or without fractional seconds (ms or µs) — parser must accept both |
| booleans (`has*`, `is*`, `pending`, `expired`) | BooleanType | |
| arrays of strings (`features`, `access`, `environments`, `platforms`) | ArrayType(StringType) | |
| nested objects (`team`, `project`, `assignedTo`, `versionInfo`, `flags`, `user`, `avatar`) | StructType | keep nested; do not flatten |
| `metadata`, `statusDetails`, `data`, `stats`, `derivedData` | StructType or JSON StringType | variable shape; `stats` is array<array<number>> |
| `seerFixabilityScore` | DoubleType | |

Special behavior: `assignedTo.type` is `user` or `team`; `owners[].owner` is `user:<id>`/`team:<id>`; `status`/`substatus` enumerations on issues; release `version` is free text (often `package@semver+build`).

## Known Quirks

- Self-hosted Sentry versions differ; fields may be missing. Use `hostname` option; regional SaaS hosts (`us.sentry.io`, `de.sentry.io`) may require use of the regional URL.
- Alternate auth methods: user auth tokens (some endpoints need them) and OAuth; not supported by this connector, internal-integration tokens are preferred.
- `404` on org/project slug → config error, not transient.
- Snapshot tables are small; issues/releases can be large — use `per_page=100`/`limit=100`.
- No credentials were available during research; fields and parameters above come from official docs and a published open-source connector only.

## Sources and References

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|-------------|-----|----------------|------------|-------------------|
| Official Docs | https://docs.sentry.io/api/ | 2026-12-12 | High | API base, structure |
| Official Docs | https://docs.sentry.io/api/auth/ | 2026-12-12 | High | Bearer token auth, internal integration tokens |
| Official Docs | https://docs.sentry.io/api/pagination/ | 2026-12-12 | High | Link header cursor pagination, `results` flag |
| Official Docs | https://docs.sentry.io/api/ratelimits/ | 2026-12-12 | High | Per-endpoint request/concurrency limits, 429 |
| Official Docs | https://docs.sentry.io/api/organizations/list-an-organizations-projects/ | 2026-12-12 | High | projects params, scopes, response fields |
| Official Docs | https://docs.sentry.io/api/teams/list-an-organizations-teams/ | 2026-12-12 | High | teams params (`detailed`), scopes, response |
| Official Docs | https://docs.sentry.io/api/events/list-an-organizations-issues/ | 2026-12-12 | High | issues params (`query`, `limit`, `collapse`, default `is:unresolved`), response fields |
| Official Docs | https://docs.sentry.io/api/releases/list-an-organizations-releases/ | 2026-12-12 | High | releases params (`start`/`end`, `flatten`, `sort`), response fields |
| Official Docs | https://docs.sentry.io/api/organizations/list-an-organizations-members/ | 2026-12-12 | High | members params, scopes, response with `user` object |
| Open-source connector | Published Sentry source connector manifest | 2026-12-12 | Medium-High | Streams, `Link`-header cursor pagination, cursors (`lastSeen` issues via `query=lastSeen:>`, `dateCreated` projects/releases), primary key `id`, 404 handling |

Conflict resolution: Another open-source connector syncs `projects`/`releases` incrementally by `dateCreated` and issues through the project-level endpoint; official docs take priority for parameters. That connector has no `teams` or `organization_members` streams; those are documented from official docs only (confidence: High for endpoints, Medium for exact field sets). No other vendor documentation was consulted.
