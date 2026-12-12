# **LaunchDarkly API Documentation**

Scope of this batch: `projects`, `environments`, `flags`, `members`, `audit_log`. All are READ-only endpoints of the LaunchDarkly REST API v2 (OpenAPI `info.version` = 2.0).

## **Authorization**

- **Preferred method: personal or service access token** sent in the `Authorization` header. The token value is sent as-is (no `Bearer ` prefix). Other documented mechanisms (session cookies) are not usable by a connector. SDK keys, mobile keys and client-side IDs **cannot** call the REST API.
- The token needs read access to the resources read. Decision: use a token with the built-in `Reader` role (read-only), which covers projects, environments, flags, members and the audit log; no custom-role setup is required by the connector.
- Connector options: `access_token` (secret), optional `base_url` (default `https://app.launchdarkly.com`; federal: `https://app.launchdarkly.us`; EU: `https://app.eu.launchdarkly.com`).
- Optional header `LD-API-Version: 20240415` pins the API version (default is the version set on the token). Pinning is recommended so response shapes don't change when the token's default changes. Beta resources need `LD-API-Version: beta` (not used here).
- Alternatives (noted only): none for a headless connector.

Example:
```
curl -H "Authorization: $LD_ACCESS_TOKEN" -H "LD-API-Version: 20240415" \
  "https://app.launchdarkly.com/api/v2/projects?limit=20"
```
Errors: JSON `{"code","message","id"}`; 401 invalid token, 403 forbidden, 404 unknown project, 429 rate limited.

## **Object List**

The object list is static. `environments` and `flags` are children of `projects` (they require `projectKey`).

| Table | Endpoint | Parent |
|-------|----------|--------|
| `projects` | `GET /api/v2/projects` | none |
| `environments` | `GET /api/v2/projects/{projectKey}/environments` | one call per project from `projects` |
| `flags` | `GET /api/v2/flags/{projectKey}` | one call per project from `projects` |
| `members` | `GET /api/v2/members` | none (account-wide) |
| `audit_log` | `GET /api/v2/auditlog` | none (account-wide) |

Other resources (such as `metrics`) exist in the API; out of scope for this batch.

Get-by-key endpoints (for reference): `GET /api/v2/projects/{projectKey}`, `GET /api/v2/projects/{projectKey}/environments/{environmentKey}`, `GET /api/v2/flags/{projectKey}/{featureFlagKey}`, `GET /api/v2/members/{id}`, `GET /api/v2/auditlog/{id}`.

## **Object Schema**

There is no schema-discovery endpoint; schemas are static (taken from the official OpenAPI spec `https://app.launchdarkly.com/api/v2/openapi.json`). Nested objects/arrays should be kept as struct/array (or JSON string) columns. `UnixMillis` = int64 epoch milliseconds.

### projects (`Project`)
| Field | Type | Notes |
|---|---|---|
| `_id` | string | project ID |
| `key` | string | project key (used in child paths) |
| `name` | string | |
| `includeInSnippetByDefault` | boolean | |
| `defaultClientSideAvailability` | object `{usingMobileKey: bool, usingEnvironmentId: bool}` | |
| `tags` | array<string> | |
| `defaultReleasePipelineKey` | string | |
| `_access` | object `{denied: array, allowed: array}` | |
| `_links` | object (map of `{href, type}`) | |
| `environments` | object (paginated Environments) | only with `expand=environments`; not requested |

### environments (`Environment`)
| Field | Type | Notes |
|---|---|---|
| `_id` | string | |
| `key` | string | unique within project |
| `name` | string | |
| `apiKey` | string | **SDK key – sensitive**; recommend excluding/redacting |
| `mobileKey` | string | **sensitive**; recommend excluding/redacting |
| `color` | string | |
| `defaultTtl` | integer | minutes |
| `secureMode` | boolean | |
| `defaultTrackEvents` | boolean | |
| `requireComments` | boolean | |
| `confirmChanges` | boolean | |
| `tags` | array<string> | |
| `critical` | boolean | |
| `approvalSettings` | object (`required`, `bypassApprovalsForPendingChanges`, `minNumApprovals`, `canReviewOwnRequest`, `canApplyDeclinedChanges`, `autoApplyApprovedChanges`, `serviceKind`, `serviceConfig`, `requiredApprovalTags[]`, `serviceKindConfigurationId`) | |
| `resourceApprovalSettings` | object (map by resource kind → approval settings) | |
| `_access`, `_links` | object | |
| *(connector-added)* `project_key` | string | from parent; the response has no project key field |

### flags (`FeatureFlag`)
| Field | Type | Notes |
|---|---|---|
| `key` | string | unique within project |
| `name` | string | |
| `kind` | string | `boolean` / `multivariate` |
| `description` | string | |
| `_version` | integer | |
| `creationDate` | int64 (UnixMillis) | |
| `includeInSnippet` | boolean | deprecated |
| `clientSideAvailability` | object `{usingMobileKey, usingEnvironmentId}` | |
| `variations` | array<object `{_id, value (any JSON), valueHash, description, name}`> | `value` is polymorphic: keep as JSON string |
| `temporary` | boolean | |
| `tags` | array<string> | |
| `maintainerId` | string | |
| `_maintainer` | object `{_id, _links, firstName, lastName, role, email}` | |
| `maintainerTeamKey` | string | |
| `_maintainerTeam` | object `{key, name, _links}` | |
| `goalIds` | array<string> | deprecated |
| `experiments` | object `{baselineIdx: int, items: array}` | |
| `customProperties` | object (map) | |
| `archived` | boolean | |
| `archivedDate` | int64 | |
| `deprecated` | boolean | |
| `deprecatedDate` | int64 | |
| `defaults` | object `{onVariation: int, offVariation: int}` | |
| `_purpose` | string | |
| `migrationSettings` | object `{contextKind, stageCount}` | |
| `stale` | object `{readyForCodeRemoval, readyToArchive, cleanupId}` | only with `expand=archiveChecks` |
| `environments` | object (map env key → per-env config) | only when `env=` is passed |
| `_links` | object | |
| *(connector-added)* `project_key` | string | from parent |

### members (`Member`)
| Field | Type | Notes |
|---|---|---|
| `_id` | string | |
| `firstName`, `lastName` | string | |
| `email` | string | PII |
| `role` | string | base role |
| `_pendingInvite` | boolean | |
| `_verified` | boolean | |
| `_pendingEmail` | string | |
| `customRoles` | array<string> | role keys (full objects need `expand=customRoles`; TBD: confirm shape) |
| `mfa` | string | |
| `excludedDashboards` | array<string> | |
| `_lastSeen` | int64 (UnixMillis) | |
| `_lastSeenMetadata` | object `{tokenId}` | |
| `_integrationMetadata` | object `{externalId, externalStatus, externalUrl, lastChecked}` | |
| `teams` | array<object `{key, name, customRoleKeys[], _links}`> | |
| `permissionGrants` | array<object `{actionSet, actions[], resource}`> | |
| `creationDate` | int64 | |
| `oauthProviders` | array | |
| `hasPassword` | boolean | |
| `version` | integer | |
| `roleAttributes` | object (map) | only with `expand=roleAttributes` |
| `mfaEnforced` | boolean | |
| `mfaGracePeriodExpiresAt` | int64 | |
| `mfaGracePeriodPending` | boolean | |
| `_links` | object | |

### audit_log (`AuditLogEntryListingRep`)
| Field | Type | Notes |
|---|---|---|
| `_id` | string | entry ID |
| `_accountId` | string | |
| `date` | int64 (UnixMillis) | event time; cursor |
| `accesses` | array<object `{action, resource}`> | |
| `kind` | string | resource kind |
| `name` | string | |
| `description` | string | |
| `shortDescription` | string | |
| `comment` | string | |
| `relatedFlag` / `relatedExperiment` / `relatedAIConfig` | object `{key}` | |
| `subject` | object `{_links, name, avatarUrl}` | |
| `member` | object `{_links, _id, email, firstName, lastName}` | |
| `token` | object `{_links, _id, name, ending, serviceToken}` | |
| `app` | object `{_links, _id, isScim, name, iconUrl, maintainerName, isAgent}` | |
| `titleVerb` | string | |
| `title` | string | |
| `target` | object `{_links, name, resources[]}` | |
| `parent` | object `{_links, name, resource}` | |
| `_links` | object | |

List responses do not return the full `before`/`after` body of the change; use `GET /api/v2/auditlog/{id}` for detail (TBD: that detail endpoint adds fields `previousVersion`/`currentVersion`/`delta`; not needed for the list table).

Example list response shape: `{"items": [...], "_links": {"self": {"href": "...", "type": "application/json"}, "next": {...}}, "totalCount": 3}`.

## **Get Object Primary Keys**

Static; no API.

| Table | Primary key |
|---|---|
| `projects` | `_id` (`key` is also unique) |
| `environments` | (`project_key`, `_id`) — `_id` is globally unique, but keep `project_key` for joins; `(project_key, key)` equivalent |
| `flags` | (`project_key`, `key`) — flags have no `_id`; `key` is unique only per project |
| `members` | `_id` |
| `audit_log` | `_id` |

Other open-source integrations key `flags` on `key` alone; that is a collision risk across projects, so the connector adds `project_key`.

## **Object's ingestion type**

| Table | Type | Rationale |
|---|---|---|
| `projects` | `snapshot` | no modified timestamp, no change filter, small |
| `environments` | `snapshot` | no modified timestamp |
| `flags` | `snapshot` (recommended) | `_version` and `creationDate` exist but there is no `lastModified` top-level field and no "modified since" filter; `creationDate` filter only finds new flags, not edits. Deletions are hard deletes (archived flags remain, flagged `archived`), so snapshot is the only way to catch edits and deletes. |
| `members` | `snapshot` | `_lastSeen` changes on activity, not config; no modified filter; hard deletes |
| `audit_log` | `append` | immutable events with `date`; filter with `after`/`before` |

No object supports a delete feed. Audit log can be used by a user to infer deletes, but this is out of scope.

## **Read API for Data Retrieval**

Base URL: `https://app.launchdarkly.com/api/v2` (federal `.us`, EU `app.eu.launchdarkly.com`). All reads are `GET`, JSON.

### Common list pagination (projects, environments, flags, members)
- Query params `limit` (default 20) and `offset` (items to skip). TBD: documented maximum for `limit` (other integrations use page size 20; the spec only says "defaults to 20"). Use `limit` explicitly (start with 20, may test higher, e.g. 100).
- Response envelope: `{"items": [...], "totalCount": N, "_links": {"self","first","prev","next","last"}}`. `first`/`prev`/`next`/`last` are absent when that page doesn't exist. Stop when `items` is empty / fewer than `limit` returned / `next` link absent. Decision: always send an explicit `sort` so offset pages are stable: `sort=name` for projects and environments, `sort=creationDate` for flags, `sort=displayName` for members.
- `environments` response has `totalCount` only.

### projects
`GET /projects?limit=20&offset=0`
Optional: `filter` (`query:`, `tags:a+b`, `keys:k1|k2`), `sort` (`name`, `createdOn`), `expand=environments`.

### environments
`GET /projects/{projectKey}/environments?limit=20&offset=0`
Optional: `filter`, `sort`. Iterate over all project keys from `projects`. Decision: a 403 or 404 for a single project is logged and that project skipped; any other error fails the read.

### flags
`GET /flags/{projectKey}?limit=20&offset=0`
Optional params: `env` (adds per-env config to each flag's `environments` map; repeatable/comma separated), `tag`, `filter` (e.g. `query:`, `state:archived|live|deprecated`, `creationDate:{"after":ms}`, `tags:`, `maintainerId:`, etc.), `sort` (e.g. `creationDate`, `name`, `key`; `-` prefix = desc), `expand` (`archiveChecks`, `codeReferences`, `evaluation`, `migrationSettings`), `summary` (set `summary=0` with `env` to include prerequisites/targets/rules), `archived` (deprecated; use `filter=state:archived`).
Important: **by default only unarchived flags are returned**. Decision: the connector reads two passes per project and dedupes on (`project_key`, `key`): the default pass, then a second pass with `filter=state:archived` (the officially documented replacement; the standalone `archived` query parameter is deprecated and is not used). The endpoint can return large payloads; docs recommend `limit`, `env`, `filter`.

### members
`GET /members?limit=20&offset=0`
Optional: `filter` (`query`, `role`, `id`, `email`, `team`, `noteam`, `lastSeen`, `accessCheck`), `sort` (`displayName`, `lastSeen`), `expand` (`customRoles`, `roleAttributes`).

### audit_log
`GET /auditlog`
Query params: `after` (epoch ms, entries after), `before` (epoch ms, entries before), `q` (text), `limit` (1–20, **default 10, max 20**), `spec` (resource specifier), `member` (member ID, repeatable), `token` (token ID, repeatable).
- Order: newest first (TBD: confirm; documented only implicitly by `_links.next`).
- Pagination: the spec lists **no `offset` parameter**. Follow `_links.next.href` (it carries the `before` cursor) until absent / empty `items`. Some integrations instead use `offset`+`limit` with page_size 20; whether `offset` is honored is TBD — verify live. Conflict resolved in favour of the official spec (follow `_links.next`).
- Incremental: the connector advances a window-end cursor; each read queries `after=<cursor - 1 minute>` (ms) to catch late-committed entries and dedupes the overlap on `_id`, carried in the offset. Because `after` is exclusive/inclusive undefined (TBD), exact bounds are re-applied client-side.
- Initial backfill: omit `after` (retention of audit log depends on the plan; TBD).

Example:
```
GET /api/v2/auditlog?limit=20&after=1735689600000
```

### Deletes
No endpoint for deleted records for any of the five tables. Snapshot tables rely on full refresh; audit_log entries of kind `project`/`flag`/`member` with `titleVerb` containing delete could be used but is out of scope.

### Rate limits
- Rate-limited calls return `429`. Limits are enforced per 10-second windows; limits are not published as fixed numbers (they vary by route, account and auth).
- Headers (present only when the limit applies): `X-Ratelimit-Global-Limit`, `X-Ratelimit-Global-Remaining`, `X-Ratelimit-Reset` (epoch ms); `X-Ratelimit-Route-Limit`, `X-Ratelimit-Route-Remaining`, `X-Ratelimit-Reset`; `X-Ratelimit-Auth-Token-Limit`, `X-Ratelimit-Auth-Token-Remaining`, `X-Ratelimit-Auth-Token-Reset`. IP-based limits send `Retry-After` (seconds).
- Strategy: on 429, wait until `Retry-After` or `X-Ratelimit-Reset` (whichever present), else exponential backoff with jitter. Global limit is shared by all tokens in the account.
- Flags across many projects is one request per project per page; keep sequential.

## **Field Type Mapping**

| API type | Spark / standard type |
|---|---|
| string | StringType |
| integer (int32) | LongType (prefer LongType for all integers) |
| int64 `UnixMillis` (`creationDate`, `date`, `_lastSeen`, `archivedDate`, `deprecatedDate`, `lastChecked`, `mfaGracePeriodExpiresAt`) | LongType (epoch ms); optionally also expose as TimestampType in a derived column |
| boolean | BooleanType |
| object with fixed keys | StructType |
| object with dynamic keys (`_links`, `customProperties`, `flags.environments`, `resourceApprovalSettings`, `roleAttributes`) | MapType(String, …) or JSON string |
| array<string> | ArrayType(StringType) |
| variation `value` (any JSON) | StringType holding JSON |

Notes: fields prefixed `_` are metadata but are normal JSON keys (`_id`, `_links`, `_version`). Many fields are optional and absent rather than null. `apiKey`/`mobileKey` in environments are secrets. Flag `kind` is an enum (`boolean`, `multivariate`).

## **Known Quirks**

- Token goes raw in `Authorization` (no `Bearer`).
- `audit_log` limit max is 20; pagination via `_links.next`, not `offset` per the spec.
- Flags list excludes archived flags by default; `summary` defaults true (no rules/targets).
- Flags key is only unique per project; flags have no `_id` at top level.
- Parent/child: environments and flags need one call per project.
- Federal/EU accounts use different base URLs.

## **Research Log**

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|---|---|---|---|---|
| Official OpenAPI spec | https://app.launchdarkly.com/api/v2/openapi.json | 2026-12-12 | High | Endpoints, query params, response schemas, field lists |
| Official docs (API overview) | https://launchdarkly.com/docs/api | 2026-12-12 | High | Auth, versioning, errors, rate-limit headers, regional base URLs |
| Official docs (markdown) | https://launchdarkly.com/docs/api.md | 2026-12-12 | High | Rate limiting, base URIs, versioning header |
| Community open-source connector manifest (reference only) | n/a | 2026-12-12 | Medium | Streams (projects, environments, metrics, members, auditlog, flags), PKs, offset/limit paging, header auth |
| Community open-source connector metadata (reference only) | n/a | 2026-12-12 | Medium | Community-support connector |

Conflicts: some community connectors paginate `auditlog` with `offset`; the official spec has no `offset` there → spec preferred, marked TBD for live verification.

## Deferred Tables

Not in this batch: `metrics`, `segments`, `teams`, `custom_roles`, `access_tokens`, `webhooks`, `experiments`, etc.; they follow similar patterns and can be added later.
