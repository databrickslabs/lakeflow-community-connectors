# **ClickUp API Documentation**

Base URL: `https://api.clickup.com/api/v2`. Scope of this batch: `teams`, `spaces`, `folders`, `lists`, `tasks`, `time_entries` (read only).

## **Authorization**
- Preferred method: **Personal API Token** (`pk_...`), generated in ClickUp under Settings > Apps. OAuth 2.0 also exists (alternative; see Known Quirks).
- The token goes in the `Authorization` header, with no `Bearer` prefix. Query parameters and body are not used for auth.
- Connector option: `api_token`.

```bash
curl -H "Authorization: pk_XXXX" "https://api.clickup.com/api/v2/team"
```

OAuth note: OAuth access tokens are sent the same way (`Authorization: <access_token>`). The connector does not run user-facing OAuth flows. TBD: whether OAuth tokens expire or have refresh tokens; confirm on the official OAuth page.

## **Object List**
The object list is static. The objects form a hierarchy, and each level is listed through its parent:

| Table | Endpoint | Parent |
|---|---|---|
| teams (Workspaces) | `GET /team` | none |
| spaces | `GET /team/{team_id}/space` | team |
| folders | `GET /space/{space_id}/folder` | space |
| lists | `GET /folder/{folder_id}/list` (lists in folders) and `GET /space/{space_id}/list` (folderless lists) | folder or space |
| tasks | `GET /list/{list_id}/task` (also `GET /team/{team_id}/task`, the filtered workspace-wide endpoint) | list or team |
| time_entries | `GET /team/{team_id}/time_entries` | team |

Note: the API calls a Workspace a "team". All `team_id` values come from `GET /team`.

## **Object Schema**
There is no schema-discovery endpoint, so the schemas are static. The fields below come from the official docs as summarized by web search plus prior knowledge. Fields marked TBD were not confirmed against a live response. The connector must tolerate extra fields.

**teams** (`GET /team` returns `{"teams": [...]}`)
- `id` (string), `name` (string), `color` (string), `avatar` (string, nullable)
- `members` (array of `{user: {id (int), username, email, color, profilePicture, initials, role (int), custom_role (nullable), last_active, date_joined, date_invited}}`)

**spaces** (`{"spaces": [...]}`)
- `id` (string), `name`, `color`, `private` (bool), `avatar` (nullable), `admin_can_manage` (bool, nullable), `archived` (bool)
- `statuses` (array of `{id, status, type, orderindex, color}`)
- `multiple_assignees` (bool)
- `features` (object of feature toggles such as `due_dates`, `sprints`, `time_tracking`, `tags`, `time_estimates`, `checklists`, `custom_fields`, `remap_dependencies`, `dependency_warning`, `portfolios`; keep as a nested struct or JSON string; TBD exact list)

**folders** (`{"folders": [...]}`)
- `id`, `name`, `orderindex` (int), `override_statuses` (bool), `hidden` (bool), `space` (`{id, name, access}`), `task_count` (string), `archived` (bool), `statuses` (array), `lists` (array of embedded list objects), `permission_level`

**lists** (`{"lists": [...]}`)
- `id`, `name`, `orderindex` (int), `content` (string, nullable), `status` (object `{status, color, hide_label}`, nullable), `priority` (object, nullable), `assignee` (nullable), `task_count` (int, nullable), `due_date` (ms string, nullable), `start_date` (ms string, nullable)
- `folder` (`{id, name, hidden, access}`), `space` (`{id, name, access}`), `archived` (bool), `override_statuses` (bool, nullable), `permission_level`
- The connector adds `space_id` and `folder_id` from the parent request. For folderless lists (read via `/space/{space_id}/list`), the connector sets `folder_id` to null and does not rely on the response's `folder` object.

**tasks** (`{"tasks": [...], "last_page": bool}`)
- `id` (string), `custom_id` (nullable), `custom_item_id` (int, nullable), `name`, `text_content`, `description`, `markdown_description` (nullable)
- `status` (`{id, status, color, orderindex, type}`)
- `orderindex`, `date_created`, `date_updated`, `date_closed` (nullable), `date_done` (nullable) (epoch-millisecond strings)
- `archived` (bool), `creator` (user object), `assignees` (array of users), `group_assignees`, `watchers`
- `checklists`, `tags` (array of `{name, tag_fg, tag_bg, creator}`), `parent` (nullable task id), `top_level_parent` (TBD)
- `priority` (`{id, priority, color, orderindex}`, nullable), `due_date`, `start_date` (ms strings, nullable)
- `points` (number, nullable), `time_estimate` (ms, nullable), `time_spent` (ms, TBD when present)
- `custom_fields` (array of `{id, name, type, type_config, date_created, hide_from_guests, value, required}`; only fields that apply to the task are included)
- `dependencies`, `linked_tasks`, `locations`, `team_id` (string), `url`, `sharing`, `permission_level`
- `list` (`{id, name, access}`), `folder` (`{id, name, hidden, access}`), `space` (`{id}`), `attachments` (when present)
- `subtasks` is only returned when `subtasks=true` is requested.

**time_entries** (`{"data": [...]}`)
- `id` (string), `task` (object `{id, name, status{status,color,type,orderindex}, custom_type}`, or a string/null for entries not tied to a task; TBD)
- `wid` (workspace id), `user` (`{id, username, email, color, initials, profilePicture}`), `billable` (bool)
- `start` (ms string), `end` (ms string), `duration` (ms string; a negative value means the timer is running)
- `description`, `tags` (array of `{name, tag_fg, tag_bg, creator}`), `source`, `at` (ms string, last modified), `task_location` (`{list_id, folder_id, space_id, ...}`), `task_url`
- Optional extra fields: `approval_history`, `approval_details` (via `include_*` parameters)

## **Get Object Primary Keys**
There is no primary-key API. The keys are static:
- `teams`: `id`
- `spaces`: `id`
- `folders`: `id`
- `lists`: `id`
- `tasks`: `id`
- `time_entries`: `id`

## **Object's ingestion type**
| Table | Ingestion type | Cursor | Reason |
|---|---|---|---|
| teams | `snapshot` | none | Tiny set and no filters. |
| spaces | `snapshot` | none | No change filter. |
| folders | `snapshot` | none | No change filter. |
| lists | `snapshot` | none | No change filter. |
| tasks | `cdc` | `date_updated` | The `date_updated_gt` filter supports incremental reads. Deletes are not exposed. |
| time_entries | `cdc` | `at` (TBD) | Filtering is by `start_date`/`end_date`, which is the entry's start time, not its modification time. See Known Quirks. |

Deletes: no API returns deleted tasks or time entries. Rows removed in ClickUp stay in the target table unless a full refresh is run. Hence tasks use `cdc`, not `cdc_with_deletes`.

## **Read API for Data Retrieval**

### Hierarchy traversal
1. `GET /team` gives the Workspaces.
2. For each team, `GET /team/{team_id}/space?archived=false`.
3. For each space, `GET /space/{space_id}/folder?archived=false`, then `GET /space/{space_id}/list?archived=false` (folderless lists).
4. For each folder, `GET /folder/{folder_id}/list?archived=false`.
5. Run each list through `GET /list/{list_id}/task`.

To include archived items, make a second pass with `archived=true`. TBD: whether `archived` exists on `/list/{id}/task`.

### Tasks: `GET /list/{list_id}/task`
Parameters:
- `page` (int, 0-based; at most 100 tasks per page). Keep requesting until `last_page` is true or fewer than 100 tasks come back.
- `date_updated_gt` (ms epoch): the incremental cursor. `date_updated_lt` also exists.
- `include_closed` (bool, default false). The connector must set it to `true`, or closed tasks are never ingested.
- `subtasks` (bool, default false). The connector should set it to `true`.
- `order_by` (`id`, `created`, `updated`, `due_date`), `reverse` (bool).
- `statuses[]`, `assignees[]`, `tags[]`, `due_date_gt`/`due_date_lt`, `date_created_gt`/`date_created_lt`, `date_done_gt`/`date_done_lt`, `custom_fields`, `include_timl`.

```bash
curl -H "Authorization: pk_XXXX" \
 "https://api.clickup.com/api/v2/list/901234/task?page=0&include_closed=true&subtasks=true&order_by=updated&date_updated_gt=1700000000000"
```

Alternative: `GET /team/{team_id}/task` accepts similar filters (`space_ids[]`, `project_ids[]` for folders, `list_ids[]`). The connector uses the per-list endpoint above, which is the one documented in detail here, and does not depend on the workspace-wide endpoint.

Incremental strategy: store the maximum `date_updated` seen. Start the next run with `date_updated_gt = cursor - lookback` (suggest 5 minutes) and deduplicate on `id`. Do not advance the cursor until all pages are read.

### Time entries: `GET /team/{team_id}/time_entries`
Parameters: `start_date`, `end_date` (ms epoch), `assignee` (comma-separated user ids; only a Workspace Owner or Admin may list other users), `include_task_tags`, `include_location_names`, `include_approval_history`, `include_approval_details`, `space_id`, `folder_id`, `list_id`, `task_id`, `custom_task_ids`, `team_id`, `is_billable`.
- With no dates, the default is the last 30 days and only the authenticated user's entries. The connector should always pass `start_date` and `end_date`, and pass `assignee` with all member ids from `/team` to cover everyone.
- No pagination is documented (TBD). Split large ranges into windows (for example 30 days) so a response stays small. TBD: documented maximum range.
- A negative `duration` means a running timer, so `end` is not final.

### Rate limits
Per token, by Workspace plan: 100 requests per minute for Free Forever, Unlimited and Business. Higher plans get more (TBD exact numbers). A 429 response carries `X-RateLimit-Limit`, `X-RateLimit-Remaining` and `X-RateLimit-Reset` headers. The connector should wait until the reset time and retry with backoff.

## **Field Type Mapping**
| ClickUp type | Spark type |
|---|---|
| id strings (task, list, space, folder, team ids) | StringType |
| user `id` (integer) | LongType |
| timestamps (`date_created`, `date_updated`, `date_closed`, `date_done`, `due_date`, `start_date`, time entry `start`/`end`/`at`), sent as epoch-ms strings | LongType |
| `duration`, `time_estimate`, `time_spent` (ms) | LongType |
| bool | BooleanType |
| `points` | DoubleType |
| `orderindex` | tasks send a string; spaces/lists send an integer (TBD), so handle both |
| nested objects (`status`, `priority`, `creator`, `list`, `folder`, `space`, `task_location`) | StructType |
| arrays (`assignees`, `tags`, `watchers`, `checklists`, `custom_fields`) | ArrayType of StructType |
| `custom_fields[].value` and `type_config` (type varies by field) | StringType holding JSON |

Behaviors: ClickUp returns most numbers as strings, so cast them. Custom field values vary by type.

## **Known Quirks**
- A ClickUp "team" is a "Workspace" in the UI.
- OAuth is an alternative to the personal token.
- A workspace-wide `/team/{id}/task` endpoint exists, but the connector reads tasks per list.
- Time entries are filtered by start time, not modification time. Entries edited after the cursor window can be missed, so use a trailing re-read window (suggest 30 days). TBD.
- No deletion feed exists.
- Tasks can live in several lists (`include_timl`). Deduplicate on `id`.

## **Deferred Tables**
Not in this batch: goals, tags, custom fields, task comments, checklists, members/guests, views, docs, webhooks, user groups, custom task types, time entry tags and history.

## **Sources and References**

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|---|---|---|---|---|
| Official Docs (via web search summary, not fetched directly) | https://developer.clickup.com/reference/gettasks | 2026-12-12 | High | `page`, `date_updated_gt`, `include_closed`, `subtasks`, `order_by`, 100 tasks per page |
| Official Docs (via web search summary) | https://developer.clickup.com/reference/gettimeentrieswithinadaterange | 2026-12-12 | High | time entries parameters, default window, negative duration |
| Official Docs (via web search summary) | https://developer.clickup.com/docs/rate-limits | 2026-12-12 | High | 100 requests per minute, 429 headers |
| Official Docs (via web search summary) | https://developer.clickup.com/reference/getfolderlesslists , https://developer.clickup.com/reference/getlists , https://developer.clickup.com/reference/getspaces | 2026-12-12 | High | `archived` parameter and the list/space/folder endpoints |
| Official OpenAPI (referenced, not read in full) | https://developer.clickup.com/openapi/clickup-api-v2-reference.json | 2026-12-12 | High | `archived` boolean on lists; full field lists still need checking |
| Community docs | https://github.com/mulhamna/clickup-commands/blob/main/docs/CLICKUP-API.md | 2026-12-12 | Low | task field names |
| Prior knowledge | n/a | n/a | Low | `/team`, `/team/{id}/space`, `/space/{id}/folder`, `/folder/{id}/list`, `/space/{id}/list` paths and the teams/spaces/folders field lists; needs verification |

Gaps: research used a web-search tool and did not fetch the vendor pages directly. No other published ClickUp integration was consulted. Everything marked TBD must be verified against the OpenAPI JSON or live responses.
