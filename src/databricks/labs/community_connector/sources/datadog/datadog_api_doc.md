# **Datadog API Documentation**

Scope of this batch: `monitors`, `dashboards`, `incidents`, `service_level_objectives`, `users`, `synthetics_tests`. All are READ (GET list) endpoints. Field lists below come from the official Datadog OpenAPI specs (v1 and v2), cross-checked against a third-party open-source Datadog connector manifest.

## **Authorization**
- Preferred (and only documented) method: **API key + Application key** pair, sent as headers on every request.
  - `DD-API-KEY: <api_key>`
  - `DD-APPLICATION-KEY: <application_key>`
- Alternatives (not used): OAuth2 / scoped authorization (`AuthZ` security scheme in the spec). Note in Known Quirks; the connector stores keys only.
- The application key must belong to a user/service account holding the read permissions listed per table (`monitors_read`, `dashboards_read`, `incident_read`, `slos_read`, `user_access_read`, `synthetics_read`). Missing permission yields 403.
- Base URL depends on the Datadog **site** (a connector config parameter): `https://api.{site}/api/`. Sites: `datadoghq.com`, `us3.datadoghq.com`, `us5.datadoghq.com`, `datadoghq.eu`, `ap1.datadoghq.com`, `ap2.datadoghq.com`, `uk1.datadoghq.com`, `ddog-gov.com`, `us2.ddog-gov.com`. (List taken from a third-party connector spec enum; not independently verified against the Datadog sites page.)

Example:
```
curl -G "https://api.datadoghq.com/api/v1/monitor" \
  -H "DD-API-KEY: ${DD_API_KEY}" -H "DD-APPLICATION-KEY: ${DD_APP_KEY}" \
  -d page=0 -d page_size=100
```

## **Object List**
Static list (no discovery endpoint for these tables):

| Table | Endpoint | API version |
|---|---|---|
| `monitors` | `GET /api/v1/monitor` | v1 |
| `dashboards` | `GET /api/v1/dashboard` | v1 |
| `incidents` | `GET /api/v2/incidents` | v2 (marked *unstable* in spec) |
| `service_level_objectives` | `GET /api/v1/slo` | v1 |
| `users` | `GET /api/v2/users` | v2 |
| `synthetics_tests` | `GET /api/v1/synthetics/tests` | v1 |

All objects are top-level (none nested under another object). Other connectors additionally support `audit_logs`, `downtimes`, `incident_teams`, `logs`, `metrics`; these are out of scope for this batch.

## **Object Schema**
Schemas are static (no schema endpoint); the OpenAPI spec is the reference. Full field lists:

### monitors (`GET /api/v1/monitor`, response: bare JSON array)
Top-level: `id` (int64), `name`, `type` (enum: composite, event alert, log alert, metric alert, process alert, query alert, rum alert, service check, synthetics alert, trace-analytics alert, slo alert, event-v2 alert, audit alert, ci-pipelines alert, ci-tests alert, error-tracking alert, database-monitoring alert, network-performance alert, cost alert, data-quality alert, …), `query`, `message`, `tags` (array<string>), `priority` (int64, nullable), `created` (date-time), `modified` (date-time), `deleted` (date-time, nullable), `multi` (bool), `overall_state` (Alert, Ignored, No Data, OK, Skipped, Unknown, Warn), `draft_status` (draft/published), `restricted_roles` (array<string>, nullable), `creator` {`email`, `handle`, `name`}, `matching_downtimes` [{`id`, `scope`[], `start`, `end`}], `assets` [{`category`, `name`, `resource_key`, `resource_type`, `url`}], `state` {`groups`: object}, `options` (object, see below).
`options` fields: `aggregation` {group_by, metric, type}, `device_ids`[], `enable_logs_sample`, `enable_samples`, `escalation_message`, `evaluation_delay`, `group_retention_duration`, `groupby_simple_monitor`, `include_tags`, `locked`, `min_failure_duration`, `min_location_failed`, `new_group_delay`, `new_host_delay`, `no_data_timeframe`, `notification_preset_name`, `notify_audit`, `notify_by`[], `notify_no_data`, `on_missing_data`, `renotify_interval`, `renotify_occurrences`, `renotify_statuses`[], `require_full_window`, `scheduling_options` {custom_schedule, evaluation_window}, `silenced` (object), `synthetics_check_id`, `threshold_windows` {recovery_window, trigger_window}, `thresholds` {critical, critical_recovery, ok, unknown, warning, warning_recovery, critical_query, critical_recovery_query}, `timeout_h`, `variables`[]. Recommend storing `options`, `state`, `creator`, `matching_downtimes`, `assets` as nested structs/JSON.

### dashboards (`GET /api/v1/dashboard`, response: `{"dashboards": [...]}`)
`id` (string), `title`, `description` (nullable), `author_handle`, `created_at` (date-time), `modified_at` (date-time), `url`, `is_read_only` (bool), `layout_type` (ordered/free). The list endpoint returns summaries only (no widgets); widgets require `GET /api/v1/dashboard/{id}` (one call per dashboard, not documented as part of this table). A synthetic boolean `deleted` per `filter[deleted]` partition.

### incidents (`GET /api/v2/incidents`, response: `{"data": [...], "included": [...], "meta": {"pagination": {...}}}`)
`id` (string), `type` ("incidents"), `attributes`: `public_id` (int64), `title`, `state` (nullable string), `severity` (UNKNOWN, SEV-0…SEV-5), `visibility`, `created`, `declared`, `detected`, `modified`, `resolved`, `archived` (date-times, several nullable), `customer_impacted` (bool), `customer_impact_scope`, `customer_impact_start`, `customer_impact_end`, `customer_impact_duration` (int64), `time_to_detect`, `time_to_internal_response`, `time_to_repair`, `time_to_resolve` (int64), `case_id` (int64), `declared_by` {name, image_48_px}, `declared_by_uuid`, `non_datadog_creator` {name, image_48_px}, `notification_handles` [{display_name, handle}], `incident_type_uuid`, `is_test` (bool), `fields` (object map of field name → {type, value}).
`relationships`: `attachments`, `commander_user`, `created_by_user`, `declared_by_user`, `impacts`, `incident_type`, `integrations`, `last_modified_by_user`, `responders`, `user_defined_fields` (each `{data: ...}` of id/type references). `included` holds side-loaded related objects when `include` is requested (not needed for the base table).

### service_level_objectives (`GET /api/v1/slo`, response: `{"data": [...], "errors": [], "metadata": {...}}`)
`id` (string), `name`, `description` (nullable), `type` (metric/monitor/time_slice), `tags`[], `groups`[], `monitor_ids`[] (int), `monitor_tags`[], `query` {numerator, denominator} (metric type), `sli_specification` (object, time_slice type), `thresholds` [{timeframe 7d/30d/90d/custom, target, target_display, warning, warning_display}], `timeframe`, `target_threshold` (double), `warning_threshold` (double), `created_at` (int64, epoch seconds), `modified_at` (int64, epoch seconds), `creator` {email, handle, name}. A synthetic boolean `deleted`.

### users (`GET /api/v2/users`, response: `{"data": [...], "included": [...], "meta": {"page": {"total_count", "total_filtered_count"}}}`)
`id` (string), `type` ("users"), `attributes`: `uuid`, `email`, `handle`, `name` (nullable), `title` (nullable), `icon`, `status` (Active/Pending/Disabled), `disabled` (bool), `verified` (bool), `service_account` (bool), `mfa_enabled` (bool), `created_at` (date-time), `modified_at` (date-time), `last_login_time` (date-time, nullable). `relationships`: `org`, `other_orgs`, `other_users`, `roles` (each `{data: ...}` of id/type references).

### synthetics_tests (`GET /api/v1/synthetics/tests`, response: `{"tests": [...]}`)
`public_id` (string), `name`, `type` (api, browser, mobile, network), `subtype` (http, ssl, tcp, dns, multi, icmp, udp, websocket, grpc), `status` (live/paused), `message`, `tags`[], `locations`[], `monitor_id` (int64), `creator` {email, handle, name}, `config` (object: `assertions`[], `configVariables`[], `variables`[], `request` {url, method, host, port, headers, body, bodyType, timeout, query, basicAuth, certificate, proxy, dnsServer, callType, service, message, …}, plus steps for multi/browser variants), `options` (object: `tick_every`, `min_failure_duration`, `min_location_failed`, `retry` {count, interval}, `follow_redirects`, `allow_insecure`, `accept_self_signed`, `device_ids`[], `monitor_name`, `monitor_options` {escalation_message, notification_preset_name, renotify_interval, renotify_occurrences}, `monitor_priority`, `restricted_roles`[], `scheduling` {timeframes[], timezone}, `ci` {executionRule}, `rumSettings`, and other flags). The full `config`/`options` property list is large and varies by test subtype; store `config` and `options` as JSON strings/maps (TBD: confirm exact variant-specific keys against a live account).

## **Get Object Primary Keys**
Static:
| Table | Primary key |
|---|---|
| monitors | `id` |
| dashboards | `id` |
| incidents | `id` (also `attributes.public_id`) |
| service_level_objectives | `id` |
| users | `id` |
| synthetics_tests | `public_id` (some third-party connectors declare no PK for this stream; `public_id` is the documented unique identifier) |

If the connector emits soft-deleted rows for dashboards/SLOs (see below), `id` remains unique because a deleted object is only in the deleted listing.

## **Object's ingestion type**
No list endpoint accepts a "modified since" filter, so no table supports a server-side incremental read. Each has a modified timestamp that can be used for client-side filtering only.

| Table | Ingestion type | Rationale |
|---|---|---|
| monitors | `snapshot` | No modified-since filter; `modified` available but whole list must be fetched. Deleted monitors disappear (no tombstones in list). |
| dashboards | `snapshot` | Same. Deleted dashboards can be fetched separately (`filter[deleted]=true`) but only as a separate snapshot. |
| incidents | `snapshot` | No filter by modified; `modified` usable client-side. |
| service_level_objectives | `snapshot` | `is_deleted=true` lists deleted SLOs separately. |
| users | `snapshot` | `modified_at` exists but sort only; no since-filter. Disabled users remain with `status=Disabled`. |
| synthetics_tests | `snapshot` | No modification timestamp in the list payload. |

Possible optimisation (not recommended in the first version): sort-based early termination is not available for monitors/dashboards/SLOs/incidents (no sort param documented). Use `snapshot`.

## **Read API for Data Retrieval**

| Table | Pagination style | Params | Page size | Records path |
|---|---|---|---|---|
| monitors | page number (0-based) | `page`, `page_size` (max 1000, default 100 when `page` set). Without `page` all monitors returned in one response. Alternative `id_offset` | up to 1000 | root array |
| dashboards | offset | `start` (offset), `count` (default 100) | 100 | `dashboards` |
| incidents | offset | `page[offset]`, `page[size]` (default 10, max 100) | 100 | `data` |
| service_level_objectives | offset | `offset`, `limit` (default 1000) | 1000 | `data` |
| users | page number (0-based) | `page[number]`, `page[size]` (default 10, max 100) | 100 | `data` |
| synthetics_tests | page number (0-based) | `page_number`, `page_size` (default 100) | 100 | `tests` |

Stop condition: stop when a page returns fewer records than the page size (or zero). For users, `meta.page.total_filtered_count` is also available; for incidents `meta.pagination.next_offset`/`size`.

Optional filters (all read-only, usable as table options):
- monitors: `name`, `tags`, `monitor_tags`, `group_states`, `with_downtimes`.
- dashboards: `filter[shared]`, `filter[deleted]` (incompatible with `filter[shared]`).
- slo: `ids`, `query`, `tags_query`, `metrics_query`, `is_deleted` (default false).
- users: `filter`, `filter[status]` (Active, Pending, Disabled), `sort`, `sort_dir`.
- incidents: `include` (e.g. `users`, `attachments`).

Deleted records: dashboards (`filter[deleted]=true`) and SLOs (`is_deleted=true`) can be listed separately, tagged with a synthetic `deleted` boolean (common third-party approach). Monitors have a `deleted` field in schema, but the list does not return deleted monitors. Others: no deletion visibility.

Example requests/responses:
```
GET https://api.datadoghq.com/api/v1/dashboard?start=0&count=100
{"dashboards":[{"id":"abc-def-ghi","title":"My Dash","description":null,"author_handle":"a@b.com","created_at":"2023-01-01T00:00:00.000000+00:00","modified_at":"2023-02-01T00:00:00.000000+00:00","url":"/dashboard/abc-def-ghi/my-dash","is_read_only":false,"layout_type":"ordered"}]}

GET https://api.datadoghq.com/api/v2/users?page[size]=100&page[number]=0
{"data":[{"id":"uuid","type":"users","attributes":{"email":"a@b.com","handle":"a@b.com","name":"A","status":"Active","disabled":false,"verified":true,"service_account":false,"created_at":"...","modified_at":"..."},"relationships":{"roles":{"data":[{"id":"...","type":"roles"}]}}}],"meta":{"page":{"total_count":1,"total_filtered_count":1}}}
```

Rate limits: endpoint-specific; communicated in headers `X-RateLimit-Limit`, `X-RateLimit-Period` (seconds, calendar aligned), `X-RateLimit-Remaining`, `X-RateLimit-Reset` (seconds until reset), `X-RateLimit-Name`. Exceeding returns **429**; wait `X-RateLimit-Reset`/`Period` before retrying. Numeric defaults per endpoint: TBD (not published in a single table; default limits can be raised by Datadog support). A third-party connector retries up to 5 times, waiting on `X-RateLimit-Reset` header.

## **Field Type Mapping**
| API type | Spark/standard type |
|---|---|
| string | StringType |
| integer int64 | LongType |
| integer int32 | IntegerType |
| number double | DoubleType |
| boolean | BooleanType |
| string date-time (ISO 8601) | TimestampType (monitors, dashboards, incidents, users) |
| integer epoch seconds (`created_at`/`modified_at` of SLOs) | LongType (or convert to TimestampType) |
| array<string> / array<int> | ArrayType |
| object with fixed keys (`creator`, `attributes`) | StructType |
| free-form/variant objects (`monitors.options`, `monitors.state`, `synthetics.config`, `synthetics.options`, `incidents.attributes.fields`, `slo.sli_specification`) | MapType(string) or JSON StringType; do not infer struct |

Notes: many fields are nullable; timestamps for dashboards use microsecond precision with `+00:00` offset; v2 resources wrap fields under `attributes` and relations under `relationships` (flatten or keep nested).

## Known Quirks
- `incidents` endpoint is flagged unstable in the OpenAPI spec (`x-unstable`); behaviour may change; requires the account to have Incident Management enabled (else 403/404).
- `synthetics_tests`: a third-party connector maps 404 to "Synthetic Monitoring not active for this account"; treat as empty/config error.
- Monitors with no `page` param return everything in one (possibly huge) response; use `page`/`page_size` explicitly.
- Pagination styles differ per endpoint (0-based page number vs offset); users `page[number]` and synthetics `page_number` start at 0.
- Single auth method chosen (API key + app key); OAuth/AuthZ alternatives exist.
- Dashboard list returns summaries only (widgets omitted).

## Deferred Tables
`audit_logs`, `downtimes`, `incident_teams`, `logs`, `metrics` (supported by other connectors; cursor-based/time-windowed APIs with different patterns, outside the requested scope).

## **Sources and References**
## Research Log

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|---|---|---|---|---|
| Official OpenAPI (v1) | https://raw.githubusercontent.com/DataDog/datadog-api-client-python/master/.generator/schemas/v1/openapi.yaml | 2026-12-12 | High | Monitor, dashboard, SLO, synthetics params, schemas, permissions, pagination metadata |
| Official OpenAPI (v2) | https://raw.githubusercontent.com/DataDog/datadog-api-client-python/master/.generator/schemas/v2/openapi.yaml | 2026-12-12 | High | Incidents, users params/schemas, `x-unstable` on incidents |
| Official Docs | https://docs.datadoghq.com/api/latest/rate-limits/ | 2026-12-12 | High | Rate-limit headers, 429 behaviour |
| Official Docs | https://docs.datadoghq.com/api/latest/monitors/ | 2026-12-12 | High | Monitors list endpoint (reachable; schema taken from the OpenAPI) |
| Third-party connector manifest | open-source Datadog connector manifest | 2026-12-12 | Medium-High | Auth headers, base URL/site list, per-stream paths, paginators, PKs, deleted partitions, synthetics 404 handling |

Conflicts: none material. A third-party connector treats synthetic_tests with no primary key; `public_id` chosen from the official schema (read-only unique id). Datadog sites doc was not parsed (gzip response); site list taken from a third-party connector spec.
