# **DigitalOcean API Documentation**

Scope: `droplets`, `volumes`, `domains`, `projects`, `invoices` (read-only, API v2, base URL `https://api.digitalocean.com`).

## **Authorization**
- Preferred method: Personal Access Token (PAT) sent as a Bearer token. (OAuth tokens use the same header; not used by this connector. Alternative noted in Known Quirks.)
- Header: `Authorization: Bearer <token>`. Nothing goes in the query or body.
- A read-only token needs scopes: `droplet:read`, `block_storage:read`, `domain:read`, `project:read`, `billing:read`. Exact scope names for billing/block storage are `TBD:` (search-synthesized, to verify against the scope list in the official docs).
- Example:
```
curl -H "Authorization: Bearer $DIGITALOCEAN_TOKEN" "https://api.digitalocean.com/v2/droplets?page=1&per_page=200"
```
- The connector config holds one parameter: `api_token`. It must be read from config or environment, never hard-coded.

## **Object List**
The list is static (no discovery API):

| Table | List endpoint | Response key |
|---|---|---|
| `droplets` | `GET /v2/droplets` | `droplets` |
| `volumes` | `GET /v2/volumes` | `volumes` |
| `domains` | `GET /v2/domains` | `domains` |
| `projects` | `GET /v2/projects` | `projects` |
| `invoices` | `GET /v2/customers/my/invoices` | `invoices` (plus a separate `invoice_preview` object) |

Get-by-id endpoints: `GET /v2/droplets/{id}`, `GET /v2/volumes/{id}`, `GET /v2/domains/{name}`, `GET /v2/projects/{id}`, `GET /v2/customers/my/invoices/{invoice_uuid}` (returns `invoice_items`; not needed for the list tables).

## **Object Schema**
There is no schema endpoint; schemas are static. Responses are documented below by object.

### droplets
| Field | Type | Notes |
|---|---|---|
| id | integer | |
| name | string | |
| memory | integer | MB |
| vcpus | integer | |
| disk | integer | GB |
| locked | boolean | |
| status | string | new, active, off, archive |
| kernel | object/null | deprecated, may be null |
| created_at | string (ISO 8601) | |
| features | array[string] | |
| backup_ids | array[integer] | |
| snapshot_ids | array[integer] | |
| image | object | id, name, distribution, slug, public, regions, created_at, min_disk_size, type, size_gigabytes, description, tags, status |
| volume_ids | array[string] | volume UUIDs |
| size | object | |
| size_slug | string | |
| networks | object | `v4` and `v6` arrays of {ip_address, netmask/gateway, type} |
| region | object | slug, name, sizes, available, features |
| tags | array[string] | |
| vpc_uuid | string | |

Additional fields may appear (`next_backup_window`, `disk_info`, `subnet_uuid`): `TBD:` full list not verified from the official schema page.

### volumes
id (string UUID), name (string), description (string), size_gigabytes (integer), created_at (string ISO 8601), droplet_ids (array[integer]), tags (array[string]), filesystem_type (string), filesystem_label (string), region (object, same shape as droplet region).

### domains
name (string), ttl (integer, nullable), zone_file (string, nullable). `ip_address` is write-only (create) and is not returned.

### projects
id (string UUID), owner_uuid (string), owner_id (integer), name (string), description (string), purpose (string), environment (string: Development / Staging / Production), is_default (boolean), created_at (string), updated_at (string).

### invoices
List item: invoice_uuid (string), invoice_id (string), invoice_period (string `YYYY-MM`), amount (string, USD decimal). The `invoice_preview` object (current month, not a final invoice) has the same fields plus `updated_at` (string); `updated_at` is only returned on the preview. A `links`/`meta` pagination block is also returned.

## **Get Object Primary Keys**
Static:
- droplets: `id`
- volumes: `id`
- domains: `name`
- projects: `id`
- invoices: `invoice_uuid`

## **Object's ingestion type**
No table has a change feed, an `updated_since` filter, or deletion records. All are `snapshot`:
- droplets, volumes, domains, projects, invoices: `snapshot`.
- Invoices are immutable once issued, so `append` keyed on `invoice_period` is possible, but the list endpoint has no date filter. It must be paged in full each run, so `snapshot` is the safe choice. The `invoice_preview` row changes during the month and should be excluded or handled as an upsert (design decision for the implementer).
- Deletes: a resource missing from a full listing is deleted. Snapshot replacement handles this.

## **Read API for Data Retrieval**
- Method: `GET` for all endpoints.
- Pagination query params: `page` (integer >= 1, default 1), `per_page` (1 to 200, default 20). Use `per_page=200`.
- Response includes `links.pages` (`first`, `prev`, `next`, `last`; the keys are absent when there is only one page) and `meta.total`. Follow `links.pages.next` until it is absent. This is more robust than counting pages.
- Filters: none are used; the connector lists every droplet with only `page` and `per_page`.
- Example:
```
GET /v2/volumes?page=1&per_page=200
{"volumes":[{"id":"506f78a4-e098-11e5-ad9f-000f53306ae1","name":"example","size_gigabytes":10,"droplet_ids":[],"region":{"slug":"nyc1"},"tags":[],"created_at":"2016-03-02T17:00:49Z"}],"links":{},"meta":{"total":1}}
```
- Invoices: `GET /v2/customers/my/invoices` returns `{"invoice_preview":{...},"invoices":[...],"links":{},"meta":{"total":N}}`.
- Rate limits: 5,000 requests/hour and 250 requests/minute per token. Response headers: `ratelimit-limit`, `ratelimit-remaining`, `ratelimit-reset` (epoch seconds). On HTTP 429, wait for `retry-after` (or until `ratelimit-reset`), then retry with exponential backoff. Also retry 5xx.

## **Field Type Mapping**
| API type | Spark/standard type |
|---|---|
| integer (ids, memory, vcpus, disk, size_gigabytes, ttl, owner_id) | LongType |
| string (uuid, name, status, slug) | StringType |
| string ISO 8601 (`created_at`, `updated_at`) | TimestampType |
| boolean | BooleanType |
| array[string] / array[integer] | ArrayType(StringType / LongType) |
| objects (image, size, networks, region, kernel) | StructType, or a JSON string if the shape is unstable |
| invoice `amount` (string decimal) | StringType, or DecimalType cast; keep the string to avoid precision loss |

## Known Quirks
- `invoices`: `amount` is a string; the preview row has no final data and carries `updated_at`; the list endpoint has no pagination filters by date.
- `domains` are keyed by `name`, not a numeric id; `droplet.volume_ids` are UUID strings while `volume.droplet_ids` are integers.
- Alternative auth: OAuth access tokens, same Bearer header.
- Several field lists came from search-synthesized summaries of the official docs, not the raw OpenAPI spec; items marked `TBD:` need confirmation.

## Sources and References
| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|---|---|---|---|---|
| Official Docs | https://docs.digitalocean.com/reference/api/reference/droplets/ | 2026-12-12 | High (via search summary) | Droplet list, pagination, auth |
| Official Docs | https://docs.digitalocean.com/products/droplets/reference/api/droplets/ | 2026-12-12 | High (via search summary) | Droplet fields |
| Official Docs | https://docs.digitalocean.com/reference/api/reference/block-storage/ | 2026-12-12 | High (via search summary) | Volume fields |
| Official Docs | https://docs.digitalocean.com/reference/api/reference/domains/ | 2026-12-12 | High (via search summary) | Domain fields |
| Official Docs | https://docs.digitalocean.com/reference/api/reference/projects/ | 2026-12-12 | High (via search summary) | Project fields |
| Official Docs | https://docs.digitalocean.com/platform/billing/reference/api/ | 2026-12-12 | High (via search summary) | Invoice list and preview |
| Official Docs | https://docs.digitalocean.com/reference/api/reference/public-apis/ | 2026-12-12 | High (via search summary) | Rate limits, links/meta |
| Official SDK | https://github.com/digitalocean/godo/blob/main/droplets.go | 2026-12-12 | Medium (cited by search, not opened) | Droplet JSON field names |

Third-party connector implementations were not consulted: the cross-reference is limited to official docs plus the godo SDK, and the pages were read through a web-search summarizer, not opened directly.
