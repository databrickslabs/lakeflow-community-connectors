# Lakeflow Microsoft Purview Community Connector

This documentation describes how to configure and use the **Microsoft Purview** Lakeflow community connector to ingest governed business metadata from the [Microsoft Purview Unified Catalog](https://learn.microsoft.com/en-us/purview/unified-catalog) Data Governance REST API into Databricks Unity Catalog Delta tables.

The connector performs a **read-only** extract of governance domains (business domains), data products, and business glossary terms — the curated business-metadata layer of Purview's Unified Catalog. It is designed so that downstream jobs can join these tables to hydrate governed metadata onto Unity Catalog objects. The hydration step itself is out of scope for the connector.

> **Public preview API.** This connector targets the Purview Unified Catalog Data Governance data-plane API at `api-version=2026-03-20-preview`, which is in **public preview**. Field names, endpoint shapes, and the `api-version` string can change before general availability. See [Limitations](#limitations).

> **Purview Data Governance is being retired.** In November 2026, Microsoft [announced](https://techcommunity.microsoft.com/blog/microsoft-security-blog/a-next-step-in-the-evolution-of-the-microsoft-data-governance-strategy/4572227) that support for Purview Data Governance ends **Nov 12, 2027**. This connector reads that API, so if you want to keep your domains, glossary terms, and data products in Unity Catalog, land them well before then; the preview API may change or degrade earlier.

> **Not affiliated with Microsoft.** This is a community-maintained Lakeflow connector. It is **not** affiliated with, approved, endorsed, or sponsored by Microsoft. "Microsoft Purview", "Microsoft Entra", and "Azure" are trademarks of the Microsoft group of companies, used here solely to identify the source system the connector reads from.

## Prerequisites

- **A Microsoft Purview account with the Unified Catalog enabled**, reachable at the shared data-plane endpoint `https://api.purview-service.microsoft.com`.
- **An Azure Entra (AAD) service principal (client credentials / m2m)**:
  - Register an application in Azure Entra ID; this issues an Application (client) ID and lets you create a client secret. This is a **one-time admin action** per tenant.
  - The service principal must be assigned a Purview Unified Catalog **data-plane role** — for read-only extraction, a reader role such as **Data Catalog Reader** at the governance-domain level (or a Data Reader equivalent). Role assignment is done in the Purview governance portal, not in Azure RBAC.
- **Network access**: The environment running the connector must be able to reach `https://api.purview-service.microsoft.com` and (for the UC-side token exchange) `https://login.microsoftonline.com`.
- **Lakeflow / Databricks environment**: A workspace where you can register a Lakeflow community connector and run ingestion pipelines.

## Setup

### Required Connection Parameters

Provide the following **connection-level** options when configuring the connector. These correspond to the options read by the connector in `microsoft_purview.py`.

| Name | Type | Required | Description | Example |
|------|------|----------|-------------|---------|
| `tenant_id` | string | yes | Azure Entra (AAD) tenant ID (GUID). Used to build the token endpoint (server-side, by the UC connection) and to stamp each row for multi-tenant disambiguation. The connector also accepts `account` in place of `tenant_id`. | `72f988bf-...` |
| `endpoint` | string | no | Unified Catalog data-plane base URL. Defaults to the shared endpoint `https://api.purview-service.microsoft.com`. Override only for sovereign / non-public clouds. | `https://api.purview-service.microsoft.com` |
| `page_size` | int | no | `top` page size for the skip/top-paginated endpoints (`data_products`, `terms`). Clamped to `1`–`1000`. Defaults to `100`. A table can also set it in its `table_options`, because the pipeline passes a table's options to the connector; `page_size` is in the allowlist in `connector_spec.yaml`. | `100` |
| `include_data_quality` | string | no | `"true"` (any case) enables the `dq_*` tables, which read the Purview Data Quality API (public preview). Any other value, `1` and `yes` included, leaves them off. Connection option only. Off by default: the `dq_*` tables are then not listed, and reading one fails with an error naming this option. | `true` |

Every emitted row carries a non-null `purview_tenant_id` column so tables from multiple Purview tenants can be disambiguated downstream.

### Authentication

Purview data-plane APIs use **Azure Entra ID (formerly Azure AD) OAuth 2.0 client-credentials (machine-to-machine)**. The connector follows the same model as the Azure DevOps `service_principal` method: the Unity Catalog COMMUNITY connection runs the token exchange and refresh **server-side** and injects a fresh bearer token into the connector at query time. The connector simply sends `Authorization: Bearer {access_token}` on every request — it never holds the `client_secret` and never runs the OAuth flow itself.

The connector accepts the token under one of two options; supply **one**:

| Option | Parameters | How it works |
|--------|-----------|--------------|
| `access_token` | `access_token` (secret) | Entra OAuth 2.0 client-credentials bearer token, minted and injected by the UC COMMUNITY connection. This is the recommended production path. |
| `token` | `token` (secret) | A personal / API token fallback, used identically (`Authorization: Bearer {token}`). Intended for ad-hoc or personal-token use. |

If neither `access_token` nor `token` is present the connector raises a `ValueError`.

Under the hood, the UC connection exchanges the registered `client_id` / `client_secret` for a short-lived token at the Entra token endpoint:

```
POST https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token
Content-Type: application/x-www-form-urlencoded

grant_type=client_credentials&client_id={client_id}&client_secret={client_secret}&scope=https://purview.azure.net/.default
```

The Entra token lifetime is approximately **24 hours** (`expires_in` ~86399s) — much longer than Collibra's ~1 hour — so large first-loads are unlikely to hit a mid-run token expiry. The token is **not** stored by the connector.

### Create a Unity Catalog Connection

Create a Unity Catalog COMMUNITY connection for this connector and provide:

- `tenant_id`: your Entra tenant ID.
- The Entra `client_id` / `client_secret` for the m2m connection (UC mints and injects `access_token` from these), **or** a `token` for ad-hoc use.

The connection can be created through the Lakeflow Community Connector UI ("Add data" flow) or via the standard Unity Catalog API / `community-connector` CLI tool.

## Supported Objects

The Microsoft Purview connector exposes **6 tables**. The three data quality tables are opt-in, because the Data Quality API is in preview: they are listed only when the connection sets `include_data_quality` to `true`.

- `business_domains` — governance domains: the top-level organizational structure of the Unified Catalog (functional units, lines of business, data domains, etc.).
- `data_products` — curated, published collections of data assets with owners, business use, terms of use, documentation, and endorsement status.
- `terms` — business glossary terms with definitions, acronyms, owners, and hierarchy.
- `dq_assets` — the data assets of each data product, and the domain's data quality assets outside any data product, with their fully qualified name (`fqn`) when known. A product's asset can have no rules or results.
- `dq_rules` — the data quality rules on each asset: type, status and settings.
- `dq_rule_results` — the latest data quality run of each asset, one row per rule: total, passed, failed, empty and miscast rows, and the scores.

### Object summary, primary keys, and ingestion mode

The connector defines the ingestion mode, primary key, and incremental cursor for each table:

| Table | Description | Ingestion Type | Primary Key | Incremental Cursor |
|-------|-------------|----------------|-------------|--------------------|
| `business_domains` | Governance domain taxonomy | `snapshot` | `id` | n/a |
| `data_products` | Published data products | `cdc` | `id` | `systemData.lastModifiedAt` (ISO-8601) |
| `terms` | Business glossary terms | `cdc` | `id` | `systemData.lastModifiedAt` (ISO-8601) |
| `dq_assets` | Data product assets and standalone DQ assets | `snapshot` | `businessDomainId`, `dataProductId`, `assetId` | n/a |
| `dq_rules` | Data quality rules | `snapshot` | `businessDomainId`, `dataProductId`, `assetId`, `id` | n/a |
| `dq_rule_results` | Latest run, per rule | `snapshot` | `businessDomainId`, `dataProductId`, `assetId`, `id` | n/a |

The `business_domains`, `data_products` and `terms` keys are server-assigned UUIDs stored as strings. The `dq_*` keys are the API's IDs, stored as strings, and `dataProductId` is all zeros for an asset outside any data product. The two `cdc` tables share the same incremental cursor field, `systemData.lastModifiedAt` (a nested, ISO-8601 UTC date-time string, compared as a parsed timestamp). `business_domains` is fetched as a full snapshot each run because the domain taxonomy changes infrequently.

### How the metadata assembles across tables

- **Data products belong to a domain**: `data_products.domain` is the GUID of a `business_domains.id`. Join to group products by governance domain.
- **Terms belong to a domain and form a hierarchy**: `terms.domain` → `business_domains.id`; `terms.parentId` → another `terms.id` (parent term). `terms.isLeaf` indicates a leaf term.
- **Data quality hangs off domains and data products**: the `dq_*` tables join on `(businessDomainId, dataProductId, assetId)`; `dataProductId` is all zeros for an asset outside any data product. See [Data quality](#data-quality).
- **Contacts are Entra user object IDs**: `contacts.owner[].id` / `contacts.expert[].id` / `contacts.databaseAdmin[].id` are Azure Entra (AAD) user object IDs (UUIDs), not emails. Resolve them to display names via the Microsoft Graph API (`/v1.0/users/{id}`) downstream — this is left to the hydration layer.

### Required and optional table options

All tables work with no options. Optional table-specific options narrow the extract:

| Table | Required Options | Optional Options | Notes |
|-------|------------------|------------------|-------|
| `business_domains` | None | `write_only` | `write_only=true` maps to the endpoint's `writeOnly` filter (domains the principal can write). |
| `data_products` | None | `domain_id`, `order_by` | `domain_id` scopes to a single governance domain (server-side `domainId` filter). It takes one ID: a comma fails the read, with an error that points to `root_domain_ids` on the `dq_*` tables. `order_by` accepts `name`, `status` or `assetCount`, with `asc` or `desc`; any other value fails the read with Purview's 400. |
| `terms` | None | `domain_id`, `parent_id`, `keyword`, `order_by` | `domain_id` / `parent_id` scope to a domain or parent term; `keyword` is a server-side search filter. `domain_id` takes one ID: a comma fails the read, with an error that points to `root_domain_ids` on the `dq_*` tables. `order_by` accepts only `name`, with `asc` or `desc`; any other value fails the read with Purview's 400. |
| `dq_assets`, `dq_rules`, `dq_rule_results` | None | `root_domain_ids` | `root_domain_ids` takes one domain ID or several, comma-separated (`<id1>,<id2>`). Each is read with every subdomain below it, in the order given, and each domain once. An unknown ID fails the read. `domain_id` fails the read on these tables, before any request, with an error naming `root_domain_ids`: on `data_products` and `terms` it means one exact domain, and here a domain and its subdomains. |

To use any of these table options, include them in the connection's `externalOptionsAllowList` so they are passed through. The allowlist declared in `connector_spec.yaml` covers: `domain_id, parent_id, keyword, order_by, write_only, page_size, root_domain_ids`. `page_size` is a connection option that a table can also set (see [Required Connection Parameters](#required-connection-parameters)). (`max_records_per_batch` is intentionally **not** in the allowlist — the cdc tables don't honor it; see the incremental-sync notes below.)

### Schema highlights

All schemas preserve the nested JSON structure from the Purview API rather than flattening it. Nested objects (`systemData`, `contacts`, `thumbnail`, `additionalProperties`) are kept as structs, and repeated objects (`contacts.owner`, `termsOfUse`, `documentation`, `domains`, `managedAttributes`, `resources`) are kept as arrays of structs.

- **`systemData`** (`business_domains`, `data_products`, `terms`; not the `dq_*` tables): `{createdAt, createdBy, lastModifiedAt, lastModifiedBy, expiredAt, expiredBy, provisioningState}`. The `*At` fields are ISO-8601 UTC date-time strings; the `*By` fields are Entra user object IDs. `lastModifiedAt` is the incremental cursor for the `cdc` tables.
- **`contacts`** (`data_products`, `terms`): `{owner[], expert[], databaseAdmin[]}`, each an array of `{id, description}`. `id` is an Entra user object ID.
- **`business_domains`**: identity (`id`, `name`, `description`), hierarchy (`parentId`), lifecycle (`status`, `type`), plus `isRestricted`, `thumbnail`, `domains[]` (platform-domain mappings to physical collections), and `managedAttributes[]`.
- **`data_products`**: identity (`id`, `name`, `domain`, `type`), business context (`description`, `businessUse`, `audience[]`, `updateFrequency`), governance (`status`, `endorsed`, `sensitivityLabel`, `dataQualityScore`, `activeSubscriberCount`), `contacts`, `termsOfUse[]`, `documentation[]`, `managedAttributes[]`, and `additionalProperties.assetCount`.
- **`terms`**: identity (`id`, `name`, `description`, `domain`), hierarchy (`parentId`, `isLeaf`), lifecycle (`status`), plus `acronyms[]`, `contacts`, `resources[]`, and `managedAttributes[]`.
- **`dq_rules`**: `id`, `name`, `description`, `type` (API names such as `NotNull`, `Unique`, `Duplicate`, `Regex`, `ReferenceCheck`, `CustomSQL`), `status`, and `typeProperties` kept whole as a JSON string. Its common keys are also columns: `column`, `columns[]` (column names), `condition` and `pattern`. Other `typeProperties` keys, such as a `ReferenceCheck`'s reference asset, stay in the JSON. The settings the portal stores beside `typeProperties` are columns too, as JSON strings: `filters` (which rows the rule checks) and `threshold`: the `lower` and `upper` bounds that decide pass or fail, a boolean `status`, and an `alert` object with its own `status`, `condition` and `receivers`. `rule_json` is the whole rule as the API returned it, so any other field, such as `isClonedRule` or `dimension`, is still available. Each JSON column is null when the API leaves the field out or sends `null`, and holds the field's JSON text otherwise, `{}` included.
- **`dq_rule_results`**: `id`, `name`, `totalRows`, `passedRows`, `failedRows`, `emptyRows`, `miscastRows`, the rule's `score`, the asset's `assetScore`, and `jobId`, the scan run that produced them. Scores are between 0 and 1; `-1` means never run. The table holds the latest run only: to keep history, store it downstream with SCD type 2 or snapshot CDC, using `jobId` to tell runs apart.

## Data Type Mapping

Purview JSON fields are mapped to Spark types as follows:

| Purview field type | Example fields | Connector Spark type | Notes |
|--------------------|----------------|----------------------|-------|
| UUID (string) | `id` of `business_domains`, `data_products` and `terms`; `domain`, `parentId`, contact `id`, `systemData.*By` | `StringType` | Never cast UUIDs to binary/long. |
| ISO-8601 date-time (string) | `systemData.createdAt`, `systemData.lastModifiedAt`, `systemData.expiredAt` | `StringType` | UTC ISO-8601 with 100-ns precision (e.g. `2026-09-22T20:32:33.4438881Z`). The incremental cursor parses it before comparing. |
| string / enum | `name`, `description`, `status`, `type`, `updateFrequency` | `StringType` | |
| boolean | `endorsed`, `isRestricted`, `isLeaf`, `managedAttributes[].isRequired` | `BooleanType` | |
| int64 | `additionalProperties.assetCount`, `activeSubscriberCount` | `LongType` | `LongType` (not `IntegerType`) to avoid overflow. |
| double | `dataQualityScore` | `DoubleType` | |
| nested object | `systemData`, `contacts`, `thumbnail`, `additionalProperties` | `StructType` | Kept as a struct, not flattened, and not a map. |
| array of objects | `contacts.owner`, `termsOfUse`, `documentation`, `domains`, `managedAttributes`, `resources` | `ArrayType(StructType(...))` | |
| array of strings | `audience`, `acronyms` | `ArrayType(StringType)` | |

## How to Run

### Step 1: Reference the connector in your workspace

Use the Lakeflow Community Connector UI to copy or reference the Microsoft Purview connector source in your workspace.

### Step 2: Configure your pipeline

In your `ingest.py` (or equivalent), point at the Unity Catalog connection and list the tables to ingest:

```python
from databricks.labs.community_connector.pipeline import ingest
from databricks.labs.community_connector import register

spark.conf.set(
    "spark.databricks.unityCatalog.connectionDfOptionInjection.enabled", "true"
)
register(spark, "microsoft_purview")

pipeline_spec = {
    "connection_name": "my_purview_connection",
    "objects": [
        {"table": {"source_table": "business_domains"}},
        {"table": {"source_table": "data_products"}},
        {"table": {"source_table": "terms"}},
    ],
}

ingest(spark, pipeline_spec)
```

To scope a table, pass table options (and make sure each option is in the connection's `externalOptionsAllowList`). Where they go depends on how the pipeline was created.

**Managed ingestion pipelines** (created from the "Add data" UI or `community-connector create_pipeline`): put source options under `connector_options.community_connector_options.options`. `table_configuration` only carries ingestion controls (`scd_type`, `primary_keys`, `sequence_by`) there. For example, to fetch only the data products in one governance domain:

```yaml
connection_name: my_purview_connection
objects:
  - table:
      source_table: data_products
      connector_options:
        community_connector_options:
          options:
            domain_id: b3b4cc6e-6a91-4d34-8af3-90e2f93d6c7a
```

**`ingest.py` pipelines** (as in the snippet above): put source options in `table_configuration`:

```python
pipeline_spec = {
    "connection_name": "my_purview_connection",
    "objects": [
        {
            "table": {
                "source_table": "data_products",
                "table_configuration": {"domain_id": "b3b4cc6e-6a91-4d34-8af3-90e2f93d6c7a"},
            }
        },
    ],
}
```

### Step 3: Run the pipeline

The first run does a full backfill across all tables (the CDC tables fetch all historical records, since they have no checkpoint to resume from). Subsequent runs ingest only records with `systemData.lastModifiedAt` greater than each table's saved watermark. `business_domains` is re-snapshotted in full each run.

## Incremental sync behavior

Because the Purview Unified Catalog list endpoints have **no server-side modified-since filter** (they accept only `skip` / `top` / `orderBy` / `$skipToken`), the connector implements incremental sync client-side:

- The `data_products` and `terms` readers page through the full collection and apply the saved cursor as a strict `> since` filter (so the boundary record is not re-emitted on resume).
- At startup the connector records an upper-bound timestamp (`_init_ts`) and skips any record modified after it. This caps a single `Trigger.AvailableNow` microbatch so it terminates; records modified after startup are picked up on the next trigger with a fresh bound.
- When no new records are emitted, the offset is returned unchanged so the framework sees `end_offset == start_offset` and converges. (A read that only drops a tracked cursor-less row returns a smaller `uncursored_rows` once, then converges.)
- A non-empty batch always advances the offset. If no record in a read has a parseable `lastModifiedAt` (a Purview timestamp format change), the read fails with an error naming the table and an example value; please report it if you see it. A few records without a parseable `lastModifiedAt` beside normal ones are emitted, with a warning, and tracked in the offset (`uncursored_rows`, by content fingerprint): later reads skip them while they're unchanged and emit an edited one again.

Records don't arrive in cursor order, and Purview can't sort them by it: live on 2026-12-17, `orderBy=systemData/lastModifiedAt` (and `lastModifiedAt`) answered 400 `Invalid sorter field` on both endpoints, which sort only by `name`, `status` and `assetCount` (data products) or `name` (terms). So the connector drains the full collection per run rather than truncating by count, and `max_records_per_batch` can't be honored as a server-side cap. CDC upsert on the primary key (`id`) tolerates the re-reads. See [Limitations](#limitations).

## Data quality

The `dq_*` tables read the Purview Data Quality API (`api-version=2026-01-12-preview`) per business domain, its subdomains included, through two paths:

- **Data products.** The domain's data products, each product's data assets (`GET /datagovernance/catalog/dataProducts/{p}/relationships?entityType=DATAASSET`), then `GET /datagovernance/quality/business-domains/{d}/data-products/{p}/data-assets/{a}/rules` and `.../snapshots` with the catalog data asset ID. Rules made in the Purview portal are stored here. `dq_assets` takes each asset's `fqn` from `GET /datagovernance/catalog/dataAssets/{a}`. If that call returns 404, because the data product is still linked to a data asset deleted from the catalog, the row is kept with a null `fqn`.
- **Assets outside any data product** ("for asset DQ"). `GET /datagovernance/quality/business-domains/{d}/assets?dataProductId=00000000-0000-0000-0000-000000000000`, then `.../data-assets/{a}/rules` and `.../snapshots`. The live API answers `{"continuationToken": ..., "response": [...]}`, not the documented `{value, nextLink}`; the connector pages by sending the token back.

The live runs didn't reach the domain-path rules and snapshots calls, because the test tenant had no data quality assets outside a data product. Those two calls are tested in the simulator only.

Rows are deduplicated on the primary key. Live, an asset with no rules answers `200 []` on the rules call, so a rules call that answers 404 fails the read. On the other calls, a 404 is read as "not found" only when its body carries an `error.code` ending in `NotFoundError`: `DataQualityNotFoundError` for an asset with no run yet (no `dq_rule_results` rows) and `DataCatalogNotFoundError` for a deleted catalog asset (a null `fqn`). Any other 404 fails the read and names the URL, because a wrong route answers 404 with an empty body and reading it as empty would delete a snapshot's rows. Any other error also fails the read. Each `dq_*` read logs one INFO line, when its last row has been read, with the `root_domain_ids` it used (`all` without one) and its counts: domains, data products, assets, 404s and rows, for example `Microsoft Purview dq_rules: root_domain_ids=all domains=3 data_products=2 assets=7 not_found=0 rows=8`. All three tables are full snapshots: the latest-run call has no timestamp, so `dq_rule_results` holds only the latest run, and a run that both starts and is replaced between two pipeline updates is not kept.

**Permissions.** Besides reading the catalog, the principal needs a data quality role on each governance domain it reads. Microsoft documents two read-only ones, assigned on the domain's **Roles** tab: **Data Quality Metadata Reader** (rule definitions and rule-level scores, no error records) and **Data Quality Reader** (all data quality insights and rule definitions). Each also needs **Governance Domain Reader** and either **Global Catalog Reader** or **Local Catalog Reader** ([roles and permissions](https://learn.microsoft.com/en-us/purview/data-governance-roles-permissions)). In the live test, a user with only Data Catalog Reader read the catalog but got `403 DataQualityEntityAccessForbidden` on the data quality calls for domains where it had no data quality role; with **Data Quality Steward** and **Data Product Owner** on the domain, it read everything. The two reader roles were not tried live.

**Call volume.** Each `dq_*` table walks domains, data products and assets on its own, so reading all three tables makes that walk three times. The pipeline reads each table through its own connector instance, so the connector can't reuse one table's walk for the next. One table's read makes these GET calls, one at a time: the `businessdomains` list; per domain, the `dataProducts` list and the list of assets outside data products; per data product, its relationships list; then one call per asset (`rules` for `dq_rules`, `snapshots` for `dq_rule_results`, and for `dq_assets` one `dataAssets` call per distinct catalog asset linked by a data product). Each list is one call per page. With D domains, P data products and A assets, that is roughly 1 + 2D + P + A calls per table. On a large tenant, set `root_domain_ids` to the domains to read (each with its subdomains), or put the `dq_*` tables in a pipeline that runs less often than the catalog tables.

**Subdomains.** Data products made in a subdomain are listed only under that subdomain (the `domainId` filter on data products is exact). The DQ tables follow `parentId` down from each domain, so `root_domain_ids` set to a parent reaches them. On the `data_products` table, `domain_id` stays exact.

## Why not partitioned reads?

This connector uses the standard single-driver `LakeflowConnect` path, **not** `SupportsPartitionedStream`. Partitioned streaming pays off only when the source API supports **server-side time-range queries** that executors can run in parallel. The Unified Catalog list endpoints do not offer a `since`/`until` (or `updateTime`) range filter — only `skip`/`top` offset pagination and an opaque `$skipToken`. Time-window partitioning would force every executor to full-scan the entire collection and filter client-side, multiplying total work by the number of partitions for no benefit. (The older Atlas Data Map `/search/query` endpoint *does* support a server-side `updateTime` filter and would be a candidate for partitioning, but this connector targets the newer Unified Catalog governance surface.)

## Troubleshooting

### Authentication errors (401 / 403)

**Symptoms:** `Microsoft Purview API error for {table}: 401 ...` or `403 ...`.

**Causes:**
- The injected bearer token expired or the UC connection could not mint one (bad `client_id` / `client_secret`, wrong `tenant_id`).
- The service principal is not assigned a Purview Unified Catalog data-plane reader role.
- A `403` typically means the token is valid but the principal lacks the governance-domain read permission.
- A `403 DataQualityEntityAccessForbidden` on a `dq_*` table means the principal has no data quality role on one of the domains it reads (see [Data quality](#data-quality)). The read fails rather than skipping that domain.

**Fix:**
- Confirm the service principal is assigned a Data Catalog Reader (or equivalent) role in the Purview governance portal at the appropriate scope.
- For the `dq_*` tables, assign a data quality reader role on each domain, or set `root_domain_ids` to the domains where the principal has one, as a comma-separated list.
- Verify `tenant_id` and that the token is minted with scope `https://purview.azure.net/.default`.

### Empty results / no data

**Causes:**
- On `data_products` and `terms`, a `domain_id` / `parent_id` / `keyword` filter that matches nothing. On the `dq_*` tables, an unknown ID in `root_domain_ids` fails the read instead.
- The Unified Catalog contains no published data products or terms yet (they exist only after being authored in the portal).

**Fix:**
- Remove table option filters to confirm data exists, then narrow.
- Query `business_domains` first to discover valid `domain_id` and `root_domain_ids` values.

### Rate limiting (429 / 5xx)

**Symptom:** Slow runs, retry log lines, occasional `429 Too Many Requests`.

**What the connector does:** Retries `429` and `5xx` responses with exponential backoff (1, 2, 4, 8, 16 seconds) for up to 5 attempts, honoring a `Retry-After` header when present. The Unified Catalog endpoints publish per-operation rate windows (e.g. `dataProducts` list = 100 requests / 20-second window; `businessdomains` enumerate = 500 / 20s). The connector serializes requests rather than fanning out concurrently and keeps the default page size (`top=100`) well within these windows.

## Limitations

- **Read-only** — the connector never writes back to Purview.
- **Public-preview API** — targets `api-version=2026-03-20-preview`. The Unified Catalog Data Governance API is in public preview; fields and the `api-version` string may change before GA.
- **No server-side modified-since filter** — the list endpoints have no `updateTime`/`since` parameter, so incremental sync filters `systemData.lastModifiedAt` client-side and scans the full collection each run.
- **No count-based batching (`max_records_per_batch` not honored on cdc tables)** — Purview can't sort `dataProducts` or `terms` by `lastModifiedAt` (live on 2026-12-17, `orderBy` on it answered 400 `Invalid sorter field`), so records are unordered and the full collection is drained per run (bounded by the init-time cap). `max_records_per_batch` can't be honored as a server-side cap. See the connector docstring.
- **No delete feed** — these list endpoints do not expose a deletion feed. Soft-deleted entities may surface via `systemData.provisioningState = SoftDeleted` / `expiredAt`, but the connector does not emit tombstones; the `cdc` tables use `cdc` (not `cdc_with_deletes`). Use the framework's full-refresh option to drop stale rows.
- **No partitioned reads** — a single sequential driver-side reader (see [Why not partitioned reads?](#why-not-partitioned-reads)).
- **Data quality is preview and opt-in** — the `dq_*` tables need `include_data_quality`. On 2026-12-11 the connector read a live test tenant with a user token: domains, subdomains, data products, data assets, and 8 rules of 8 types, all on the data product path. The domain asset list answered in its live `{continuationToken, response}` shape, with no assets outside a data product. Paging by token, and the domain-path rules and snapshots, are tested in the simulator only. `dq_rule_results` has not been read live, because data quality scans could not run in that tenant; it is checked against the documented response shape only.
- **Six tables** — the older Atlas Data Map surface (entities/assets, classifications, entity-level term assignments) is **not** covered by this connector. OKRs and critical data elements in the Unified Catalog are deferred.
- **Contact IDs are unresolved Entra GUIDs** — `contacts.*[].id` are Entra user object IDs; resolving them to names/emails requires a separate Microsoft Graph call, left to the hydration layer.

### Live-only unknowns pending validation (needs-live-testing)

A few behaviors must be confirmed against a live Purview tenant (flagged in code):

- **`nextLink` semantics** — confirm the `nextLink` URL is absolute and self-contained (embeds `api-version` + `$skipToken`/`skip`) across all three endpoints, as assumed by `next_link_paginate`.
- **Soft-delete surfacing** — whether soft-deleted products/terms appear with `provisioningState = SoftDeleted` and whether `lastModifiedAt` advances on deletion (needed before enabling `cdc_with_deletes`).
- **Rate-limit behavior** — actual `429` / `Retry-After` behavior on a small tenant during large first-loads.
- **Data quality** — `dq_rule_results` against a real scan run; the data quality calls with a service principal token (the live read used a user token); the two data quality reader roles.

## References

- [Microsoft Purview Unified Catalog overview](https://learn.microsoft.com/en-us/purview/unified-catalog)
- [Purview Unified Catalog REST API — Business Domain](https://learn.microsoft.com/en-us/rest/api/purview/purview-unified-catalog/business-domain?view=rest-purview-purview-unified-catalog-2026-03-20-preview)
- [Purview Unified Catalog REST API — Data Products / List](https://learn.microsoft.com/en-us/rest/api/purview/purview-unified-catalog/data-products/list?view=rest-purview-purview-unified-catalog-2026-03-20-preview)
- [Purview Unified Catalog REST API — Terms / List](https://learn.microsoft.com/en-us/rest/api/purview/purview-unified-catalog/terms/list?view=rest-purview-purview-unified-catalog-2026-03-20-preview)
- [Purview data-plane REST API authentication](https://learn.microsoft.com/en-us/purview/data-gov-api-rest-data-plane)
- [Purview Data Quality REST API (2026-01-12-preview)](https://learn.microsoft.com/en-us/rest/api/purview/purviewdataquality/get-rules/get-rules?view=rest-purview-purviewdataquality-2026-01-12-preview)
- [Lakeflow Community Connectors Documentation](https://docs.databricks.com/en/lakehouse-connect/)

## Connector Information

- **Source**: Microsoft Purview Unified Catalog, Data Governance data-plane API (`https://api.purview-service.microsoft.com`, `api-version=2026-03-20-preview`, public preview)
- **Supported Objects**: 3 tables by default (business_domains, data_products, terms), plus 3 opt-in data quality tables with `include_data_quality` (dq_assets, dq_rules, dq_rule_results)
- **Authentication**: Azure Entra (AAD) OAuth 2.0 client-credentials (m2m), bearer token injected by the Unity Catalog connection; personal `token` fallback
- **Supported Ingestion Types**: cdc, snapshot
- **Delete handling**: no delete feed (snapshot staleness on CDC tables)
