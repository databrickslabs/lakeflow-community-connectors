# **{{Source_Name}} API Documentation**

## **Authorization**
- Supported methods; pick only one preferred method if multiple exist.
- Exact parameters and where they go (headers/query/body).
- OAuth note: connector **stores** `client_id`, `client_secret`, `refresh_token` and exchanges for access token at runtime; it **does not** run user-facing OAuth flows.
- Include example API requests that demonstrate authentication.

## **Object List**
- Describe the objects that can be retrieved from the source system.
- Provide a list of all objects or tables accessible.
- If an object is layered under another object, please describe that clearly.
- Indicate whether the object list is static or retrievable using an API call.
- If the object list is static, present the complete list of objects.
- If retrievable via an API, describe the endpoint for obtaining object names and include an example API request.
- Use the **Object List table** (below) as the single list of tables. Each name here is the exact name the connector will return from `list_tables()`.

### Object List table

| table | ingestion_type | primary_key | cursor_field | endpoint | notes |
|-------|----------------|-------------|--------------|----------|-------|
| `example_table` | cdc | `id` | `updated_at` | `GET /v1/examples` | one row per example |

- `table`: lowercase `snake_case`, no description and no parentheses. Put partitions, parents and endpoint variants in `notes`, not in the name.
- Do not rename a table after this table is written. If a name must change, change it here first and record the reason.

## **Source Limits**

Record every limit the API documents. Cite the page for each one. Use `unknown` only when the API does not document the limit, and say in the notes what was checked.

| Limit | Value | Applies to | Source (URL, section) | Notes |
|-------|-------|------------|-----------------------|-------|
| Maximum page size | e.g. 100 (`limit` param) | `example_table` | https://... | default 20 if omitted |
| Default page size | e.g. 20 | `example_table` | https://... | |
| Pagination end condition | `next_cursor` is null, or `has_more` is false | `example_table` | https://... | short last page: yes/no |
| Maximum result window | e.g. 10,000 records per query, or 10,000 offset | `example_table` | https://... | what the API returns past it |
| Query window cap | e.g. max 31 days per `since`/`until` pair | `example_table` | https://... | |
| Rate limit (requests) | e.g. 600 per minute per token | all tables | https://... | scope: per token, per IP, or per app |
| Throttling signal | HTTP 429 with `Retry-After` (seconds) | all tables | https://... | or an epoch time, or a body error |
| Quota headers | e.g. `X-RateLimit-Remaining` | all tables | https://... | |
| Retryable statuses | 429, 500, 502, 503, 504 | all tables | https://... | say which are documented as transient |
| Terminal statuses | 400, 401, 403, 404 | all tables | https://... | 401 is refreshable only when the auth can refresh |
| Maximum request timeout | e.g. the API closes idle connections after 60 seconds | all tables | https://... | |

### Throttling and retry

- Which status code means "slow down", and which header carries the wait. Say whether the value is a delay in seconds or an absolute time.
- Whether the rate limit is per endpoint, per token, or shared across the account. Several endpoints can share one quota.
- The retry rule the API recommends (for example, honor `Retry-After`, then back off exponentially with a cap). Quote the source.
- Any status that the API says is permanent. Do not retry it.

## **Object Schema**
- Explain how to retrieve the schema for a specific object.
- Provide details on how to retrieve table schemas using the API.
- If there is no API and the schema (properties) of the source tables and objects are static, please include these static descriptions.
- Include example API requests and responses to demonstrate this functionality.

## **Get Object Primary Keys**
- Explain how to get the primary key columns for a specific object.
- Provide details on how to get the primary key columns using the API.
- If there is no API and the primary key columns of the source tables and objects is static, please include the static primary key columns.
- Include example API requests and responses to demonstrate this functionality.

## **Object's ingestion type**
- Get information about whether a given object is to be incrementally ingested or not.
- There are 4 types: `cdc`, `cdc_with_deletes`, `snapshot`, `append`.
- `cdc` means the object can be read incrementally with upserts only.
- `cdc_with_deletes` means the object can be read incrementally with upserts AND supports fetching deleted records for delete synchronization.
- `snapshot` means the object can only be read with a snapshot, no incremental read.
- `append` means the object can be read incrementally but only new data, no change feeds.
- For each incremental table, state the **sort order** of the endpoint (ascending, descending, or none documented) and whether the query filters by a start time, an end time, or both.

## **Read API for Data Retrieval**
- Describe how to efficiently read tabular data using the API.
- Explain the methods available to retrieve data (e.g., GET, POST).
- Provide guidance on incremental data retrieval using techniques like cursors or pagination.
- List required and optional query parameters.
- Provide details on implementing pagination and tracking data changes.
- **Pagination end condition:** state how the last page is recognized: an empty page, a null cursor, a `has_more` flag, or a short page. If the API can return a short page that is not the last one, say so.
- **Page size:** state the default and the maximum, and which parameter sets it.
- Provide guidance on how to pull deleted records, either marked as a special field or from a completely different API endpoint.
- Include example API requests and responses for data retrieval.
- Compare different API options for reading the same data (if applicable).
- Include the extra parameters needed to read the table.
- **Windows and caps:** if the endpoint limits how far back or how many records a single query can reach, say so and cite it. A query that goes past the cap returns what, exactly (an error, a silent truncation, or an empty page)?
- Highlight the rate limits of the API. Source shouldn't exceed this limit. Point to the **Source Limits** table for the values.

## **Field Type Mapping**
- Define and describe the data types for fields within objects.
- Provide a mapping of API-specific field types to standard data types (e.g., string, integer, datetime).
- Explain special field behaviors such as auto-generated values, enumerations, or relationships.
- Highlight any constraints or validation rules associated with fields.

## **Deferred Tables**
- List tables that were in scope but not documented in this pass, with the reason (complexity, a different auth, a different pagination style). Remove a table from this list when it is documented.

## **Sources and References**
- Document all sources used to create this API documentation.
- Include URLs to official API documentation.
- List existing connector implementations or SDKs referenced, with the version or commit you read.
- Note any user-provided documentation used.
- Include confidence level for each source (e.g., "Official API docs - highest confidence", "Community implementation - medium confidence").
- If information conflicts between sources, explain which source was prioritized and why.
- Treat a reference implementation as a hint only. A claim that changes a limit, a page size, a retry rule or a sync mode needs an official source.
