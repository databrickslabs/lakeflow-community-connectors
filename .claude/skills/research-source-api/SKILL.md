---
name: research-source-api
description: "Single step only: research and document a source API, including its limits, pagination end conditions and throttling behavior, so the connector can be implemented without guessing. Use /develop-connector for the full flow."
disable-model-invocation: true
---

# Research Source API

## Goal

Write the API doc for **{source_name}** that an implementer can follow without guessing. The
doc must be complete, cite a source for every claim, and fill in the **Source Limits** table. The
template is `templates/source_api_doc_template.md`. The output is
`src/databricks/labs/community_connector/sources/{source_name}/{source_name}_api_doc.md`.

## Core principles

1. **No invention.** Every claim comes from a source you read. If a fact cannot be found, mark it
   `TBD:` with the reason, and add a note in the Deferred or Open section.
2. **One authentication method.** If several exist, document the preferred one, and list the others
   under the Authorization section as alternatives.
3. **Complete schemas.** List every field. Do not leave a field behind a link you did not follow.
4. **Read operations only.** Document how to read data, not how to write it. Write-back has its own skill.
5. **Stable APIs.** Use the latest stable version of the API, and note any deprecation date.
6. **Limits are part of the design.** A connector that ignores a documented limit fails in production
   on large accounts. Find every limit the API documents.

## Steps

### Step 1: Scope

- If the caller gave a table list, research exactly those tables.
- If the caller gave none, research the core tables: the ones that carry the main business objects
  and have a documented list endpoint. Put the rest in **Deferred Tables**, each with a reason.
- If the caller forbids questions (a headless or batch run), do not ask. Record the scope you chose
  and why, at the top of the doc.
- Start with a small set when the API is large, but finish each table you start. A half-documented
  table is worse than a deferred one.

### Step 2: Gather sources

Use these in order of trust. Record each one in the Research Log.

| Priority | Source | Use it for |
|----------|--------|-----------|
| 1 | User-provided documentation | Anything the user supplied. |
| 2 | The vendor's official API reference | Endpoints, parameters, limits, errors, auth. |
| 3 | The vendor's changelog, deprecation notices and status pages | Versions, sunsets, limit changes. |
| 4 | Existing open-source connectors or SDKs | Hints about pagination and error shapes. Not a source for a limit or a sync mode. |
| 5 | Reputable technical articles | Context only. |

### Step 3: Cross-reference

- Verify every endpoint, parameter and schema against at least two sources, where two exist.
- For every limit in the Source Limits table, cite the official reference. A limit from an
  open-source connector is a hint and must be marked as such, or left `unknown` with the reason.

### Step 4: Resolve conflicts

- Official reference over an open-source implementation, and a current notice over an old page.
- If unresolved, use the safer reading (smaller page size, longer wait, stricter filter), mark the
  claim `TBD:`, and add a note in Known Quirks.

### Step 5: Source limits (required)

Fill in the **Source Limits** table in the template for every table in scope. Each row needs a value
and a citation (URL and section). For each limit, answer:

- **Page size.** What is the maximum, and what is the default? Which parameter sets it? Is there a
  minimum?
- **Pagination end.** How is the last page recognized: an empty page, a null next cursor, a `has_more`
  flag, or a short page? If a short page can appear before the end, say so. Do not assume a short
  page means the end without a citation.
- **Result window.** Is there a cap on how many records one query can reach (an offset limit, a page
  number limit, or a maximum total)? What does the API return past the cap: an error, a truncated
  result, or an empty page? Record the exact status or body.
- **Query window.** Is there a maximum time range per query, or a required start and end? Record the
  maximum and the unit.
- **Rate limit.** Per token, per IP, per app or per account? How many requests per period? Does it
  apply to every endpoint or only some?
- **Throttling signal.** Which status code (for example 429) or body error means "slow down"? Which
  header carries the wait? Is the value a number of seconds, or an absolute time?
- **Quota headers.** Does the API return remaining-quota headers? Name them.
- **Retryable and terminal statuses.** Which codes does the API describe as transient? Which are
  permanent? Quote the text.
- **Timeouts.** Does the API document idle or request timeouts?

If the API documents none of these for a table, write `unknown` in the row, and add the note
"checked: <pages read>". Do not fill the row with a guess or with a value from another connector.

### Step 6: Incremental strategy

For each incremental table, record:

- the cursor field and its precision and time zone;
- the **sort order** the endpoint returns (ascending, descending, or none documented);
- whether the query filters by a start time, an end time, or both;
- lookback needs: does the API deliver records late or update them after the fact? Cite the source.
- how deletes appear: a marker field, a separate endpoint, or not at all.

An endpoint that filters by time but does not document an order is not safe to read page by page
until the first and last record have been compared. Record that as an open risk.

### Step 7: Document requirements

- Fill every section of the template. If a section cannot be completed, say why.
- Document the get-by-id endpoints too, and mark them **not used by default**. The implementation
  uses the list endpoint whenever one exists.
- Give the request and response example for each read path, including one page that is full and
  one that is short.

### Step 8: Research log

Record every source you used. The implementation and the reviewers rely on it.

```markdown
## Research Log

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|-------------|-----|----------------|------------|-------------------|
| Official API reference | https://... | 2025-01-15 | High | Auth parameters; page size limit; 429 with Retry-After |
| Changelog | https://... | 2025-01-15 | High | Sunset date of v1 |
| Open-source connector (hint) | https://... | 2025-01-15 | Medium | Cursor name; not used for limits |
```

## Acceptance checklist

Before you finish, check every item:

- [ ] Every template section is present and complete.
- [ ] Every schema field is listed.
- [ ] One authentication method is documented with actionable steps.
- [ ] The **Object List table** names every table in scope, and each name is the one the connector will return.
- [ ] The **Source Limits** table is filled for every table in scope, each row cited or marked `unknown` with the pages checked.
- [ ] Pagination end condition and page size are stated for every paginated table.
- [ ] The result window and the query window are stated, or marked `unknown`.
- [ ] Throttling signal, retry rule and terminal statuses are stated with a citation.
- [ ] Incremental strategy gives the cursor, the sort order, the filters, the lookback and the delete handling.
- [ ] Every table not documented is in **Deferred Tables**, with a reason.
- [ ] The Research Log is complete, with full URLs.
- [ ] No claim relies only on an open-source implementation for a limit or a sync mode.
- [ ] Gaps are marked `TBD:` with a reason.
