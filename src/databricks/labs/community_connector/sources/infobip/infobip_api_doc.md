# **Infobip API Documentation**

Scope: four tables — `sms_logs`, `sms_delivery_reports`, `email_logs`, `email_delivery_reports`. The two delivery report tables are documented here for reference but are not implemented by the connector (see the README for the reason).

Research caveat: the research was done via a web-search tool that returns synthesized answers citing the Infobip OpenAPI snapshot (skmtc.dev), Infobip docs pages and the Infobip Go SDK models. Pages could not be fetched directly. Where field-level detail was not confirmed against an official schema, it is marked `TBD:`. The implementer should confirm against the live OpenAPI spec (https://www.infobip.com/docs/api) or a real response during live testing.

## **Authorization**
- Preferred method: **API key** in the `Authorization` header with the `App` prefix: `Authorization: App {api_key}`. (Alternatives, noted only: HTTP Basic, OAuth2 client credentials, IBSSO token. Not used.)
- Connector config parameters: `api_key` (secret) and `base_url` (e.g. `https://api.infobip.com`, or the account-specific host such as `https://{subdomain}.api.infobip.com`; both work). The base URL is per account, so it must be a connection parameter.
- Never pass the key in the query string.

Example:
```
curl -X GET 'https://api.infobip.com/sms/3/logs?limit=100' \
  -H 'Authorization: App {api_key}' \
  -H 'Accept: application/json'
```

## **Object List**
The object list is static (four tables, each a single GET endpoint, no parent/child layering):

| Table | Endpoint | Channel |
|---|---|---|
| `sms_logs` | `GET /sms/3/logs` | SMS |
| `sms_delivery_reports` | `GET /sms/3/reports` | SMS |
| `email_logs` | `GET /email/1/logs` | Email |
| `email_delivery_reports` | `GET /email/1/reports` | Email |

All tables are scoped to the account/API key used. No endpoint lists objects.

## **Object Schema**
There is no schema-discovery API; schemas are static, taken from the OpenAPI spec / SDK models. Infobip states it may add response fields at any time, so parse by name and ignore unknown fields. Nested objects (`status`, `error`, `price`, `content`) should be kept as structs.

### sms_logs (`results[]` of `GET /sms/3/logs`)
Field names follow the v3 reference (sender/destination/messageCount, text under `content`, ids under `platform`). They have not been confirmed against a live response yet; the record-mode run does that.

| Field | Type | Notes |
|---|---|---|
| `messageId` | string | Unique message id |
| `bulkId` | string | Bulk request id, if any |
| `sender` | string | Sender ID |
| `destination` | string | Destination MSISDN |
| `messageCount` | integer | Segments |
| `content` | struct | `text` (string); `dataCoding` (int) and `hex` (string) when present |
| `sentAt` | timestamp | ISO 8601 with offset |
| `doneAt` | timestamp | Final-state time |
| `mccMnc` | string | e.g. `22801` |
| `price` | struct | `pricePerMessage` (double), `currency` (string) |
| `status` | struct | `groupId`, `groupName`, `id`, `name`, `description`; (`action` possibly) |
| `error` | struct | `id`, `name`, `description`, `groupId`, `groupName`, `permanent` (bool) |
| `platform` | struct | `entityId`, `applicationId` |
| `campaignReferenceId` | string | Present if supplied at send time |
| `_ingested_at` | string | Added by the connector, not returned by the API. Start time of the trigger, used as the CDC sequence column. |

### sms_delivery_reports (`results[]` of `GET /sms/3/reports`)
| Field | Type | Notes |
|---|---|---|
| `messageId` | string | |
| `bulkId` | string | |
| `to` | string | Destination. TBD: some sources show `sender`/`destination`; confirm live |
| `sentAt`, `doneAt` | timestamp | |
| `messageCount` / `smsCount` | integer | TBD: exact name; confirm live |
| `price` | struct | `pricePerMessage`, `currency` |
| `status` | struct | `groupId`, `groupName`, `id`, `name`, `description` |
| `error` | struct | `groupId`, `groupName`, `id`, `name`, `description`, `permanent` |
| `callbackData` | string | If supplied at send |
| `entityId`, `applicationId`, `campaignReferenceId` | string | |
| `mccMnc` | string | TBD: confirm present in reports |

### email_logs (`results[]` of `GET /email/1/logs`)
Fields: `messageId`, `bulkId`, `to`, `from`, `text`, `sentAt`, `doneAt`, `messageCount` (int), `price` (struct), `status` (struct), `error` (struct), `applicationId`, `entityId`, `campaignReferenceId`. Connector-added column: `_ingested_at` (see `sms_logs`). Possible additional fields (per Go SDK model): `browserLink`, `sendingIp`, `attemptCount`, `timeToFirstAttempt`, `callbackData`. TBD: confirm which are in the logs vs reports response and their types.

### email_delivery_reports (`results[]` of `GET /email/1/reports`)
Fields: `messageId`, `bulkId`, `to`, `sentAt`, `doneAt`, `messageCount`, `price` (struct), `status` (struct), `error` (struct), `channel`, `callbackData`, `campaignReferenceId`, `applicationId`, `entityId`. TBD: confirm exact field set against the OpenAPI `ApiReport` model (a web-search example was illustrative only and not treated as authoritative).

## **Get Object Primary Keys**
No API. Static:
- `sms_logs`: `messageId`
- `email_logs`: `messageId`
- `sms_delivery_reports`: `messageId` (a message can produce a new report when its status changes; decision: the connector treats the table as append-only and uses `messageId` as the key, keeping the latest report per `messageId` when deduplicating)
- `email_delivery_reports`: `messageId` (same caveat)

## **Object's ingestion type**
- `sms_logs`: `cdc` (incremental by `sentSince`/`sentUntil` on `sentAt`; each log is the record of a message). Rows are upserted by `messageId`, with the connector-added `_ingested_at` as the sequence column so a re-read message replaces its older version. A lookback re-reads recent messages once per trigger.
- `email_logs`: same as `sms_logs`.
- `sms_delivery_reports`, `email_delivery_reports`: not implemented (reports are consumed on read, so a retried read can lose them).
- No deletes are exposed.

## **Read API for Data Retrieval**

### Logs: `GET /sms/3/logs`, `GET /email/1/logs`
- Retention: **last 48 hours only**. Older data is not available through the API. The connector must run at least every <48h, or history is lost.
- Query params (SMS): `mcc`, `mnc` (requires `mcc`), `sender`, `destination`, `bulkId` (multi), `messageId` (multi), `generalStatus` (`ACCEPTED|PENDING|UNDELIVERABLE|DELIVERED|EXPIRED|REJECTED`), `sentSince`, `sentUntil` (format `yyyy-MM-dd'T'HH:mm:ss.SSSZ`), `limit` (default 50, max 1000), `entityId`, `applicationId`, `campaignReferenceId` (multi), `useCursor` (bool), `cursor`.
- Query params (Email): `messageId`, `from`, `to`, `bulkId`, `campaignReferenceId`, `generalStatus`, `sentSince`, `sentUntil`, `limit`, `applicationId`, `entityId`, `useCursor`, `cursor`. TBD: email `generalStatus` enum values and email max `limit`.
- Pagination: pass `useCursor=true`; the response includes a `cursor` object (`nextCursor`, `limit`/`size`, possibly `previousCursor`). Send `cursor={nextCursor}` plus `useCursor=true` on the next call; stop when `nextCursor` is absent/empty. A cursor sent without `useCursor=true` is ignored. If `limit` hits the cap without cursors, narrow with `sentSince`/`sentUntil`.
- Incremental: the connector reads `sentAt` windows from the stored cursor (minus the lookback, once per trigger) up to the connector start time, and the stored cursor is the end of the last window read, not a maximum taken from the data. Order of results is not documented — TBD; do not rely on order, compute the max `sentAt` from the data.
- Example:
```
GET /sms/3/logs?sentSince=2026-12-06T10:00:00.000%2B0000&limit=1000&useCursor=true
-> {"results":[{"messageId":"178213036575107951052630","bulkId":"BULK-ID-123-xyz","destination":"41793026727","sender":"InfoSMS","sentAt":"2020-02-23T17:42:05.390+0100","doneAt":"2020-02-23T17:42:06.000+0100","smsCount":1,"price":{"pricePerMessage":0.01,"currency":"EUR"},"status":{"groupId":3,"groupName":"DELIVERED","id":5,"name":"DELIVERED_TO_HANDSET"}}],"cursor":{"limit":1000,"nextCursor":"3E0BB7..."}}
```

### Delivery reports: `GET /sms/3/reports`, `GET /email/1/reports`
- Params: `limit` (default 50, max 1000), `bulkId`, `messageId`, `entityId`, `applicationId`, `campaignReferenceId`. No date filter and no documented cursor (email: TBD whether `useCursor`/`cursor` are supported).
- **Reports are one-time**: each report is returned only once; the call consumes it. If the status changes later a new report is returned. There is no way to re-read, so a failed pipeline run can lose data; write results durably before the next call, and do not run in parallel or alongside other consumers of the same account (they share the queue). Page by calling repeatedly until `results` is empty (or fewer than `limit`).
- Available for the last 48 hours.
- No `sentSince` incremental concept: the offset is Infobip's server-side queue, so the connector keeps no cursor (stateless; empty/ignored offset).

### Rate limits
Endpoint-level; HTTP 429 on exceed. Reported: SMS logs ~120 req/min, Email logs/reports ~60 req/min; TBD: SMS reports limit. Use exponential backoff on 429.

### Deletes
None exposed.

## **Field Type Mapping**
| API type | Spark type |
|---|---|
| string | StringType |
| integer (`smsCount`, `messageCount`, status ids, `dataCoding`) | LongType |
| double (`pricePerMessage`) | DoubleType |
| bool (`permanent`) | BooleanType |
| date-time string (`sentAt`, `doneAt`) | TimestampType (parse ISO 8601 with offset) or keep StringType; TBD |
| `status`, `error`, `price`, `content`, `cursor` | StructType (keep nested, no flattening) |

`mccMnc` is a string (preserve leading digits).

## Known Quirks
- 48h retention on all four endpoints.
- Delivery reports are consumed on read.
- Only one auth method documented; alternatives (Basic, OAuth2) exist.
- Per-account base URL.
- Field names across sources conflict (`to`/`destination`, `from`/`sender`, `smsCount`/`messageCount`). The connector follows the v3 reference for `sms_logs` (`sender`, `destination`, `messageCount`, `content.text`, `platform`); live confirmation is pending.

## Deferred Tables
Not in this batch: other Infobip channels/objects (WhatsApp, Viber, RCS, 2FA, Moments, number/sender management). Not researched.

## **Sources and References**
| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|---|---|---|---|---|
| OpenAPI snapshot (via web search) | https://skmtc.dev/infobip/apis/infobip-openapi-specification/docs/sms/3/logs/get | 2026-12-07 | Medium-High | SMS logs params, 48h, limit 1000, cursor |
| OpenAPI snapshot (via web search) | https://skmtc.dev/infobip/apis/infobip-openapi-specification/docs/sms/3/reports/get | 2026-12-07 | Medium-High | SMS reports params, one-time reads |
| OpenAPI snapshot (via web search) | https://skmtc.dev/infobip/apis/infobip-openapi-specification/docs/email/1/logs/get | 2026-12-07 | Medium | Email logs params, cursor |
| OpenAPI snapshot (via web search) | https://skmtc.dev/infobip/apis/infobip-openapi-specification/docs/email/1/reports/get | 2026-12-07 | Medium | Email reports params |
| Official docs | https://www.infobip.com/docs/reporting/message-logs | 2026-12-07 | High | Retention, default limit, cursor usage |
| Official docs | https://www.infobip.com/docs/developer-resources/authentication-and-access/api-authentication | 2026-12-07 | High | `Authorization: App` header |
| Official docs | https://www.infobip.com/docs/developer-resources/api-fundamentals/rate-limits-and-throttling | 2026-12-07 | Medium | 429, per-endpoint limits |
| Official docs | https://www.infobip.com/docs/developer-resources/api-fundamentals/api-requests-and-responses | 2026-12-07 | High | Cursor object, additive fields |
| Infobip Go SDK models | https://pkg.go.dev/github.com/infobip/infobip-api-go-client/v3/pkg/infobip/models/email | 2026-12-07 | Medium | Email field list, CursorPageInfo |
| Infobip HTTP API PDF | https://cf-cdn.infobip.com/assets/downloads/HTTP_API.pdf | 2026-12-07 | Low-Medium | Legacy SMS field names |

Conflicts: older sources show `to`/`from`/`smsCount`; the connector uses the v3 names above, pending a record-mode run against a real account.
