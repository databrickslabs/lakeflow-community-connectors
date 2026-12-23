# Lakeflow Energy Quantified Community Connector

Ingest European power, gas, coal, carbon, and weather market data from the **Energy Quantified REST API** into Databricks Delta tables via Lakeflow Connect. Energy Quantified is an Oslo-based data provider whose model is **curve-centric**: every data point belongs to a named curve such as `DE Wind Power Production GWh H Actual` or `Futures Coal API-2 USD/t ICE OHLC`. The connector exposes six tables that map directly onto Energy Quantified's curve types — a catalog table plus five curve-scoped tables (timeseries, forecast instances, period intervals, OHLC market data, and SRMC). All five curve-scoped tables require a `curve_name` table option; three of them (`timeseries`, `ohlc`, `srmc`) support partitioned reads so Spark can split a date range across executors.

## Prerequisites

- **Energy Quantified account**: free / freemium or paying. Trial accounts are capped to the last 30 days of history; full historical depth requires a paid subscription.
- **API key**: obtained from your Energy Quantified profile page (see "Setup" below).
- **Network access**: the environment running the connector must be able to reach `https://app.energyquantified.com/api`.
- **Lakeflow / Databricks environment**: a workspace where you can register a Lakeflow community connector and run ingestion pipelines.

## Setup

### Required Connection Parameters

| Name | Type | Required | Description | Example |
|------|------|----------|-------------|---------|
| `api_key` | string (secret) | yes | Energy Quantified API key, sent as the `X-API-Key` header on every request. | `aaaa-bbbb-cccc-dddd-…` |

### Obtaining the API key

1. Sign in to [https://app.energyquantified.com/](https://app.energyquantified.com/).
2. Open your profile at [https://app.energyquantified.com/profile](https://app.energyquantified.com/profile).
3. Locate the **API key** section and copy the key (format: `aaaa-bbbb-cccc-dddd-…`, longer than the example).
4. Store the key securely — the connector treats it as a secret and injects it into the `X-API-Key` request header.

No OAuth flow is involved; the connector authenticates every request by attaching the raw key as a custom header.

> **Realto subscribers:** Realto distributes Energy Quantified data through a different endpoint (`https://api.realto.io/energyquantified-{country}`) and a different header (`Ocp-Apim-Subscription-Key`). This connector targets the standard `app.energyquantified.com` endpoint only.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:

1. Follow the **Lakeflow Community Connector** UI flow from the **Add Data** page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Provide the required `api_key` connection parameter.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

The Energy Quantified connector exposes **6 tables** that map onto Energy Quantified's curve-type taxonomy:

| Table | Description | Primary key | Cursor | Ingestion type | Required per-table options |
|-------|-------------|-------------|--------|----------------|----------------------------|
| `curves` | Catalog of all available curves across power, gas, coal, weather, carbon, and other commodities. Use this to discover what data your subscription covers. | `name` | — | `snapshot` | none |
| `timeseries` | Continuous point-in-time values for `TIMESERIES` and `SCENARIO_TIMESERIES` curves — production, consumption, prices, weather, etc. One row per (curve, timestamp). Revised or late values are re-read by the `lookback_days` window and ordered by `fetched_at`, the UTC time the connector read the row. Values dated today or later are read only with `forward_days` (default `0`: reads stop at the start of today, UTC). | `(curve_name, datetime)` | `datetime` for the read range; `fetched_at` as the CDC sequence | `cdc` | `curve_name` |
| `instances` | Forecast instances for `INSTANCE` curves. Each row is one (issue, delivery) tuple — useful for forecast accuracy analysis where multiple issues coexist for the same delivery. | `(curve_name, issued, tag, datetime)` | `issued` (newest issue read, per tag) | `append` | `curve_name` |
| `periods` | Open-interval data for `PERIOD` curves — installed capacity, plant outages (REMIT), reservoir levels, maintenance windows. One row per interval. Read as a snapshot: every run reads each curve from `start_date` (required for this table) to today in one request, because Energy Quantified cuts each period at the request's `begin` and `end` (a windowed read would store one period as several rows). A period that starts before `start_date` is stored from `start_date`, and an ongoing period ends at the end of the read. Periods beginning today or later are read only with `forward_days`. A `start_date` at or after the end of the read (in the future, or with an `end_date` at or before it) raises instead of storing an empty snapshot. Rows have no read-time column, so an unchanged period stays unchanged between runs. Each curve is one request for the whole range, under the 30 s read timeout: in live tests, ranges of up to 6 years (84 periods) took 0.1–0.3 s. A very long range of a dense curve in one request is the limit to watch. | `(curve_name, begin)` | — | `snapshot` | `curve_name`, `start_date` |
| `ohlc` | Open/High/Low/Close market data for tradable energy contracts (power, gas, coal futures) on `OHLC` curves. One row per trading day per contract. | `(curve_name, traded_at, period, front, delivery)` | `traded_at` | `append` | `curve_name` |
| `srmc` | Short-Run Marginal Cost derived from coal / gas OHLC curves. Daily series in EUR/MWh, parameterised by efficiency, carbon factors, and a specific contract. | `(curve_name, date, period, contract_key)` | `date` | `append` | `curve_name`, `period`, and either `front` or `delivery` |

### Partitioned reads

`timeseries`, `ohlc`, and `srmc` are range-query tables and run through the partitioned-stream path: the connector splits the requested date range into `partition_days`-sized windows (default 30 days) and reads them in parallel across Spark executors. `curves` (paginated catalog walk), `instances` (cursor walks backward through issue dates) and `periods` (one request per curve, so no period is cut at a window edge) stay on the single-driver path.

### Schema highlights

- **Curve scope on every row** — every non-`curves` table carries a flat `curve_name` column plus an embedded `curve` struct with the curve's type, area, frequency, timezone, unit, denominator, source, and commodity. The flat `curve_name` exists because the framework cannot use dotted-path primary keys.
- **Datetimes as ISO 8601 strings** — the connector requests UTC by default (`timezone=UTC`) and stores datetimes as strings, with the offset the API returns. Setting the `timezone` option changes that offset (for example `2026-12-01T01:00:00+01:00` instead of `2026-12-01T00:00:00+00:00` for the same hour), and `datetime` is part of the `timeseries` key, so **a change of `timezone` needs a full refresh of `timeseries`**; otherwise the lookback keeps both rows for each re-read hour. `instances` rows read before the change keep the old offset (run a full refresh for one consistent form), and `periods` is replaced on every run. Cast to `TIMESTAMP` downstream per your timezone policy. The curve's own timezone is preserved in the `timezone` column.
- **Scenarios preserved** — `timeseries` rows for `SCENARIO_TIMESERIES` curves keep the 40 weather-year ensemble values in a nullable `scenarios` array column.
- **Nullable `value`** — Energy Quantified represents missing data points as `{"d": "...", "v": null}` rather than omitting the row. The connector preserves these gaps; filter `WHERE value IS NOT NULL` downstream if needed.
- **OHLC product fields hoisted** — `traded_at`, `period`, `front`, `delivery` are top-level columns (not nested under a `product` struct) so they can participate in the composite primary key.
- **Curve provenance** — `curves` rows carry a nullable `description` struct (`source`, `notes`) naming the data publisher; Energy Quantified only sets it on some curves.
- **SRMC contract key** — an SRMC request names its contract by `front` or by `delivery`, and the other column comes back null. `contract_key` is always set (`front:1`, `delivery:2026-07-01`, …) so the primary key never has a null column whichever way you query.
- **SRMC audit trail** — `srmc` rows carry both flat `efficiency` / `carbon_emissions` columns and a full `options` struct (efficiency, carbon emissions, conversion factors, carbon tax area) reflecting the exact factors Energy Quantified used for the calculation.

## Table Options

All curve-scoped tables (`timeseries`, `instances`, `periods`, `ohlc`, `srmc`) require `curve_name` (one curve) or `curve_names` (a JSON list of curves). The other options below are forwarded verbatim to the Energy Quantified API for the table(s) they apply to. Set them under `table_configuration` in your `pipeline_spec` per table.

### Curve scope (all non-`curves` tables)

| Option | Applies to | Description |
|--------|------------|-------------|
| `curve_name` | `timeseries`, `instances`, `periods`, `ohlc`, `srmc` | Exact curve identifier from the `curves` catalog (e.g. `DE Wind Power Production GWh H Actual`). URL-encoded into the request path by the connector. Set this or `curve_names`, not both. |
| `curve_names` | `timeseries`, `instances`, `periods`, `ohlc`, `srmc` | A JSON list of curve identifiers (e.g. `["DE Wind Power Production GWh H Actual", "FR Wind Power Production GWh H Actual"]`), read into one table. Every other option applies to all of them. Each curve keeps its own cursor, so a curve added to the list later is backfilled from `start_date` on its own. |

### Time range and timezone (range-query tables)

| Option | Applies to | Default | Description |
|--------|------------|---------|-------------|
| `start_date` | `timeseries`, `instances`, `periods`, `ohlc`, `srmc` | `now() - 30d`; required for `periods` | Inclusive start date as `YYYY-MM-DD`. `periods` requires it: the table is a snapshot, so a rolling 30-day default would delete every period that ended before the window on each run. `instances` also accepts an ISO 8601 datetime, since it bounds the issue times read on the first sync; the range tables reject a time of day, because they read whole days. |
| `end_date` | `timeseries`, `periods`, `ohlc`, `srmc` | today | Exclusive end date, as `YYYY-MM-DD`. A time of day is rejected with an error, because range reads use whole days; to include part of a day, set `end_date` to the following day. |
| `timezone` | `timeseries`, `instances`, `periods` | `UTC` | Timezone for returned datetimes (`UTC`, `CET`, `Europe/Gas_Day`, …). Changing it on an existing `timeseries` table needs a full refresh, because `datetime` (part of the key) carries the offset. |
| `partition_days` | `timeseries`, `ohlc`, `srmc` | `30` | Per-partition window size for parallel reads, as a whole number of days. Tune to balance executor parallelism against request count. |
| `lookback_days` | `timeseries` | `7` | CDC re-scan window. From a saved cursor, the connector widens the read backward by this many days on every run (every pipeline update or trigger, including runs later on the same day) to catch revised or late values (forecast updates); the first sync starts at `start_date`. `0` turns it off. Because every run re-reads this window even when nothing new was published, each run makes one extra request per curve for every `partition_days` of lookback, rounded up (with the defaults, `7` and `30`, one request per curve); lower it, or schedule fewer runs, if the request budget is tight. |
| `forward_days` | `timeseries`, `periods` | `0` | Also read this many days after today (max 366, never past `end_date`), for curves with future values such as weather forecasts and scenarios. For `timeseries` the cursor still stops at today, so those values are read again on every run (including later runs on the same day) and merge on `fetched_at`; each run costs `forward_days / partition_days` more requests per curve. For `periods` the single request just ends later. |
| `tag_max_age_days` | `instances` | `7` | The cursor keeps a mark per tag. A tag mark more than this many days behind the newest one (a tag that stopped publishing, or was filtered out with `tags` / `exclude_tags`) is dropped, so syncs don't re-download every other tag since that old mark. A tag that comes back after a gap is read from the oldest remaining mark onward. |
| `max_records_per_batch` | `instances`; range tables on the single-driver path only | `50000` | Admission-control cap on records per microbatch. Batches are cut only at whole-instance or whole-window boundaries, so a batch can exceed the cap by up to one instance issue time or one `partition_days` window; the next batch resumes exactly where the last one stopped. Partitioned reads (the default for `timeseries`, `ohlc`, `srmc`) ignore this option — size their batches with `partition_days` instead. `periods` (a snapshot) does not use it. Set `0` to remove the cap. |

### Catalog filters (`curves` only)

These are forwarded as `GET /metadata/curves/` query parameters. Repeatable filters (e.g. `category`) accept the hyphenated form Energy Quantified expects.

| Option | Description |
|--------|-------------|
| `q` | Free-text search (e.g. `wind power germany actual`). |
| `area` | Area code (e.g. `DE`, `FR`, `NO1`, `GB`). |
| `curve_type` | `TIMESERIES`, `SCENARIO_TIMESERIES`, `INSTANCE`, `INSTANCE_PERIOD`, `PERIOD`, `OHLC`. |
| `data_type` | `ACTUAL`, `FORECAST`, `NORMAL`, `SYNTHETIC`. |
| `category` | Category tag (e.g. `Wind`, `Power`, `Production`). |
| `exact_category` | Exact category string match. |
| `commodity` | `Power`, `Gas`, `Coal`, `Oil`, `Carbon`, etc. |
| `source` | Data provider (`ENTSO-E`, `EEX`, `EPEX`, TSO names, …). |
| `frequency` | Resolution (`H`, `D`, `M`, `15min`, …). |
| `only_subscribed` | `true` to return only curves in your subscription. |
| `has_place` | `true` to return only curves linked to a physical place / plant. |
| `page_size` | Page size for catalog walk; default `250`. Energy Quantified accepts 10–250: a value below 1 raises an error, and a value from 1 to 9 or above 250 is adjusted to the nearest limit, with a warning. |

### Timeseries shaping (`timeseries`)

| Option | Description |
|--------|-------------|
| `frequency` | Aggregate to a lower resolution: `H`, `P1D`, `P1W`, `P1M`, `P3M`, `P1Y`, …. With `P1W`, `P1M`, `P3M` or `P1Y`, the connector aligns every request to whole buckets (weeks from Monday; months, quarters and years from their first day): the first window and the lookback start move back to their bucket start, and windows never split a bucket, so a partial aggregate never replaces a full one. The first bucket can therefore start before `start_date`. An `end_date` in the past is not moved: if it falls inside a bucket, that last bucket is stored as a partial aggregate and not read again, so set `end_date` on a bucket start (for example the first of a month with `P1M`). Other frequencies coarser than a day (for example `P2W` or `P6M`) raise an error, because their bucket starts are not known; use `P1D` or finer and aggregate in Databricks. |
| `aggregation` | Aggregation method when `frequency` is set: `AVERAGE` (default), `MAX`, `MIN`. |
| `hour_filter` | Hour-bucket filter (`BASE`, `PEAK`) — requires `frequency`. |
| `threshold` | Max missing values allowed per aggregation frame. |
| `threshold_pct` | Max missing percentage per aggregation frame (mutually exclusive with `threshold`). |
| `unit` | Convert output to this unit (`GWh`, `MWh`, `MW`, …). |

### Instance filters (`instances`)

| Option | Description |
|--------|-------------|
| `tags` | Filter by instance tag (e.g. `ec` for ECMWF). |
| `exclude_tags` | Exclude specific tags. |
| `frequency` | Aggregation frequency override. |
| `limit` | Instances per request; capped at `25` (Energy Quantified's hard limit). When a page fills up at one issue time, the connector re-reads that issue time at the maximum of 25, so tags past the page edge are still read. If 25 or more instances share one issue time, the sync stops with an error naming the issue time: the API returns at most 25, so it cannot show whether more exist. That includes a curve with exactly 25 tags per issue time, where all were read. Narrow the tags with `tags` / `exclude_tags`. |

### Contract specifiers (`ohlc`, `srmc`)

| Option | Applies to | Description |
|--------|------------|-------------|
| `period` | `ohlc` (optional), `srmc` (required) | Contract period: `year`, `quarter`, `month`, `week`, `day`. |
| `front` | `ohlc` (optional), `srmc` (required unless `delivery`) | Front contract number (1 = front, 2 = next, …). |
| `delivery` | `ohlc` (optional), `srmc` (required unless `front`) | Specific delivery date. Mutually exclusive with `front` on `srmc`: setting both raises an error, because they select different contracts. A blank value counts as unset. |
| `unit` | `ohlc`, `srmc`, `periods` | Output unit conversion. |

### SRMC calculation factors (`srmc` only)

| Option | Description |
|--------|-------------|
| `fill` | Gap-fill mode: `fill-holes` or `forward-fill`. |
| `efficiency` | Plant efficiency factor (defaults to the curve's typical value if omitted). |
| `carbon_emissions` | kg CO₂ per kWh fuel (default: `0.34056` coal, `0.202` gas). |
| `api2_tonne_to_mwh` | Coal energy conversion factor. |
| `gas_therm_to_mwh` | Gas energy conversion factor. |
| `carbon_tax_area` | Area for regional carbon tax (e.g. `DE`). |

## How to Run

### Step 1: Reference the connector in your workspace

Use the Lakeflow Community Connector UI to copy or reference the Energy Quantified connector source in your workspace.

### Step 2: Configure your pipeline

In your `ingest.py` (or equivalent), point at the Unity Catalog connection and list the tables to ingest. The example below shows the two patterns side by side: a parameterless `curves` catalog walk and a parameterised `timeseries` fetch for a specific curve.

```python
from databricks.labs.community_connector.pipeline import ingest
from databricks.labs.community_connector import register

spark.conf.set(
    "spark.databricks.unityCatalog.connectionDfOptionInjection.enabled", "true"
)
register(spark, "energy_quantified")

pipeline_spec = {
    "connection_name": "my_eq_connection",
    "objects": [
        # Parameterless: full curve catalog, filtered to your subscription.
        {
            "table": {
                "source_table": "curves",
                "table_configuration": {
                    "only_subscribed": "true",
                    "commodity": "Power",
                },
            }
        },
        # Parameterised: one curve, partitioned reads across a date range.
        {
            "table": {
                "source_table": "timeseries",
                "table_configuration": {
                    "curve_name": "DE Wind Power Production GWh H Actual",
                    "start_date": "2024-01-01",
                    "end_date": "2024-04-01",
                    "timezone": "UTC",
                    "partition_days": "30",
                },
            }
        },
    ],
}

ingest(spark, pipeline_spec)
```

To ingest more than one curve into one table, list them in `curve_names` (a JSON list) instead of `curve_name`. The curves share every other option (`start_date`, `frequency`, `unit` and so on); curves that need different options go in separate pipelines, with a separate destination table each. Listing the same `source_table` twice in one pipeline does not work: the framework uses the first entry's options for both.

**Request rate.** Each connector instance paces its own requests (about 15 per second), and each Spark task and each pipeline is its own instance. So the total request rate grows with the number of partitions running at once and with the number of pipelines on one API key. `curve_names` keeps many curves in one pipeline, but its partitions still run in parallel. If Energy Quantified keeps returning `429`, run fewer pipelines at once, stagger their schedules, or raise `partition_days` so each read makes fewer requests.

### Step 3: Run the pipeline

The first run does a full backfill within the configured `start_date` / `end_date` window. Subsequent runs advance each table's cursor and pick up only newly-published data — except `timeseries`, which re-scans the trailing `lookback_days` window (and the `forward_days` window) on every run to catch revisions; its saved cursor records the run (`as_of`) for this. A `timeseries` range with an `end_date` in the past is fixed, so once it is read in full later runs do not read it again. `periods` is a snapshot, so every run reads it again in full and replaces the table. The `instances` cursor keeps one mark per tag: the newest issue time actually read for that tag. A forecast that Energy Quantified publishes some hours after its issue time, or a tag published after another tag of the same issue time, is still picked up by the next run. Each sync queries from one day before the oldest tag's mark, so a tag first seen at (or just after) that issue time is still read; the per-tag marks skip instances already read. The cost is that each sync downloads up to a day of instances again only to skip them. A tag seen for the first time is read only from that point onward.

## Curve Naming Convention

Curve names are human-readable strings such as `DE Wind Power Production GWh H Actual` or `DE Power Base M+1 EUR/MWh EEX OHLC`. The convention encodes area, commodity, attribute, unit, frequency, and data type into one identifier; see the **Data Model Overview** and **Object List** sections of the [API reference](./energy_quantified_api_doc.md) for the full taxonomy and per-dimension value lists.

Energy Quantified embeds the curve name directly in the request path (not as a query parameter), so the connector URL-encodes it before issuing a request. One quirk worth flagging: the `+` character in contract names like `M+1` must be encoded as `%2B` (not `+`, which would decode to a space in a URL path). The connector handles this automatically — just pass the literal curve name (`DE Power Base M+1 EUR/MWh EEX OHLC`) as `curve_name`.

## Rate Limits and Fair Use

Energy Quantified enforces a per-account "fair use" quota whose precise threshold is not publicly documented. The official Python SDK paces requests at a minimum interval of `0.0667 s` between calls (roughly 15 req/s); this connector replicates the same client-side pacing via a `RateLimiter`, so a single Spark driver cannot out-shoot the per-account quota.

Per-executor pacing is independent, because each partition constructs its own client. Highly parallel partitioned reads can exceed 15 req/s together. If you observe `429 Too Many Requests` errors, increase `partition_days`, which reduces the number of windows, or limit Spark parallelism.

The connector retries on connection errors, timeouts, and HTTP 429 / 5xx responses with exponential backoff (up to 5 attempts), honouring `Retry-After`. Each retry is logged at `WARNING`.

## Limitations

- **`curve_name` required on every non-catalog table** — Energy Quantified's API is curve-scoped (one curve per request), so every read of `timeseries`, `instances`, `periods`, `ohlc`, or `srmc` requires `curve_name` or `curve_names` in `table_configuration`. Curves listed together in `curve_names` share every other option (see Step 2).
- **`instances` walks backward, max 25 per request** — Energy Quantified's instances list is reverse-chronological and capped at 25 items per call (10 with ensembles). The connector walks backward via `issued-at-latest` and stays on the single-driver path; very deep historical backfills of forecast instances can be slow.
- **Subscription gating** — many curves require a paid Energy Quantified subscription. Use the `only_subscribed=true` catalog filter to see exactly what your account can access, and expect `403` errors on attempted reads of unsubscribed curves.
- **Trial accounts capped at 30 days** — historical depth on trial accounts is limited; configure `start_date` accordingly. A `start_date` before the available history is reported on the first sync instead of silently ingesting nothing: `srmc` fails with Energy Quantified's HTTP 400 ("…outside your subscription"), and `ohlc` — whose API returns an empty result rather than an error — logs a warning when the first 7 days after `start_date` contain no trades (checked only on the first sync, and only for ranges of 7 days or more). The sync carries on and saves its cursor, so an illiquid curve still loads. If you see the warning on a curve that normally trades, set a later `start_date` and run a full refresh of the table; a new `start_date` alone is ignored once a cursor is saved.
- **`Europe/Gas_Day` is synthetic** — Energy Quantified's gas-day timezone is not in the standard tz database. The connector preserves it as a string; do not feed it into `pytz` / `zoneinfo`. Request `timezone=UTC` for downstream-friendly timestamps.
- **Late `ohlc` / `srmc` values are not re-read** — these append tables move their cursor to the day the sync ran, so a value Energy Quantified publishes or revises after a sync has passed its date is not picked up by later incremental runs. Once a cursor is saved, `start_date` is ignored: to pick up late or revised values, run a full refresh of the table. (`timeseries` re-reads the `lookback_days` window instead, and `periods` is read again in full on every run.)
- **Invalid options fail fast** — a non-integer `partition_days`, `lookback_days`, `limit`, `page_size` or `max_records_per_batch` (for example `7d` or `50k`), a `partition_days` or `limit` below 1, or a negative `lookback_days` raises an error naming the option instead of falling back to a default. A `limit` above 25 or a `page_size` outside 10–250 (the API's limits) is adjusted to the nearest limit, with a warning.
- **No write-back** — connector is read-only.
- **No support for `INSTANCE_PERIOD` curves** — `period_instances` (REMIT outage messages) and ensemble forecasts are deferred to a future release.
- **No Realto endpoint support** — only the standard `app.energyquantified.com` endpoint is wired.

## References

- [Energy Quantified](https://www.energyquantified.com/) — provider home page
- [Energy Quantified profile page](https://app.energyquantified.com/profile) — where to obtain your API key
- [Energy Quantified Python SDK docs](https://energyquantified-python.readthedocs.io/en/latest/) — endpoint reference and parameter semantics
- [Connector API reference](./energy_quantified_api_doc.md) — full endpoint, schema, and quirk notes used to build this connector
- [Lakeflow Community Connectors Documentation](https://docs.databricks.com/en/lakehouse-connect/)

## Connector Information

- **Source**: Energy Quantified REST API (`https://app.energyquantified.com/api`)
- **Supported Objects**: 6 tables (`curves`, `timeseries`, `instances`, `periods`, `ohlc`, `srmc`)
- **Authentication**: API key via `X-API-Key` header
- **Supported Ingestion Types**: `snapshot`, `append`, `cdc`
- **Partitioned reads**: yes, for `timeseries`, `ohlc`, `srmc` (date-range windows)
