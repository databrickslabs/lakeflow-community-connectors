# Lakeflow MongoDB Community Connector

This connector ingests MongoDB collections into Databricks. Each collection becomes one table: an initial snapshot, then continuous change data capture from the collection's [change stream](https://www.mongodb.com/docs/manual/changeStreams/), including deletes. It works with MongoDB Atlas and self-managed replica sets. End-to-end runs were done on serverless pipelines; classic pipelines run the same reader code. Sharded collections are read only when `_id` is declared unique across the collection (`assume_unique_id=true`, see [Limitations](#limitations)); otherwise the connector refuses them when it can detect them.

## Prerequisites

- MongoDB 6.0 or later, deployed as a **replica set or sharded cluster** (change streams are not available on standalone servers; `ingestion_type=snapshot` works on any server). Tested with MongoDB 8.0 (self-managed replica set and Atlas).
- A database user that can `find`, `listCollections` and `changeStream` on the collections to ingest. The built-in `read` role on the database is enough.
- Network access from the compute that runs the pipeline to MongoDB:
  - Serverless compute reaches MongoDB over the public internet: add the [Databricks serverless outbound IPs](https://docs.databricks.com/aws/en/security/network/serverless-network-security/serverless-firewall) for your region to the MongoDB IP access list, or use private connectivity where your Databricks plan supports it.
  - Classic compute can also reach MongoDB over VPC peering or PrivateLink from the workspace VPC.
- Enough oplog retention to cover the longest time the pipeline may be stopped. If a stopped pipeline falls behind the oplog, the table needs a full refresh.

## Setup

### Required Connection Parameters

The Required column names the authentication method (`auth_mode`) that needs the parameter.

| Parameter | Type | Required | Description | Example |
|---|---|---|---|---|
| `connection_uri` | string (secret) | Yes | MongoDB connection string. For SCRAM include user and password. For `auth_mode=x509` or `aws_service_credential`, give the host part only. | `mongodb+srv://ingest:****@cluster0.abcde.mongodb.net/` |
| `auth_mode` | string | No | `uri`, `x509` or `aws_service_credential` (see [Authentication](#authentication)). When not set: `aws_service_credential` if `aws_service_credential` is given, `x509` if `tls_certificate_key_pem` is given, otherwise `uri`. | `aws_service_credential` |
| `database` | string | No | Default database. When set, tables are the collections of this database. | `shop` |
| `tls_certificate_key_pem` | string (secret) | `x509` | Client certificate and private key in PEM. PyMongo takes certificates only as files, so the connector writes it to a private (`0600`) temporary file and deletes the file as soon as the client is built (the client keeps it in memory). | |
| `tls_ca_pem` | string | No | CA certificate in PEM when the server certificate is not signed by a public CA. Handled like `tls_certificate_key_pem`. | |
| `aws_service_credential` | string | `aws_service_credential` | Unity Catalog service credential (AWS IAM role). | `atlas_ingest_role` |
| `databricks_host` | string | `aws_service_credential` | URL of the workspace that issues the temporary keys, normally the workspace the pipeline runs in. The client secret is sent to this host, so only Databricks workspace URLs on AWS (`*.cloud.databricks.com`, `*.cloud.databricks.us`, `*.cloud.databricks.mil`) are accepted. | `https://dbc-1234abcd-5678.cloud.databricks.com` |
| `databricks_client_id` | string | `aws_service_credential` | Service principal application ID. | |
| `databricks_client_secret` | string (secret) | `aws_service_credential` | OAuth secret of that service principal. | |
| `aws_refresh_margin_seconds` | string | No | Request new AWS keys this many seconds before they expire: an integer from `60` to `1800` (keys last at most one hour). Default `600`. | `600` |
| `unicode_decode_error_handler` | string | No | `strict` (default) fails on strings that are not valid UTF-8; `replace` ingests them with U+FFFD. | `strict` |
| `externalOptionsAllowList` | string | Yes | Must be set to the full list of table options below. | `database,collection,ingestion_type,start_mode,start_at_operation_time,full_document,document_format,max_records_per_batch,snapshot_batch_size,max_await_time_ms,delete_lookback_seconds,idle_advance_seconds,assume_unique_id` |

### Authentication

| Method | `auth_mode` | `connection_uri` | Works on |
|---|---|---|---|
| SCRAM (user / password) | `uri` | `mongodb+srv://user:pass@host/` | Serverless, classic (any access mode) |
| X.509 client certificate | `x509` | `mongodb+srv://host/` + `tls_certificate_key_pem` | Serverless, classic (any access mode) |
| MONGODB-AWS with an instance profile | `uri` | `mongodb+srv://host/?authMechanism=MONGODB-AWS&authSource=%24external` | Classic **dedicated** access mode only |
| MONGODB-AWS with a Unity Catalog service credential | `aws_service_credential` | `mongodb+srv://host/` | Serverless, classic (any access mode) |

Why the last row exists: on standard access mode and serverless compute, user code cannot reach the EC2 instance metadata service, so the driver finds no AWS keys, and Unity Catalog pipelines must run on standard access mode or serverless. In `aws_service_credential` mode the connector asks Unity Catalog for temporary keys of a [service credential](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-services/use-service-credentials) through the [temporary service credentials API](https://docs.databricks.com/api/workspace/credentials/generatetemporaryservicecredential), authenticating as a service principal, and requests new keys before they expire.

Set it up as follows:

1. Create an AWS IAM role for the service credential and a [service credential](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-services/service-credentials) that uses it.
2. In Atlas, add a database user of type **AWS IAM → IAM Role** with that role's ARN and give it the `read` role on the database.
3. Create a service principal with an OAuth secret. Give it the **workspace-access** entitlement and `ACCESS` on the service credential (`GRANT ACCESS ON SERVICE CREDENTIAL ... TO ...`). The connector requests its OAuth token with the `unity-catalog` scope only, so the token cannot call other APIs; a [scoped OAuth secret](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m) limited to `unity-catalog` is enough and limits a leaked secret as well.
4. Create the connection with `auth_mode=aws_service_credential`, `aws_service_credential`, `databricks_host`, `databricks_client_id` and `databricks_client_secret`. `databricks_host` cannot default to the pipeline's workspace: the connector's reader runs in Python workers that have neither a Spark session nor the workspace URL.

The connector replaces its MongoDB client with new keys between batches only, never while a cursor or change stream of the old client is open.

A service principal can hold up to five OAuth secrets. To rotate, add a new secret, update the connection, restart the pipeline, then delete the old secret.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:

1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to `database,collection,ingestion_type,start_mode,start_at_operation_time,full_document,document_format,max_records_per_batch,snapshot_batch_size,max_await_time_ms,delete_lookback_seconds,idle_advance_seconds,assume_unique_id`.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

Every collection of type `collection` (not views, not time series collections, not `system.*`) is a table. Tables are listed as namespaces (databases) and tables (collections). With the `database` connection parameter or table option, use the collection name as `source_table`; otherwise use `<database>.<collection>`. Prefer the `database` option when collection names contain dots.

Collection names with multibyte or other non-identifier characters (for example `顧客`, `注文-2024`, `🍣`) are supported through the `collection` table option: give the table an ASCII `source_table` and put the real name in `collection`. Database names, field names and values may use any Unicode characters without extra settings.

All tables have the same columns:

| Column | Type | Description |
|---|---|---|
| `_id` | string | Primary key. An ObjectId becomes its 24-character hex string; any other type becomes canonical Extended JSON (a string `_id` `"abc"` is stored as `"\"abc\""`), so different BSON types never collide. |
| `document` | variant | The full document as relaxed Extended JSON. `string` with `document_format=string`, and always with `ingestion_type=snapshot`. |
| `_cdc_operation` | string | `snapshot`, `insert`, `update`, `replace` or `delete`. |
| `_cdc_sequence` | string | Cursor field and `sequence_by` column: the change stream resume token (hex), which is ordered across the deployment. Snapshot rows carry the token taken before the snapshot started; with `ingestion_type=snapshot` it is the constant `"0"`. |
| `_cdc_cluster_time` | timestamp | Cluster time of the change. For snapshot rows, the time the snapshot started: the document is as of that time or later. Null with `ingestion_type=snapshot`, so that an unchanged document gives the same row on every read. |
| `_cdc_wall_time` | timestamp | Wall-clock time of the change (MongoDB 6.0+). For snapshot rows, the time the snapshot started. Null with `ingestion_type=snapshot`. |
| `_cdc_namespace` | string | `<database>.<collection>`. |

### Ingestion types

Set with the `ingestion_type` table option.

| Value | Behavior |
|---|---|
| `cdc_with_deletes` (default) | Snapshot, then inserts, updates and replaces as upserts, and deletes as deletes. |
| `cdc` | Same without deletes: deleted documents stay in the table. |
| `append` | A change log: every snapshot row and change event, including deletes, is appended. |
| `snapshot` | Full read on every run, applied with `apply_changes_from_snapshot`. The rows of an unchanged document are equal on every read, so only changed, new and deleted documents change the table. |

How it stays correct:

- Snapshot pages and document lookups read from the primary with read concern `majority` (whatever `readPreference` and `readConcernLevel` the connection string sets), so a write that a failover rolls back is never ingested and a lagging secondary cannot hide documents from the snapshot; change streams only report majority-committed changes.
- The snapshot pages through the collection by `_id` in BSON sort order, so collections whose `_id` mixes types (ObjectId, strings, numbers) are read completely.
- The change stream starts from a resume token taken **before** the snapshot began. Changes made during the snapshot are replayed afterwards; because every row carries `_cdc_sequence`, `apply_changes` keeps the newest version whatever order the rows arrive in.
- Deletes are read by a separate flow. It starts `delete_lookback_seconds` in the past (at most back to the start of the oplog) so that no delete between the snapshot and the start of the delete flow is missed; older deletes have a smaller sequence than the snapshot rows and are ignored.
- A batch that Spark replays after a restart returns the same change events, on every deployment path. Each batch reads the events between the resume token in its start offset and an end event stored in the same offset when it was made (`until`), at most `max_records_per_batch` of them; the previous batch found that end event by reading ahead up to one batch of changes, so every event of the window existed when the offset was made. So reading again from the start offset, which is what the framework's generic reader does, returns the same events, and `append` tables get no duplicates. The look-ahead means that the change stream returns each event twice, once to plan a batch and once to read it. With `spark.dataSource.register(MongodbDataSource)` (or `find_data_source("mongodb")`) a replay also stops at the batch's end offset. Snapshot pages are re-read by their `_id` range, so they show the documents as they are at the replay. See [Limitations](#limitations).
- Reading a planned batch fails, and Spark retries it, only when the change stream makes no progress for 300 seconds (no event and no move of its post-batch resume token). A long oplog scan on a busy cluster keeps going as long as it moves.
- Every client gets a socket timeout of 120 seconds (`socketTimeoutMS`) unless `connection_uri` sets one, so a half-open connection fails the batch with an error instead of hanging it. Keep a value from the URI above `max_await_time_ms`.
- Each trigger reads changes up to the resume token at which it started, so `Trigger.AvailableNow` finishes even when the collection is written constantly; the next trigger continues from there.
- On a quiet collection the stored resume token is moved forward every `idle_advance_seconds`, so that a later pause is less likely to fall behind the oplog.
- A dropped or renamed collection, or a resume token that is no longer in the oplog, stops the pipeline with an error that says to run a full refresh.

## Limitations

- **Initial snapshot with the single-file deployment (`register(spark, "mongodb")`)**: the generic stream reader replays an uncommitted snapshot page by reading the next page again from its start offset. For a collection whose `_id` values are not increasing (for example random strings), documents inserted inside the page's `_id` range before the restart can then push documents of the original page into the next page, or, for the final page, out of the snapshot; run a full refresh if a pipeline failed during the initial snapshot. Registering `MongodbDataSource` avoids this: it re-reads the page by its `_id` range. Change events are not affected.
- **Replay of an initial snapshot page**: even with `MongodbDataSource`, a snapshot page replayed after a restart is read again from the collection by its `_id` range, so a document updated or deleted in between appears as it is now (or not at all). For `cdc` tables the change events that follow make the result correct. For `append` tables the change log then lacks the original snapshot row of such a document; run a full refresh of an `append` table if the pipeline failed during its initial snapshot.
- **Delete flow start**: the delete flow starts `delete_lookback_seconds` before its own first run. Both flows start in the same pipeline update, so the gap is normally seconds. If the very first update failed after the snapshot began and was retried more than `delete_lookback_seconds` later, deletes in between can be missed: run a full refresh in that case.
- **Long full reads with `auth_mode=aws_service_credential`**: `ingestion_type=snapshot` reads the whole collection with one cursor, using the temporary AWS keys it started with. If they expire before the read ends and the connection must be re-established, the read fails and the next attempt starts again from the first document. Such a read is safe while those keys are valid. Before a read starts, the connector replaces keys that have less than `aws_refresh_margin_seconds` (default 600 seconds) left, and Unity Catalog issues keys for at most about one hour. For larger collections use `cdc_with_deletes` or `cdc`, whose snapshot is read in pages that continue from the last `_id`.
- **Continuous mode latency**: a batch reads the changes up to the end event in its start offset, so a change made after the previous batch was planned is read one batch later, and after a quiet period the first poll that sees new changes returns an empty batch that sets this bound.
- **`updateLookup`**: an update row holds the document as it is when the change is read (see Best Practices for post-images).
- Views, time series collections and `system.*` collections cannot be ingested (no change stream).
- **Sharded collections**: rows are keyed by `_id`, but on a collection sharded by another key MongoDB only guarantees `_id` to be unique per shard. The connector therefore refuses sharded collections unless the table option `assume_unique_id=true` declares that `_id` is unique across the collection, for example when `_id` is the shard key, or when every `_id` is a driver-generated ObjectId (unique in practice, not enforced across shards). Connect through mongos: the snapshot query then merges the shards in `_id` order and the change stream merges them in cluster-time order. How a sharded collection is detected: through mongos (`hello` reports `isdbgrid`), the collection's entry in `config.collections`; without read access to the config database, the `sharded` field of `collStats` (deprecated, but `$collStats` does not report whether a collection is sharded). If neither is allowed, the connector cannot tell and reads the collection. Sharded clusters have not been tested with this connector yet.

## Table Configurations

### Source & Destination

These are set directly under each `table` object in the pipeline spec:

| Option | Required | Description |
|---|---|---|
| `source_table` | Yes | Collection name (or `<database>.<collection>`) |
| `destination_catalog` | No | Target catalog (defaults to pipeline's default) |
| `destination_schema` | No | Target schema (defaults to pipeline's default) |
| `destination_table` | No | Target table name (defaults to `source_table`). |

### Common `table_configuration` options

| Option | Required | Description |
|---|---|---|
| `scd_type` | No | `SCD_TYPE_1` (default) or `SCD_TYPE_2`. Only applicable to tables with CDC or SNAPSHOT ingestion mode; APPEND_ONLY tables do not support this option. |
| `primary_keys` | No | List of columns to override the connector's default primary keys |
| `sequence_by` | No | Column used to order records for SCD Type 2 change tracking |
| `cluster_by` | No | List of columns to cluster the destination Delta table by (Liquid Clustering). Consumed by the pipeline; not forwarded to the source. |

### MongoDB `table_configuration` options

| Option | Default | Description |
|---|---|---|
| `database` | connection `database` | Database of the collection. |
| `collection` | `source_table` | Collection to read. Use it when the collection name is not a plain identifier (multibyte characters, spaces, `-`, emoji): set `source_table` to an ASCII alias such as `customers` and `collection` to the real name such as `顧客`. The pipeline builds internal view names from `source_table`, and those must contain only ASCII letters, digits and underscores. |
| `ingestion_type` | `cdc_with_deletes` | See [Ingestion types](#ingestion-types). Changing it needs a full refresh. |
| `start_mode` | `snapshot` | `snapshot`: initial load, then changes. `latest`: only changes from now on. `timestamp`: changes from `start_at_operation_time`. |
| `start_at_operation_time` | | Epoch seconds, for `start_mode=timestamp`. Must be within the oplog window. |
| `full_document` | `updateLookup` | `updateLookup` reads the current document for each update. `required` uses post-images (needs `changeStreamPreAndPostImages` on the collection) and gives the document as of the update, failing when one is missing. `whenAvailable` uses post-images when they exist and otherwise the current document. |
| `document_format` | `variant` (`string` for `ingestion_type=snapshot`) | `variant` or `string` (JSON text). `ingestion_type=snapshot` needs `string`: the snapshot is applied by comparing whole rows, and VARIANT values cannot be compared. |
| `max_records_per_batch` | `10000` | Maximum rows per micro-batch. For change events it applies when a batch is planned: a batch planned before the option changed keeps its size when it is replayed. |
| `snapshot_batch_size` | `10000` | Documents per snapshot page. |
| `max_await_time_ms` | `1000` | How long one change stream poll waits for new events, at most `60000`. |
| `delete_lookback_seconds` | `86400` | How far back the delete flow starts on its first run. When the oplog is shorter, it starts at the oldest point the oplog still holds. |
| `idle_advance_seconds` | `300` | How often the resume token of a quiet collection is moved forward. `0` disables it. |
| `assume_unique_id` | `false` | Declare that `_id` is unique across a sharded collection (see [Limitations](#limitations)). Without it, sharded collections are refused. |

## Data Type Mapping

The document is kept whole in `document` as relaxed Extended JSON:

| BSON type | In `document` |
|---|---|
| String | JSON string (UTF-8 kept as is, including Japanese, emoji and combining characters) |
| Int32, Int64, Double | JSON number |
| Decimal128 | `{"$numberDecimal": "..."}` |
| ObjectId | `{"$oid": "..."}` |
| Date | `{"$date": "2024-01-01T00:00:00Z"}` |
| Binary | `{"$binary": {"base64": "...", "subType": "..."}}` |
| Timestamp, Regex, MinKey, MaxKey, ... | Their Extended JSON form |
| Embedded document, array | JSON object, array |

Field names and collection names may contain any Unicode characters; they are preserved.

## How to Run

### Step 1: Clone/Copy the Source Connector Code
Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the selected source connector code.

**Managed ingestion pipelines** (the CLI's default `create_pipeline`): checked end to end, with one table per pipeline: `cdc_with_deletes` (snapshot, then updates, deletes, a replace and inserts through the change stream; the table matched MongoDB) and `append` (every change event kept once), against a self-managed MongoDB 8.0 replica set; snapshot reads were also checked against Atlas. One platform issue to know about: currently the `connector_options` of the **last** table in the spec are applied to every table of the pipeline (seen on 2026-11-17: with an `append` table last, every table was created as `APPEND`). Until that is fixed, put tables that need different table options (`collection`, `ingestion_type`, ...) in separate pipelines, or use a workspace pipeline. A pipeline whose tables all use the same table options (or none) is not affected. PyMongo comes with the connector wheel; the connector answers the schema and table metadata without it, because managed ingestion asks for those in processes that do not have the pipeline's dependencies.

**`append` tables** work on every deployment path: a replayed batch returns the same change events. During the initial snapshot of a collection whose `_id` values are not increasing, the single-file path (`register(spark, "mongodb")`, which the CLI's generated `ingest.py` uses) has one more limitation; registering `MongodbDataSource` from the connector wheel avoids it (see [Limitations](#limitations)).

**Workspace pipelines** (`--use-workspace-pipeline`) apply table options per table:

```bash
community-connector create_pipeline mongodb my_mongodb_pipeline \
  -ps pipeline_spec.yaml -c main -t raw --use-workspace-pipeline
```

Then add `pymongo[aws]==4.19.0` (or another 4.x version) under the pipeline's **Environment → Dependencies** (`environment.dependencies`). Pin it with `==`: version ranges with a comma, such as `>=4.9,<5`, fail to install there. In a workspace pipeline the table options go under `table_configuration`, as in Step 2.

If a `collection` value or another option contains characters outside the Basic Multilingual Plane (for example emoji), check the generated `ingest.py`: the CLI writes them as JSON surrogate escapes (`"\ud83c\udf63"`), which Python reads as an invalid string, and the pipeline fails with a Py4J error. Replace the pair with the character itself or with `\U0001f363`.

### Step 2: Configure Your Pipeline

```json
{
  "pipeline_spec": {
    "connection_name": "mongodb_atlas",
    "object": [
      {
        "table": {
          "source_table": "orders",
          "table_configuration": {
            "database": "shop",
            "max_records_per_batch": "10000"
          }
        }
      },
      {
        "table": {
          "source_table": "order_history",
          "destination_table": "order_history_log",
          "table_configuration": {
            "database": "shop",
            "collection": "注文履歴",
            "ingestion_type": "append"
          }
        }
      }
    ]
  }
}
```

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start small**: begin with one or two collections and check the row counts against MongoDB.
- **Size the oplog**: the oplog window must exceed the longest planned stop of the pipeline. Check it with `rs.printReplicationInfo()`.
- **Use post-images for exact history**: with `updateLookup`, an update row holds the document as it is when the change is read, which may already include later changes. For an exact per-change history (`append` or `SCD_TYPE_2`), enable `changeStreamPreAndPostImages` on the collection and set `full_document=required`: the server then returns the document as of each update, and the pipeline stops instead of guessing if a post-image has expired. Keep post-images (`changeStreamOptions.preAndPostImages.expireAfterSeconds`) for longer than the pipeline may be stopped. `whenAvailable` is best effort: when a post-image is missing, the connector falls back to the current document.
- **Read the document**: use `document:field::type` (for example `document:customer.name::string`) or `variant_get` to project fields in downstream tables. For field names that are not plain identifiers (multibyte characters, spaces, `-`), use brackets or backquotes: `document:['名前']::string`, ``document:`名前`::string`` or `variant_get(document, '$.名前', 'string')`.

#### Troubleshooting

| Error | Cause and fix |
|---|---|
| `Change streams need a replica set or a sharded cluster` | The server is standalone. Convert it to a replica set, or use `ingestion_type=snapshot`. |
| `... is no longer in the oplog ...` | The pipeline was stopped longer than the oplog window. Run a full refresh of the table. |
| `... ended with a 'drop' event ...` | The collection was dropped or renamed. Run a full refresh after it is recreated. |
| `... not valid UTF-8 ...` | A string in MongoDB has invalid UTF-8 bytes. Fix the data or set `unicode_decode_error_handler=replace`. |
| `temporary-service-credentials ... HTTP 403 ... workspace-access` | Give the service principal the workspace-access entitlement. |
| `[INVALID_IDENTIFIER] The unquoted identifier source_...` | The `source_table` contains characters that cannot be part of a view name. Use an ASCII `source_table` and set `collection` to the real collection name. |
| `ServerSelectionTimeoutError` / TLS handshake errors | The compute cannot reach MongoDB. Check the IP access list and the network path. |
| `No module named 'pymongo'` | A workspace pipeline without `pymongo` in its environment. See Step 1. |
| Every table of a managed ingestion pipeline gets the same ingestion type or collection | The platform applies the last table's `connector_options` to all tables. See Step 1. |
| `ingestion_type=snapshot needs document_format=string` | `ingestion_type=snapshot` with `document_format=variant`: the snapshot is applied by comparing whole rows, and VARIANT values cannot be compared. Use `document_format=string` (the default for this ingestion type). |

## References

- [Change Streams](https://www.mongodb.com/docs/manual/changeStreams/)
- [Resume a Change Stream](https://www.mongodb.com/docs/manual/changeStreams/#resume-a-change-stream)
- [Change Streams with Document Pre- and Post-Images](https://www.mongodb.com/docs/manual/changeStreams/#change-streams-with-document-pre--and-post-images)
- [PyMongo: AWS IAM authentication](https://www.mongodb.com/docs/languages/python/pymongo-driver/current/security/authentication/aws-iam/)
- [Databricks: standard compute limitations](https://docs.databricks.com/aws/en/compute/standard-limitations)
- [Databricks: service credentials](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-services/use-service-credentials)
