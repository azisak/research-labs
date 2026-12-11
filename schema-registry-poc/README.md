# Schema Registry POC — Apicurio Registry

A local lab for **Postgres → Debezium → Kafka → Spark (batch)**, with **Apicurio Registry 3.x** as the schema registry.
It runs locally as a stand-in for the AWS target (RDS → MSK Connect → MSK → Spark).

**Results:** read [docs/SUMMARY.md](docs/SUMMARY.md) for the format and compression recommendations, the measured data, and the [end-to-end architecture](docs/architecture-e2e.png).

```
 ┌──────────┐  CDC   ┌──────────────────────┐ produce ┌───────┐ batch read ┌────────────┐
 │ source-db│ ─────▶ │ connect (Debezium)   │ ──────▶ │ kafka │ ─────────▶ │ spark jobs │
 │ Postgres │        │ + converters         │         └───────┘            └─────┬──────┘
 └──────────┘        └─────────┬────────────┘                                    │
                       register│schemas                               fetch schema│by id
                               ▼                                                  ▼
                     ┌───────────────────────────────┐   ┌─────────────┐
                     │ apicurio  (:8080)             │──▶│ registry-db │  (stand-in for RDS)
                     │  /apis/registry/v3  native    │   │ Postgres    │
                     │  /apis/ccompat/v7   Confluent │   └─────────────┘
                     └───────────────────────────────┘
```

| Component | Image | Port |
|---|---|---|
| Kafka (KRaft, 1 broker) | `apache/kafka:4.4.0` | 9092 |
| Source Postgres (`shop` DB, `inventory` schema) | `postgres:17` | 5432 |
| Apicurio Registry (SQL storage) | `apicurio/apicurio-registry:3.4.0` | 8080 |
| Apicurio UI | `apicurio/apicurio-registry-ui:3.4.0` | 8888 |
| Debezium Connect + Confluent converters | built from `quay.io/debezium/connect:3.7.1.Final` | 8083 |
| Kafka UI (browse topics/schemas) | `ghcr.io/kafbat/kafka-ui` | 8090 |
| Spark (local mode, PySpark) | built from `apache/spark:4.3.0-python3` | – |

## Eight serialization paths, side by side

The same two tables (`customers`, `orders`) are captured by eight connectors. Each connector has its own topic prefix and a matching `<format>` name for the Spark reader:

| Spark `<format>` | Connector | Topic prefix | Converter | Registry API | Wire format | Artifact type |
|---|---|---|---|---|---|---|
| `protobuf` | `pg-ccompat-protobuf` | `ccompat_protobuf.` | Confluent `ProtobufConverter` | `/apis/ccompat/v7` | `0x00` + 4-byte id + msg-index `0x00` + protobuf | `PROTOBUF` |
| `avro` | `pg-apicurio-avro` | `apicurio_avro.` | Apicurio `AvroConverter` (native) | `/apis/registry/v3` | `0x00` + 4-byte contentId + avro binary | `AVRO` |
| `json_schema` | `pg-ccompat-jsonschema` | `ccompat_jsonschema.` | Confluent `JsonSchemaConverter` | `/apis/ccompat/v7` | `0x00` + 4-byte id + JSON | `JSON` (JSON Schema) |
| `apicurio_json` | `pg-apicurio-json` | `apicurio_json.` | Apicurio `ExtJsonConverter` (native) | `/apis/registry/v3` | plain JSON text: `{"schemaId": N, "payload": {...}}` | `KCONNECT` |
| `plain_json` | `pg-plain-json` | `plain_json.` | Kafka `JsonConverter`, `schemas.enable=true` | none | `{"schema": {...}, "payload": {...}}` in **every** message | – |
| `plain_json_noschema` | `pg-plain-json-noschema` | `plain_json_noschema.` | Kafka `JsonConverter`, `schemas.enable=false` | none | bare JSON row | – |
| `avro_typed` | `pg-apicurio-avro-typed` | `apicurio_avro_typed.` | same as `avro`, plus typed settings (below) | `/apis/registry/v3` | same as `avro` | `AVRO` |
| `protobuf_typed` | `pg-ccompat-protobuf-typed` | `ccompat_protobuf_typed.` | same as `protobuf`, plus typed settings (below) | `/apis/ccompat/v7` | same as `protobuf` | `PROTOBUF` |

`plain_json` and `plain_json_noschema` use no registry and are there as baselines.

The two `_typed` connectors add `time.precision.mode=connect` and `decimal.handling.mode=precise`, so dates and decimals reach Spark as real `date` and `decimal` types. See [Typed dates and decimals](#typed-dates-and-decimals). The other connectors use `decimal.handling.mode=double` and Debezium's default time types.

All connectors use the `ExtractNewRecordState` transform: rows are flattened, with `__op`, `__source_ts_ms`, `__source_lsn` and `__deleted` added.

All connectors set `producer.override.compression.type=zstd`. Debezium's default is no compression. On the real connector, zstd cut the bytes on disk from 294 to 42 per message. See section 6 of the [format guide](docs/format-guide.html). Topics written before this change still hold uncompressed batches.

## Run it

```bash
docker compose up -d --build --wait
```

```bash
./scripts/register-connectors.sh
```

```bash
./scripts/generate-changes.sh
```

Read one topic. Replace `protobuf` with any format from the table above:

```bash
./scripts/run-spark.sh read_topic.py protobuf orders
```

The table name is optional (`orders` by default, or `customers`). The first Spark run downloads `spark-sql-kafka`, `spark-protobuf` and `spark-avro` into a cached volume.

Compare all formats on the same data. First insert enough rows, then run the comparison job:

```bash
./scripts/generate-changes.sh bulk 20000
```

```bash
./scripts/run-spark.sh compare_formats.py orders
```

Schema evolution demo: add a column, write rows, and re-run any reader. You'll see two schema ids, and the old rows get `channel = NULL`:

```bash
./scripts/generate-changes.sh evolve
```

See the wire bytes of each topic:

```bash
./scripts/run-spark.sh inspect_raw.py
```

Browse: Apicurio UI <http://localhost:8888>, Kafka UI <http://localhost:8090>, registry API <http://localhost:8080/apis/registry/v3/search/artifacts>.

Tear down (drops all data):

```bash
docker compose down -v
```

## How the Spark side works

There is one decoder per format in [spark/jobs/decoders.py](spark/jobs/decoders.py), with shared helpers in [spark/jobs/common.py](spark/jobs/common.py). The registry-backed decoders follow the same pattern:

1. `spark.read.format("kafka")` with `startingOffsets=earliest` / `endingOffsets=latest`. This is a **batch** read.
2. Pull the schema id out of each message: bytes 2–5 for Confluent framing, or `$.schemaId` for ExtJson.
3. For each **distinct** id, fetch the schema once from Apicurio:
   - Protobuf: `GET /apis/ccompat/v7/schemas/ids/{id}`, compiled with `protoc` (from `grpcio-tools`) into a descriptor set, then `from_protobuf(..., binaryDescriptorSet=...)`.
   - JSON Schema: same endpoint, converted to a Spark `StructType`, then `from_json`.
   - Avro: `GET /apis/registry/v3/ids/contentIds/{id}` returns the writer schema, which goes straight into `from_avro`.
   - ExtJson: `GET /apis/registry/v3/ids/contentIds/{id}` returns a Kafka Connect schema, which is converted to a `StructType`, then `from_json`.
4. Decode each id group with its own schema and combine them with `unionByName(allowMissingColumns=True)`, so mixed schema versions in one batch work.

## Format guide (HTML)

[docs/format-guide.html](docs/format-guide.html) says when to use JSON, Avro or Protobuf. It's backed by a benchmark on 132,000 realistic CDC events per format: sizes with every Kafka compression codec, Spark decode speed, and a breaking schema change test. To regenerate it:

```bash
./scripts/generate-changes.sh realistic 100000
```

```bash
./scripts/benchmark.sh <start-epoch-ms> orders 5 10
```

```bash
python3 scripts/build_report.py
```

The compression section (lz4 vs snappy vs zstd) comes from two more scripts. The first replays real messages through Debezium's own Kafka client and codecs in the Connect container. The second switches the real `pg-apicurio-avro` connector between codecs, pausing the other connectors while it runs:

```bash
./scripts/compression-bench.sh <start-epoch-ms> 3 20
```

```bash
./scripts/debezium-compression-test.sh 20000
```

## Format comparison: JSON vs Avro vs Protobuf

Measured with `compare_formats.py` on the `orders` topic, about 20,000 CDC events per format (mostly bulk inserts from `generate-changes.sh bulk`):

| Format | Avg value bytes | vs plain JSON | Avg key bytes | After gzip (500-msg batches) | Needs registry |
|---|---:|---:|---:|---:|---|
| Avro, typed | 62 | 6% | 8 | 207 KB* | yes |
| Avro (Apicurio native) | 67 | 6% | 8 | 299 KB | yes |
| Protobuf (ccompat) | 73 | 7% | 9 | 305 KB | yes |
| Protobuf, typed | 80 | 8% | 9 | 216 KB* | yes |
| JSON, no schema | 217 | 21% | 11 | 299 KB | no (schema inferred) |
| JSON Schema (ccompat) | 222 | 21% | 16 | 301 KB | yes |
| Apicurio ExtJson | 243 | 23% | 36 | 306 KB | yes |
| JSON + embedded schema | 1,043 | 100% | 178 | 471 KB | no |

\* The typed connectors were added after the bulk insert, so their topics hold one snapshot instead of the change history. Every row then has the same `__source_lsn` and `__source_ts_ms`, which compresses better. Their gzip figures are **not** comparable with the others; the uncompressed sizes are. Typed Avro is smaller because a `decimal(12,2)` takes 2–6 bytes instead of an 8-byte double. Typed Protobuf is bigger because each decimal also carries its precision and scale.

What the numbers say:
- **Uncompressed, Avro and Protobuf are about 3× smaller than registry-backed JSON**, and about 15× smaller than Debezium's default JSON with an embedded schema.
- **After batch compression, all registry-backed formats ended up about the same size, around 300 KB.** Only the embedded-schema JSON stayed bigger, by about 60%. The bulk rows are synthetic and very repetitive, which flatters compression, so real data will show a bigger gap. Still, with compression on (zstd/lz4/gzip at the producer or on MSK), storage and network size alone is a weak reason to choose a format.
- Decode time in local Spark was under a second for every format at this volume, which is too small to rank them.

What separates them beyond size (observed in this lab):

| | Avro | Protobuf | JSON Schema | No-registry JSON |
|---|---|---|---|---|
| Spark decode | built-in `from_avro`: writer schema from the registry, used as is | built-in `from_protobuf`, but you must compile the `.proto` into a descriptor (`protoc`) first | `from_json` + a JSON Schema → `StructType` mapping you write yourself | `from_json` with embedded schema, or infer by scanning the data |
| Apicurio support for Debezium | **native converter** (bundled in the Debezium image) | no Apicurio converter; Confluent converter via ccompat API | Confluent converter via ccompat (Apicurio's native ExtJson is a different, non-standard format) | – |
| Type fidelity | exact ints; with the typed settings, **`date` and `decimal(p,s)` arrive in Spark directly** | exact ints; with the typed settings, dates and decimals arrive as **structs you must convert** (see below) | exact ints via `connect.type`; Debezium type names kept as `title` | inferred: every integer becomes `bigint`, columns get alphabetical order, and an all-null column has no type |
| Schema evolution in this lab | new version registered; old and new rows decoded together | same | same | embedded: works but costs ~1 KB per message; inferred: silently changes with the data |
| Human-readable on the topic | no | no | yes | yes |
| Ecosystem | the Kafka/Debezium default; Spark, Flink and Iceberg all read it natively | strongest outside Kafka (gRPC, typed services) | widest tool reach, slowest and largest | – |

**Recommendation for Debezium → Kafka → Spark with Apicurio: Avro, with the typed settings.** It is the only one of the three with a native Apicurio converter for Debezium. Spark reads it with a built-in function and the registry schema as is. With `time.precision.mode=connect` and `decimal.handling.mode=precise`, dates and money arrive as real Spark `date` and `decimal` columns with no conversion code.

Pick Protobuf if the same topics feed services that already use Protobuf. If you do, build the descriptor and type-conversion steps into the Spark job, as this lab does. Pick JSON Schema when people need to read topics directly. Avoid both no-registry JSON baselines for anything beyond debugging.

### Typed dates and decimals

Settings on the `_typed` connectors: `time.precision.mode=connect` and `decimal.handling.mode=precise`.

What Spark receives for `orders`, a `NUMERIC(12,2)` column and a `DATE` column:

| Column | Default settings (all formats) | Avro, typed | Protobuf, typed |
|---|---|---|---|
| `amount NUMERIC(12,2)` | `double` (with `decimal.handling.mode=double`) | `decimal(12,2)` | struct `{value: binary, precision, scale}` (`confluent.type.Decimal`) |
| `order_date DATE` | `int` (days since epoch) | `date` | struct `{year, month, day}` (`google.type.Date`) |
| `created_at TIMESTAMPTZ` (customers) | ISO-8601 `string` | ISO-8601 `string` | ISO-8601 `string` |

- **Avro:** the registry schema gets real logical types (`"logicalType": "decimal", "precision": 12, "scale": 2` and `"logicalType": "date"`), and `from_avro` maps them to Spark types by itself.
- **Protobuf needed three extra pieces of work in Spark:**
  1. The schema imports `google/type/date.proto`, so the Spark image needs `googleapis-common-protos` for `protoc`.
  2. The schema text uses `(confluent.field_meta)` options but never imports `confluent/meta.proto`. Confluent's own parser adds that import implicitly; `protoc` fails without it, so the job adds the import itself.
  3. Decimals arrive as an unscaled two's-complement byte array. `protobuf_typed_fixups` in [decoders.py](spark/jobs/decoders.py) converts them to `decimal(p,s)`, reading precision and scale from the field options, and converts the date struct with `make_date`. The struct's own `precision` is per value (e.g. 5 for `204.53`), not the column's 12.
- **Verified:** [check_typed.py](spark/jobs/check_typed.py) joined typed Avro and typed Protobuf on `id`. All 20,011 rows matched on `amount` and `order_date`, including the edge cases `-128.00`, `-0.01`, `0.00` and `±9999999999.99`.
- **`TIMESTAMPTZ` stays a string in every mode.** Debezium always sends time-zoned timestamps as ISO-8601 text (`io.debezium.time.ZonedTimestamp`), so convert them in Spark with `to_timestamp`. Only `DATE`, `TIME` and `TIMESTAMP` without time zone are affected by `time.precision.mode`, and this lab only tested `DATE`.
- **Limits of the Protobuf decimal conversion:** it uses Spark's 64-bit `conv`, so it handles unscaled values up to 8 bytes (about 18 digits). Wider `NUMERIC` columns would need another approach.

## Findings so far

- **Apicurio has no Kafka Connect Protobuf converter.** Debezium 3.7.1 bundles Apicurio 3.2.5 converters for Avro and ExtJson only. For Protobuf, the working route is Confluent's `ProtobufConverter` pointed at Apicurio's Confluent-compatible API (`/apis/ccompat/v7`).
- **The ccompat topics are byte-for-byte Confluent format.** The Spark readers for them would work unchanged against Confluent Schema Registry: only the URL changes. That makes the Apicurio-vs-Confluent comparison cheap.
- **Apicurio's native JSON (`ExtJsonConverter`) is not JSON Schema.** It stores the Kafka Connect schema (`KCONNECT` artifact) and wraps each message as `{"schemaId", "payload"}`. It's readable, but only Apicurio-aware consumers understand it. If you want JSON, prefer the JSON Schema-via-ccompat path.
- **IDs:** native `schemaId` resolves through `/ids/contentIds/{id}`, and ccompat ids through `/ccompat/v7/schemas/ids/{id}`. In this fresh registry, globalId equals contentId for every version, so the lab doesn't distinguish them. Always resolve through the API that matches the producer.
- **New schemas are auto-registered** as new artifact versions when a column is added. No compatibility rule exists by default. Set one (tested; it also shows up as `BACKWARD` in `GET /apis/ccompat/v7/config`):
  ```bash
  curl -X POST -H 'Content-Type: application/json' localhost:8080/apis/registry/v3/admin/rules -d '{"ruleType":"COMPATIBILITY","config":"BACKWARD"}'
  ```
- **Debezium type mapping notes:**
  - The non-typed connectors use `decimal.handling.mode=double`, which can lose precision for money. The `_typed` connectors show the precise alternative.
  - With default time settings, `DATE` arrives as days since epoch (int). Convert with `date_add('1970-01-01', order_date)`, or use the typed settings.
  - `TIMESTAMPTZ` arrives as an ISO-8601 string in every mode.
- The Spark image bundles Confluent's `confluent/*.proto` files and Google's `google/type/*.proto` files (from `googleapis-common-protos`), because the Protobuf converter imports them for some types.
- In Apicurio 3.4.0, `/health/ready` returns 404, so the compose health check uses `/apis/registry/v3/system/info`.

## Moving to AWS MSK (notes)

- Apicurio with SQL storage on RDS **never connects to MSK**, so no MSK auth is needed for the registry. Run it on ECS or EKS in the MSK VPC.
- Debezium on MSK Connect: zip the Debezium Postgres connector together with the Confluent converter jars ([connect/Dockerfile](connect/Dockerfile) shows which ones) as a custom plugin.
- Spark: only `kafka.bootstrap.servers` and the auth options change, for example IAM: `kafka.security.protocol=SASL_SSL`, `kafka.sasl.mechanism=AWS_MSK_IAM`, plus the `aws-msk-iam-auth` jar.

## Possible next steps

- Add Confluent Schema Registry as a second registry and run the same ccompat connectors and readers against it.
- Track offsets between batch runs (store per-partition end offsets and pass them as `startingOffsets` JSON).
- Test `TIMESTAMP` (without time zone) and `TIME` columns with the typed settings.
- Try Apicurio auth (OIDC/Keycloak) for the registry.
