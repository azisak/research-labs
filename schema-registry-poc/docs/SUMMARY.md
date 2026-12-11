# Message format and compression for Debezium CDC: summary

This document gives the results of the schema registry lab. The lab measures message formats and producer compression for one pipeline: Debezium reads PostgreSQL changes, Kafka stores the changes, and a Spark batch job reads the changes.

All numbers come from the lab. The lab ran on one Apple M5 computer (10 cores) in Docker with 12 GB of memory.

## 1. Recommendations

| Decision | Recommendation | Main reason |
|---|---|---|
| Message format | **Avro**, with Apicurio Registry | Smallest messages, fastest Spark decode, native Apicurio converter |
| Debezium type settings | `decimal.handling.mode=precise` and `time.precision.mode=connect` | Spark gets `decimal(12,2)` and `date` columns with no conversion code |
| Registry rule | Global `BACKWARD` compatibility rule | The rule stopped a breaking change before Kafka received a bad message |
| Producer compression | **zstd**, default level (3) | Smallest data on the broker; no loss of Debezium throughput |
| Topic compression | `compression.type=producer` (Kafka default) | The broker keeps the batches that the producer compressed |

## 2. Architecture

![End-to-end architecture](architecture-e2e.png)

The pipeline has two paths:

- **Data path.** Debezium reads the PostgreSQL write-ahead log (WAL). Debezium serializes each change as Avro, compresses the batches with zstd, and writes them to Kafka (Amazon MSK in AWS). The Spark batch job reads the topic and writes the analytics tables.
- **Schema path.** Debezium registers each schema in Apicurio Registry through the REST API. Each Kafka message holds only a schema ID. Spark gets the schema from the registry by that ID. The registry keeps its data in PostgreSQL (Amazon RDS in AWS).

The registry uses SQL storage, not Kafka storage. Thus, the registry needs no access to MSK.

The source file of the diagram is [architecture-e2e.html](architecture-e2e.html).

## 3. Message format

### 3.1 When to use each format

| Format | Use it when | Do not use it when |
|---|---|---|
| **Avro** | Spark, data lakes, or other analytics tools read the topic. This is the default choice. | Not applicable in this pipeline. |
| **Protobuf** | Other services already use Protobuf or gRPC contracts, or many languages need generated typed clients. | Only Spark reads the topic. Avro is faster and needs less code. |
| **JSON Schema** | People or simple tools must read the topic as text, or the volume is low. | The topic has high volume and Spark must decode it fast. |
| **JSON without a registry** | Do not use in production. | Always. A breaking change goes through to the consumers. |

### 3.2 Evidence

The lab ran one Debezium connector per format on the same 132,000 change events. Spark decoded 1,320,000 cached messages. The table gives the median of 5 runs.

| Format | Bytes per message (no compression) | MB on disk with zstd | Spark decode (million rows/s) | Breaking change |
|---|---|---|---|---|
| Avro, typed | 84 | 4.30 | 5.52 | Stopped at the producer |
| Avro | 88 | 4.50 | 4.63 | Stopped at the producer |
| Protobuf | 94 | 4.56 | 2.10 | Stopped at the producer |
| Protobuf, typed | 101 | 4.65 | 1.42 | Stopped at the producer |
| JSON Schema | 246 | 5.34 | 1.53 | Stopped at the producer |
| JSON, no schema | 241 | 5.31 | 0.89 | Spark changed the column type with no error |
| Apicurio ExtJSON | 267 | 5.46 | 0.76 | Spark job failed |
| Debezium default JSON (embedded schema) | 1,067 | 6.33 | 0.22 | Spark job failed |

Results:

- Avro is 2.8 times smaller than JSON Schema without compression. With zstd, the difference is only 18%.
- Avro decodes 2.2 times faster than Protobuf and 3.0 times faster than JSON Schema.
- Only typed Avro gives Spark native `date` and `decimal` columns. Typed Protobuf gives structs, and Spark needs 86 lines of conversion code. Avro needs 14 lines.
- The registry did not check Apicurio ExtJSON schemas. The breaking change went through to Spark.

### 3.3 Breaking change test

The test changed the `quantity` column from `int` to `varchar`. Then the test inserted the value `'two'`.

> **CAUTION:** A connector that the registry stops does not send more changes for that table. Before you change a column type, make a compatible change or update the consumers first.

> **CAUTION:** Do not revert the column type while the connector is stopped. Debezium then fails when it reads the stopped change again.

## 4. Producer compression

### 4.1 Recommendation

Use zstd for all Debezium connectors. Keep the default zstd level (3).

Use lz4 only if a producer uses all of its CPU. Do not use snappy. In the lab, snappy was not faster than lz4 and made larger messages than zstd.

> **CAUTION:** Do not change `compression.lz4.level` from its default (9). At level 9, Kafka uses the fast LZ4 compressor. At all other levels, Kafka uses the slow LZ4 HC compressor. In the lab, level 1 was 34% slower than level 9.

### 4.2 Evidence from the Debezium connector

The test set a different codec on the `pg-apicurio-avro` connector four times. For each codec, the test made 26,400 changes. Then the test read every batch from the broker log files.

| Codec | Bytes per message on disk | Change from no compression | Records per batch |
|---|---|---|---|
| none (Debezium default) | 294 | — | 55 |
| snappy | 63 | −79% | 115 |
| lz4 | 56 | −81% | 131 |
| **zstd** | **42** | **−86%** | 137 |

zstd is 25% smaller than lz4 and 33% smaller than snappy.

Debezium 3.x adds four `__debezium.context.*` headers to each message. Without compression, these headers are 64% of the bytes on disk. With zstd, a message is 42 bytes with the headers and 36 bytes without the headers.

> **NOTE:** If no consumer reads the context headers, you can set `extended.headers.enabled=false`. With zstd, this saves only 6 bytes for each message.

### 4.3 Evidence from the producer benchmark

A Java benchmark ran in the Kafka Connect container. The benchmark used the Kafka client and codec libraries of Debezium. The benchmark sent the real Avro and JSON Schema messages 20 times (2,640,000 messages for each run). The producer used the Kafka Connect defaults: `acks=all`, one request in flight, 16 KB batches, and `linger.ms=5`. The table gives the median of 3 runs.

| Codec | Avro: million messages/s | Avro: MB on disk | JSON Schema: million messages/s | JSON Schema: MB on disk |
|---|---|---|---|---|
| none | 1.13 | 278 | 0.62 | 720 |
| snappy | 1.47 | 128 | 1.16 | 177 |
| lz4 | 1.53 | 132 | 1.32 | 163 |
| zstd | 1.39 | 93 | 1.20 | 108 |

Results:

- All codecs send faster than no compression. The producer waits for the network, not the CPU. Compressed batches need fewer requests.
- zstd is 9% slower than lz4 with Debezium settings. zstd still sends more than 40 times the rate that one Debezium connector made in the lab (about 30,000 messages/s).
- With 256 KB batches, the CPU becomes the limit. Then zstd is 40% slower than lz4.
- For consumers, the decode speed of Avro was almost the same for all codecs. For JSON Schema, lz4 was 15% faster than zstd.

### 4.4 Procedure: set zstd compression

1. Make sure that the Kafka Connect worker has `connector.client.config.override.policy=All`. This value is the default in Kafka 3.0 and later.
2. Add this setting to each Debezium connector configuration:

   ```json
   "producer.override.compression.type": "zstd"
   ```

3. As an alternative to step 2, set `producer.compression.type=zstd` in the worker configuration. This setting applies to all connectors on the worker.
4. Make sure that the topic setting `compression.type` is `producer`.
5. Make a change in the source table.
6. Read the topic log with `kafka-dump-log.sh`. Make sure that each new batch shows `compresscodec: zstd`.

> **NOTE:** Kafka does not compress old batches again. Batches that Kafka received before the change stay uncompressed until the retention time ends.

## 5. Method and limits

- **Versions:** PostgreSQL 17, Debezium 3.7.1 (Kafka client 4.3.1), Apache Kafka 4.4.0, Apicurio Registry 3.4.0, Spark 4.3.0.
- **Data:** a generator made 100,000 inserts, 30,000 updates, and 2,000 deletes on one `orders` table. The data is random but realistic. It has random amounts and notes of 1 to 12 words.
- **Limits:** the lab used one table, one computer, and Spark in local mode. Speeds on EMR or Glue are different. The lab did not measure them.
- **Not measured:** broker CPU (the values had too much noise) and the CPU of the Debezium connector for each codec (one run for each codec).

## 6. Sources

- Apache Kafka, [KIP-390: Support Compression Level](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/97550583/KIP-390+Support+Compression+Level)
- Apache Kafka, [topic configuration](https://kafka.apache.org/39/configuration/topic-level-configs/)
- AWS, [Best practices for Apache Kafka clients (Amazon MSK)](https://docs.aws.amazon.com/msk/latest/developerguide/bestpractices-kafka-client.html)
- Confluent, [Apache Kafka message compression](https://www.confluent.io/blog/apache-kafka-message-compression)
- Careem, [Benchmarking Kafka compression](https://blog.careem.com/posts/benchmarking-kafka-compression-for-increased-performance-and-reduced-cost)
- IBM Developer, [Benefits of compression in Kafka messaging](https://developer.ibm.com/articles/benefits-compression-kafka-messaging/)
- Miro, [How we optimized our Kafka cluster](https://miro.com/articles/engineering/how-we-optimized-our-kafka-cluster/)

## 7. Files

| File | Content |
|---|---|
| [format-guide.html](format-guide.html) | Full guide with charts (open in a browser) |
| [architecture-e2e.html](architecture-e2e.html), [.svg](architecture-e2e.svg), [.png](architecture-e2e.png) | End-to-end architecture diagram |
| [benchmark-results.json](benchmark-results.json) | Format benchmark: sizes, codecs, decode speed |
| [breaking-change-results.json](breaking-change-results.json) | Breaking change test |
| [compression-results.jsonl](compression-results.jsonl) | Producer compression benchmark (72 runs) |
| [debezium-compression-results.json](debezium-compression-results.json) | Debezium connector test, headers on |
| [debezium-compression-noheaders.json](debezium-compression-noheaders.json) | Debezium connector test, headers off |
