"""Compare every serialization format on the same CDC stream (one table).

For each topic it reports:
  - message count, average key/value bytes as stored in Kafka (uncompressed)
  - value bytes after gzip in 500-message batches (rough stand-in for Kafka batch compression)
  - time to decode + materialize every row in Spark (local mode, rough)
  - the Spark schema each format produced (type fidelity)

Usage: run-spark.sh compare_formats.py [table]   (default: orders)
"""
import gzip
import sys
import time

from pyspark.sql import functions as F

from common import read_topic_batch, spark_session
from decoders import DECODERS, TOPIC_PREFIX

table = sys.argv[1] if len(sys.argv) > 1 else "orders"
spark = spark_session(f"compare-formats-{table}")
BATCH = 500

stats, schemas = [], {}
for fmt, decode in DECODERS.items():
    topic = f"{TOPIC_PREFIX[fmt]}.inventory.{table}"
    raw = read_topic_batch(spark, topic).where(F.col("value").isNotNull()).cache()

    s = raw.agg(
        F.count("*").alias("n"),
        F.avg(F.length("key")).alias("key"),
        F.avg(F.length("value")).alias("value"),
        F.sum(F.length("value")).alias("total"),
    ).first()

    # Approximate batch compression: gzip consecutive values in groups of BATCH.
    values = [r[0] for r in raw.orderBy("partition", "offset").select("value").collect()]
    gz = sum(len(gzip.compress(b"".join(values[i:i + BATCH]))) for i in range(0, len(values), BATCH))

    t0 = time.perf_counter()
    decoded = decode(raw, verbose=False)
    decoded.write.format("noop").mode("overwrite").save()  # forces full decode
    secs = time.perf_counter() - t0

    schemas[fmt] = decoded.drop("schema_id", "partition", "offset").schema
    stats.append((fmt, s.n, s.key, s.value, s.total, gz, secs))
    raw.unpersist()

base = next(x for x in stats if x[0] == "plain_json")[3]
print(f"\n=== {table}: Kafka bytes per message, by format "
      f"(gzip = {BATCH}-msg batches; decode = local Spark, rough)\n")
print(f"{'format':<22}{'msgs':>8}{'key B':>8}{'value B':>9}{'vs plain_json':>15}{'value MB':>10}{'gzip KB':>9}{'decode s':>10}")
for fmt, n, k, v, total, gz, secs in sorted(stats, key=lambda x: x[3]):
    print(f"{fmt:<22}{n:>8}{k:>8.0f}{v:>9.0f}{v / base:>14.0%} {total / 1e6:>10.2f}{gz / 1e3:>9.0f}{secs:>10.1f}")

print(f"\n=== {table}: Spark column types each format produced\n")
cols = list(schemas["avro"].fieldNames())
print(f"{'column':<16}" + "".join(f"{f[:14]:<15}" for f in schemas))
for c in cols:
    row = []
    for st in schemas.values():
        row.append(st[c].dataType.simpleString() if c in st.fieldNames() else "-")
    print(f"{c:<16}" + "".join(f"{t[:14]:<15}" for t in row))
