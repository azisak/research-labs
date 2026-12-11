"""Benchmark every serialization format on the same CDC events.

Only messages with Kafka timestamp >= since_ms are used (e.g. the "realistic" data run).
For each format it:
  1. measures key/value bytes as produced by Debezium (uncompressed),
  2. re-produces the exact same key/value bytes into bench.<format>.<codec> topics with each
     Kafka compression codec, so the on-disk size can be read from the broker afterwards
     (scripts/benchmark.sh does that part),
  3. times a full Spark decode (warm-up + N timed runs, median), input cached in memory.

Prints one line: RESULT_JSON:{...}

Usage: run-spark.sh benchmark_formats.py <since_ms> [table] [runs] [scale]
"""
import json
import os
import statistics
import sys
import time

from pyspark.sql import functions as F

from common import read_topic_batch, spark_session
from decoders import DECODERS, TOPIC_PREFIX

since_ms = int(sys.argv[1])
table = sys.argv[2] if len(sys.argv) > 2 else "orders"
runs = int(sys.argv[3]) if len(sys.argv) > 3 else 5
scale = int(sys.argv[4]) if len(sys.argv) > 4 else 10  # decode input = data repeated `scale` times
CODECS = ["none", "gzip", "snappy", "lz4", "zstd"]
# Typical tuned producer; Kafka Connect's default batch.size is 16 KB, linger 0.
PRODUCER = {"kafka.batch.size": "131072", "kafka.linger.ms": "50", "kafka.acks": "all"}

spark = spark_session(f"benchmark-{table}")
results = {"table": table, "since_ms": since_ms, "runs": runs, "scale": scale, "producer": PRODUCER, "formats": {}}

for fmt, decode in DECODERS.items():
    topic = f"{TOPIC_PREFIX[fmt]}.inventory.{table}"
    raw = (read_topic_batch(spark, topic)
           .where(F.col("value").isNotNull())
           .where(F.col("timestamp") >= F.timestamp_millis(F.lit(since_ms)))
           .select("key", "value", "partition", "offset", "timestamp")
           .cache())
    s = raw.agg(F.count("*").alias("n"), F.avg(F.length("key")).alias("k"),
                F.avg(F.length("value")).alias("v"), F.sum(F.length("value")).alias("vt"),
                F.sum(F.length("key")).alias("kt"),
                ((F.max("timestamp").cast("double") - F.min("timestamp").cast("double"))).alias("window")).first()

    # 2. same bytes, every codec -> real Kafka record batches on disk
    for codec in CODECS:
        w = raw.orderBy("partition", "offset").select("key", "value").write.format("kafka") \
            .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"]) \
            .option("topic", f"bench.{fmt}.{codec}") \
            .option("kafka.compression.type", codec)
        for k, v in PRODUCER.items():
            w = w.option(k, v)
        w.save()

    # 3. decode timing on `scale` copies of the data (cached), so per-run overhead matters less
    big = raw.select("key", "value", "partition", "offset")
    for _ in range(scale - 1):
        big = big.unionByName(raw.select("key", "value", "partition", "offset"))
    big = big.repartition(16).cache()
    rows = big.count()

    def run_once():
        t0 = time.perf_counter()
        decode(big, verbose=False).write.format("noop").mode("overwrite").save()
        return time.perf_counter() - t0

    run_once()  # warm-up: registry lookups, protoc, JIT
    times = [run_once() for _ in range(runs)]

    results["formats"][fmt] = {
        "topic": topic, "messages": s.n,
        "avg_key_bytes": s.k, "avg_value_bytes": s.v,
        "total_key_bytes": s.kt, "total_value_bytes": s.vt,
        "decode_seconds": times, "decode_median_s": statistics.median(times),
        "decode_rows": rows, "decode_rows_per_s": rows / statistics.median(times),
        "produce_window_s": s.window,
    }
    print(f"{fmt:<22} n={s.n} value={s.v:.0f}B produce window={s.window:.1f}s "
          f"decode {rows} rows median={statistics.median(times):.2f}s ({rows / statistics.median(times):,.0f} rows/s)", flush=True)
    big.unpersist()
    raw.unpersist()

print("RESULT_JSON:" + json.dumps(results))
