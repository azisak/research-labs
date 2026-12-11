"""Batch-read one Debezium topic and decode it with the matching registry lookup.

Usage: run-spark.sh read_topic.py <format> [table] [rows-to-show]
  format: protobuf | json_schema | avro | apicurio_json | plain_json | plain_json_noschema
  table : orders (default) | customers
"""
import sys

from pyspark.sql import functions as F

from common import read_topic_batch, spark_session
from decoders import DECODERS, TOPIC_PREFIX

fmt = sys.argv[1] if len(sys.argv) > 1 else "protobuf"
table = sys.argv[2] if len(sys.argv) > 2 else "orders"
show = int(sys.argv[3]) if len(sys.argv) > 3 else 20
if fmt not in DECODERS:
    raise SystemExit(f"unknown format {fmt!r}; choose one of {sorted(DECODERS)}")

topic = f"{TOPIC_PREFIX[fmt]}.inventory.{table}"
spark = spark_session(f"read-{fmt}-{table}")
raw = read_topic_batch(spark, topic).where(F.col("value").isNotNull())
print(f"\nTopic {topic}: {raw.count()} messages")

result = DECODERS[fmt](raw)
result.printSchema()
result.orderBy(F.col("offset").desc()).show(show, truncate=False)
