"""Show what is actually on the wire for each topic: headers + first bytes of the value.

Usage: run-spark.sh inspect_raw.py [topic-pattern]
"""
import os
import sys

from pyspark.sql import SparkSession, functions as F

pattern = sys.argv[1] if len(sys.argv) > 1 else r"(apicurio_json|ccompat_.*)\.inventory\.orders"
spark = SparkSession.builder.appName("inspect-raw").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
    .option("subscribePattern", pattern)
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .option("includeHeaders", "true")
    .load()
)

rows = (
    df.where("offset = 0")
    .select(
        "topic",
        F.expr("transform(filter(headers, h -> h.key like 'apicurio%'), h -> h.key)").alias("apicurio_headers"),
        F.hex(F.substring("value", 1, 12)).alias("value_first_12_bytes_hex"),
        F.substring(F.col("value").cast("string"), 1, 160).alias("value_as_text"),
    )
    .orderBy("topic")
    .collect()
)
for r in rows:
    print(f"\n=== {r.topic}")
    print(f"apicurio headers : {r.apicurio_headers}")
    print(f"first 12 bytes   : {r.value_first_12_bytes_hex}")
    print(f"as text          : {r.value_as_text!r}")
