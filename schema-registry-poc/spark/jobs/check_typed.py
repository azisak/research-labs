"""Check that typed Protobuf (after fixups) and typed Avro decode to identical values."""
from pyspark.sql import functions as F
from common import read_topic_batch, spark_session
from decoders import DECODERS, TOPIC_PREFIX

spark = spark_session("check-typed")
dfs = {}
for fmt in ("avro_typed", "protobuf_typed"):
    raw = read_topic_batch(spark, f"{TOPIC_PREFIX[fmt]}.inventory.orders").where(F.col("value").isNotNull())
    dfs[fmt] = DECODERS[fmt](raw, verbose=False).select("id", "__op", "__source_lsn", "amount", "order_date")
    print(fmt, dict(dfs[fmt].dtypes))
a, p = dfs["avro_typed"].alias("a"), dfs["protobuf_typed"].alias("p")
j = a.join(p, ["id"], "full_outer")  # both topics are snapshots: one row per id
print("rows avro/protobuf/joined:", a.count(), p.count(), j.count())
print("mismatches:", j.where(~(F.col("a.amount").eqNullSafe(F.col("p.amount")) & F.col("a.order_date").eqNullSafe(F.col("p.order_date")))).count())
print("min/max amount:", p.agg(F.min("amount"), F.max("amount")).first())
# Edge-case rows (negative, zero, max precision) if you inserted them; see README.
for name, df in (("protobuf_typed", p), ("avro_typed", a)):
    print(name)
    df.where("id >= 900001").orderBy("id").show()
