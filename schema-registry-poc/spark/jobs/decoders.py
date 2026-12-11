"""One decoder per serialization format. Each takes the raw Kafka DataFrame and returns
a DataFrame with `schema_id` (if any), `partition`, `offset` and the row's columns.

| format              | topic prefix          | producer converter                       | registry lookup                          |
|---------------------|-----------------------|------------------------------------------|------------------------------------------|
| protobuf            | ccompat_protobuf      | Confluent ProtobufConverter              | /apis/ccompat/v7/schemas/ids/{id}        |
| json_schema         | ccompat_jsonschema    | Confluent JsonSchemaConverter            | /apis/ccompat/v7/schemas/ids/{id}        |
| avro                | apicurio_avro         | Apicurio AvroConverter (native)          | /apis/registry/v3/ids/contentIds/{id}    |
| avro_typed          | apicurio_avro_typed   | same, + time.precision.mode=connect,     | /apis/registry/v3/ids/contentIds/{id}    |
|                     |                       |   decimal.handling.mode=precise          |                                          |
| apicurio_json       | apicurio_json         | Apicurio ExtJsonConverter (native)       | /apis/registry/v3/ids/contentIds/{id}    |
| plain_json          | plain_json            | Kafka JsonConverter, schemas.enable=true | none: schema embedded in every message   |
| plain_json_noschema | plain_json_noschema   | Kafka JsonConverter, schemas.enable=false| none: schema inferred by Spark           |
"""
from __future__ import annotations

import json
import re
from functools import reduce

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql import types as T

from common import (apicurio_content_by_id, ccompat_schema_by_id, confluent_schema_id,
                    connect_schema_to_spark, distinct_ids, json_schema_to_spark,
                    protobuf_descriptor)

TOPIC_PREFIX = {
    "protobuf": "ccompat_protobuf",
    "protobuf_typed": "ccompat_protobuf_typed",
    "json_schema": "ccompat_jsonschema",
    "avro": "apicurio_avro",
    "avro_typed": "apicurio_avro_typed",
    "apicurio_json": "apicurio_json",
    "plain_json": "plain_json",
    "plain_json_noschema": "plain_json_noschema",
}

META = ["schema_id", "partition", "offset"]


def _union(frames: list[DataFrame]) -> DataFrame:
    # Different schema versions -> different columns; union them by name.
    return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), frames)


def _per_schema(framed: DataFrame, decode_one, verbose: bool, post=None) -> DataFrame:
    frames = []
    for sid in distinct_ids(framed):
        col, label = decode_one(sid)
        if verbose:
            print(f"  schema id {sid} -> {label}")
        df = framed.where(F.col("schema_id") == sid).select(*META, col.alias("r")).select(*META, "r.*")
        frames.append(post(sid, df) if post else df)
    return _union(frames)


# ------------------------------------------------------------------ protobuf well-known types
_DECIMAL_FIELD = re.compile(
    r"confluent\.type\.Decimal\s+(\w+)\s*=\s*\d+\s*\[(.*?)\];", re.S)
_DATE_FIELD = re.compile(r"google\.type\.Date\s+(\w+)\s*=")


def _param(block: str, key: str):
    m = re.search(r'value:\s*"(\d+)",\s*key:\s*"' + key + '"', block) or \
        re.search(r'key:\s*"' + key + r'",\s*value:\s*"(\d+)"', block)
    return int(m.group(1)) if m else None


def protobuf_typed_fixups(sid: int, df: DataFrame) -> DataFrame:
    """Turn Confluent's protobuf encodings of Connect logical types back into Spark types.

    confluent.type.Decimal {value: unscaled two's-complement big-endian bytes, precision, scale}
        -> decimal(p, s), with p/s taken from the field's (confluent.field_meta) params
    google.type.Date {year, month, day} -> date
    Handles unscaled values up to 8 bytes (conv() is 64-bit), i.e. up to ~18 digits.
    """
    src = ccompat_schema_by_id(sid)["schema"]
    for name, block in _DECIMAL_FIELD.findall(src):
        p, s = _param(block, "precision") or 38, _param(block, "scale") or 0
        h = F.hex(F.col(f"{name}.value"))
        unsigned = F.conv(h, 16, 10).cast("decimal(38,0)")
        span = F.pow(F.lit(2), F.length(F.col(f"{name}.value")) * 8).cast("decimal(38,0)")
        signed = F.when(F.substring(h, 1, 1).isin(*"89ABCDEF"), unsigned - span).otherwise(unsigned)
        scaled = (signed / F.pow(F.lit(10), F.lit(s)).cast("decimal(38,0)")).cast(f"decimal({p},{s})")
        df = df.withColumn(name, F.when(F.col(name).isNotNull(), scaled))
    for name in _DATE_FIELD.findall(src):
        c = F.col(name)
        df = df.withColumn(name, F.when(c.isNotNull(), F.make_date(c.year, c.month, c.day)))
    return df


# ------------------------------------------------------------------ registry-backed formats
def decode_protobuf(raw: DataFrame, verbose: bool = True) -> DataFrame:
    from pyspark.sql.protobuf.functions import from_protobuf

    # 0x00 | 4-byte id | message-index ([0] == single 0x00 byte) | protobuf
    framed = raw.select(
        "partition", "offset", confluent_schema_id().alias("schema_id"),
        F.substring("value", 6, 1).alias("msg_index"), F.expr("substring(value, 7)").alias("payload"),
    )
    if framed.where(F.hex("msg_index") != "00").limit(1).count():
        raise SystemExit("found a non-[0] protobuf message index; not handled by this demo")

    def one(sid):
        desc, message = protobuf_descriptor(sid)
        return from_protobuf("payload", message, binaryDescriptorSet=desc), f"message {message}"

    return _per_schema(framed, one, verbose, post=protobuf_typed_fixups)


def decode_json_schema(raw: DataFrame, verbose: bool = True) -> DataFrame:
    # 0x00 | 4-byte id | JSON text
    framed = raw.select(
        "partition", "offset", confluent_schema_id().alias("schema_id"),
        F.expr("substring(value, 6)").cast("string").alias("json"),
    )

    def one(sid):
        st = json_schema_to_spark(json.loads(ccompat_schema_by_id(sid)["schema"]))
        return F.from_json("json", st), st.simpleString()

    return _per_schema(framed, one, verbose)


def decode_avro(raw: DataFrame, verbose: bool = True) -> DataFrame:
    from pyspark.sql.avro.functions import from_avro

    # Apicurio 3 native Avro serde: 0x00 | 4-byte contentId | avro binary (same framing as Confluent)
    framed = raw.select(
        "partition", "offset", confluent_schema_id().alias("schema_id"),
        F.expr("substring(value, 6)").alias("payload"),
    )

    def one(sid):
        writer_schema = apicurio_content_by_id(sid)
        return from_avro("payload", writer_schema), f"avro record {json.loads(writer_schema).get('name')}"

    return _per_schema(framed, one, verbose)


def decode_apicurio_json(raw: DataFrame, verbose: bool = True) -> DataFrame:
    # {"schemaId": <contentId>, "payload": {...}}  (KCONNECT schema in the registry)
    framed = raw.select(
        "partition", "offset",
        F.get_json_object(F.col("value").cast("string"), "$.schemaId").cast("int").alias("schema_id"),
        F.col("value").cast("string").alias("json"),
    )

    def one(sid):
        payload = connect_schema_to_spark(json.loads(apicurio_content_by_id(sid)))
        env = T.StructType([T.StructField("schemaId", T.IntegerType()), T.StructField("payload", payload)])
        return F.from_json("json", env).getField("payload"), payload.simpleString()

    return _per_schema(framed, one, verbose)


# ------------------------------------------------------------------ no-registry baselines
def decode_plain_json(raw: DataFrame, verbose: bool = True) -> DataFrame:
    # {"schema": {...connect schema...}, "payload": {...}} -- schema repeated in every message.
    text = F.col("value").cast("string")
    framed = raw.select("partition", "offset", F.get_json_object(text, "$.schema").alias("schema_json"), text.alias("json"))
    # No ids: number the distinct embedded schemas ourselves.
    schemas = [r[0] for r in framed.select("schema_json").distinct().collect()]
    ids = {s: i + 1 for i, s in enumerate(sorted(schemas))}
    mapping = F.create_map(*[x for s, i in ids.items() for x in (F.lit(s), F.lit(i))])
    framed = framed.withColumn("schema_id", mapping[F.col("schema_json")])

    def one(sid):
        s = next(k for k, v in ids.items() if v == sid)
        payload = connect_schema_to_spark(json.loads(s))
        env = T.StructType([T.StructField("payload", payload)])
        return F.from_json("json", env).getField("payload"), f"embedded schema #{sid}"

    return _per_schema(framed, one, verbose)


def decode_plain_json_noschema(raw: DataFrame, verbose: bool = True) -> DataFrame:
    # Bare JSON rows: Spark has to infer the schema by scanning the data.
    spark = SparkSession.getActiveSession()
    framed = raw.select("partition", "offset", F.col("value").cast("string").alias("json"))
    inferred = spark.read.json(framed.select("json").rdd.map(lambda r: r[0])).schema
    if verbose:
        print(f"  inferred -> {inferred.simpleString()}")
    return framed.select(F.lit(None).cast("int").alias("schema_id"), "partition", "offset",
                         F.from_json("json", inferred).alias("r")).select(*META, "r.*")


DECODERS = {
    "protobuf": decode_protobuf,
    "protobuf_typed": decode_protobuf,
    "json_schema": decode_json_schema,
    "avro": decode_avro,
    "avro_typed": decode_avro,
    "apicurio_json": decode_apicurio_json,
    "plain_json": decode_plain_json,
    "plain_json_noschema": decode_plain_json_noschema,
}
