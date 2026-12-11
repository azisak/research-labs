"""Shared helpers for the Spark batch readers: Kafka batch read + Apicurio lookups."""
from __future__ import annotations

import json
import os
import tempfile
from functools import lru_cache

import requests
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql import types as T

APICURIO_URL = os.environ.get("APICURIO_URL", "http://apicurio:8080")
CCOMPAT_URL = f"{APICURIO_URL}/apis/ccompat/v7"
REGISTRY_V3_URL = f"{APICURIO_URL}/apis/registry/v3"


def spark_session(app: str) -> SparkSession:
    spark = SparkSession.builder.appName(app).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_topic_batch(spark: SparkSession, topic: str) -> DataFrame:
    """Batch (not streaming) read of everything currently in the topic.

    In a real job you would persist the last processed offsets per partition and
    pass them as startingOffsets (JSON) on the next run.
    """
    return (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )


def confluent_schema_id(col: str = "value"):
    """Bytes 2..5 of the Confluent wire format = big-endian schema id."""
    return F.conv(F.hex(F.substring(col, 2, 4)), 16, 10).cast("int")


# --------------------------------------------------------------------- registry lookups
@lru_cache(maxsize=None)
def ccompat_schema_by_id(schema_id: int) -> dict:
    """Confluent-compatible API: GET /schemas/ids/{id} -> {schema, schemaType, references}."""
    r = requests.get(f"{CCOMPAT_URL}/schemas/ids/{schema_id}", timeout=10)
    r.raise_for_status()
    return r.json()


@lru_cache(maxsize=None)
def apicurio_content_by_id(content_id: int) -> str:
    """Apicurio native API v3: GET /ids/contentIds/{id} -> raw schema content."""
    r = requests.get(f"{REGISTRY_V3_URL}/ids/contentIds/{content_id}", timeout=10)
    r.raise_for_status()
    return r.text


def distinct_ids(df: DataFrame, col: str = "schema_id") -> list[int]:
    return sorted(r[0] for r in df.select(col).distinct().collect() if r[0] is not None)


# --------------------------------------------------------------------- protobuf
def protobuf_descriptor(schema_id: int) -> tuple[bytes, str]:
    """Fetch a .proto from the registry and compile it into a FileDescriptorSet.

    Returns (descriptor_set_bytes, fully_qualified_name_of_first_message).
    The Confluent converter writes message-index [0] (= first message in the file),
    which is the only case these jobs handle.
    """
    from grpc_tools import protoc
    import grpc_tools

    info = ccompat_schema_by_id(schema_id)
    if info.get("references"):
        raise NotImplementedError(f"schema {schema_id} has references: {info['references']}")
    proto_src = info["schema"]
    # The Confluent converter uses (confluent.field_meta) options (e.g. decimal precision/scale)
    # without importing their definition; Confluent's own parser adds it implicitly, protoc does not.
    meta_import = 'import "confluent/meta.proto";'
    if "(confluent." in proto_src and meta_import not in proto_src:
        lines = proto_src.splitlines()
        at = next(i for i, l in enumerate(lines) if l.startswith("package ")) + 1
        proto_src = "\n".join(lines[:at] + [meta_import] + lines[at:])

    with tempfile.TemporaryDirectory() as d:
        src = os.path.join(d, f"schema_{schema_id}.proto")
        out = os.path.join(d, "out.desc")
        with open(src, "w") as fh:
            fh.write(proto_src)
        well_known = os.path.join(os.path.dirname(grpc_tools.__file__), "_proto")
        # google/type/*.proto (Date, TimeOfDay, ...) from googleapis-common-protos,
        # used by the Confluent converter for Connect Date/Time logical types.
        import google.type
        googleapis = os.path.dirname(os.path.dirname(list(google.type.__path__)[0]))
        rc = protoc.main([
            "protoc", f"-I{d}", "-I/opt/protos", f"-I{well_known}", f"-I{googleapis}",
            "--include_imports", f"--descriptor_set_out={out}", src,
        ])
        if rc != 0:
            raise RuntimeError(f"protoc failed for schema id {schema_id}:\n{proto_src}")
        desc = open(out, "rb").read()

    from google.protobuf import descriptor_pb2
    fds = descriptor_pb2.FileDescriptorSet.FromString(desc)
    target = next(f for f in fds.file if f.name.endswith(f"schema_{schema_id}.proto"))
    message = f"{target.package}.{target.message_type[0].name}" if target.package else target.message_type[0].name
    return desc, message


# --------------------------------------------------------------------- JSON Schema -> Spark
_CONNECT_INT = {"int8": T.ByteType(), "int16": T.ShortType(), "int32": T.IntegerType(), "int64": T.LongType()}


def json_schema_to_spark(node: dict) -> T.DataType:
    """Minimal JSON Schema -> Spark type, enough for Debezium/Confluent output."""
    if "oneOf" in node:  # Confluent encodes optional fields as oneOf [null, X]
        non_null = [s for s in node["oneOf"] if s.get("type") != "null"]
        return json_schema_to_spark(non_null[0]) if len(non_null) == 1 else T.StringType()
    t = node.get("type")
    if t == "object":
        props = node.get("properties", {})
        ordered = sorted(props.items(), key=lambda kv: kv[1].get("connect.index", 0))
        return T.StructType([T.StructField(k, json_schema_to_spark(v), True) for k, v in ordered])
    if t == "array":
        return T.ArrayType(json_schema_to_spark(node.get("items", {})))
    if t == "integer":
        return _CONNECT_INT.get(node.get("connect.type"), T.LongType())
    if t == "number":
        return T.FloatType() if node.get("connect.type") == "float32" else T.DoubleType()
    if t == "boolean":
        return T.BooleanType()
    return T.StringType()


# --------------------------------------------------------------------- Kafka Connect schema -> Spark
def connect_schema_to_spark(node: dict) -> T.DataType:
    """Kafka Connect JSON schema (Apicurio artifact type KCONNECT) -> Spark type."""
    t = node["type"]
    if t == "struct":
        return T.StructType([
            T.StructField(f["field"], connect_schema_to_spark(f), f.get("optional", True))
            for f in node["fields"]
        ])
    if t == "array":
        return T.ArrayType(connect_schema_to_spark(node["items"]))
    if t == "map":
        return T.MapType(connect_schema_to_spark(node["keys"]), connect_schema_to_spark(node["values"]))
    return {
        **_CONNECT_INT,
        "float32": T.FloatType(), "float": T.FloatType(),
        "float64": T.DoubleType(), "double": T.DoubleType(),
        "boolean": T.BooleanType(), "string": T.StringType(),
        "bytes": T.StringType(),  # base64 text in JSON
    }[t]


def parse_json(text: str) -> dict:
    return json.loads(text)
