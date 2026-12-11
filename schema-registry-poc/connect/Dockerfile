# Debezium Connect + Confluent Protobuf / JSON Schema converters.
#
# Debezium already bundles Apicurio's own converters (Avro, ExtJson) under
# /kafka/external_libs/apicurio, enabled with ENABLE_APICURIO_CONVERTERS=true.
# Apicurio has no Kafka Connect Protobuf converter, so for Protobuf we use
# Confluent's converter and point it at Apicurio's Confluent-compatible API.
FROM quay.io/debezium/connect:3.7.1.Final

ARG CONFLUENT_VERSION=8.4.1
ARG HUB=https://hub-downloads.confluent.io/api/plugins/confluentinc

RUN set -eux; cd /tmp; \
    for p in kafka-connect-protobuf-converter kafka-connect-json-schema-converter; do \
      curl -fsSL -o "$p.zip" "$HUB/$p/versions/$CONFLUENT_VERSION/confluentinc-$p-$CONFLUENT_VERSION.zip"; \
      mkdir -p "/kafka/connect/confluent-$p"; \
      unzip -q -j "$p.zip" "*/lib/*.jar" -d "/kafka/connect/confluent-$p"; \
      rm "$p.zip"; \
    done
