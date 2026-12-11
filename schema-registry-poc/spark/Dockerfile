FROM apache/spark:4.3.0-python3

USER root
# grpcio-tools ships protoc (+ google/protobuf/*.proto) so the job can compile
# the .proto it fetches from the registry into a descriptor set for from_protobuf.
RUN pip install --no-cache-dir grpcio-tools==1.86.0 requests==2.34.2 googleapis-common-protos==1.76.0

# Confluent's ProtobufConverter can emit `import "confluent/meta.proto"` and other
# confluent/* types. Those files are not stored in the registry as references,
# so bundle them for protoc.
ARG CONFLUENT_VERSION=8.4.1
RUN set -eux; mkdir -p /opt/protos; \
    curl -fsSL -o /tmp/types.jar https://packages.confluent.io/maven/io/confluent/kafka-protobuf-types/${CONFLUENT_VERSION}/kafka-protobuf-types-${CONFLUENT_VERSION}.jar; \
    python3 -c "import zipfile; z=zipfile.ZipFile('/tmp/types.jar'); [z.extract(n,'/opt/protos') for n in z.namelist() if n.endswith('.proto')]"; \
    rm /tmp/types.jar; find /opt/protos -name '*.proto'

RUN mkdir -p /home/spark/.ivy2 && chown -R spark:spark /home/spark
USER spark
ENV HOME=/home/spark
