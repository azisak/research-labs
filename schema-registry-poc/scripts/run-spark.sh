#!/usr/bin/env bash
# Run a PySpark job from spark/jobs inside the spark container (local mode).
#   ./scripts/run-spark.sh read_topic.py protobuf [table]
# Set VERBOSE=1 to see Ivy dependency resolution and Spark logs.
set -euo pipefail
cd "$(dirname "$0")/.."
job=${1:?usage: run-spark.sh <job.py> [args...]}; shift
SPARK_VERSION=4.3.0

run() {
  docker compose exec -T spark /opt/spark/bin/spark-submit \
    --master 'local[*]' \
    --driver-memory "${SPARK_DRIVER_MEMORY:-6g}" \
    --packages "org.apache.spark:spark-sql-kafka-0-10_2.13:${SPARK_VERSION},org.apache.spark:spark-protobuf_2.13:${SPARK_VERSION},org.apache.spark:spark-avro_2.13:${SPARK_VERSION}" \
    --conf spark.jars.ivy=/home/spark/.ivy2 \
    --conf spark.ui.showConsoleProgress=false \
    "/opt/jobs/$job" "$@"
}

if [[ "${VERBOSE:-0}" == "1" ]]; then
  run "$@"
else
  # Hide Ivy/Spark startup chatter but keep errors and tracebacks.
  run "$@" 2> >(grep -vE 'Ivy|ivy|::|artifacts|dependency|resolving|retrieving|found |from central|downloading|SUCCESSFUL|confs:|^\s*\||^\s*-+\s*$|WARN|INFO|^\s*$' >&2)
fi
