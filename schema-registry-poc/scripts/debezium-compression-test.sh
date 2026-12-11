#!/usr/bin/env bash
# Real Debezium test: run the pg-apicurio-avro connector with each producer compression codec
# (producer.override.compression.type), generate the same realistic change load, and measure what
# lands on the broker (bytes, batches, records per batch, codec) and the Connect worker's CPU.
#   ./scripts/debezium-compression-test.sh [changes=20000] [codecs="none snappy lz4 zstd"]
# The other connectors are paused during the test and resumed at the end; connector configs are
# restored from ./connectors. Writes docs/debezium-compression-results.json (or $OUT).
# EXTRA='{"extended.headers.enabled":"false"}' adds connector settings for the test.
set -euo pipefail
cd "$(dirname "$0")/.."
changes=${1:-20000}
codecs=${2:-"none snappy lz4 zstd"}
CONNECT=http://localhost:8083
NAME=pg-apicurio-avro
TOPIC=apicurio_avro.inventory.orders
LOGDIR=/tmp/kafka-logs/$TOPIC-0
dc() { docker compose exec -T "$@"; }
end_offset() { dc kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:29092 --topic "$TOPIC" | awk -F: '{s+=$3} END{print s}'; }
connect_cpu() { dc connect awk '/^usage_usec/{print $2}' /sys/fs/cgroup/cpu.stat; }
others=$(curl -fs $CONNECT/connectors | python3 -c "import json,sys;print(' '.join(c for c in json.load(sys.stdin) if c!='$NAME'))")

restore() {
  echo "Restoring connector configs and resuming paused connectors"
  ./scripts/register-connectors.sh >/dev/null
  for c in $others; do curl -fs -X PUT $CONNECT/connectors/$c/resume >/dev/null || true; done
}
trap restore EXIT

echo "Pausing other connectors: $others"
for c in $others; do curl -fs -X PUT $CONNECT/connectors/$c/pause >/dev/null; done

PARSE='
import json, re, sys
codec, start, end, c0, c1, t0, t1 = sys.argv[1:]
start, end = int(start), int(end)
bs = []
for line in sys.stdin:
    f = dict(re.findall(r"(\w+): (\S+)", line))
    if int(f["baseOffset"]) >= start:
        bs.append((int(f["count"]), int(f["size"]), f["compresscodec"]))
recs = sum(b[0] for b in bs); size = sum(b[1] for b in bs)
print(json.dumps({"codec": codec, "messages": end - start, "batched_records": recs, "batches": len(bs),
                  "records_per_batch": recs / len(bs), "bytes_on_disk": size, "bytes_per_message": size / recs,
                  "codecs_seen": sorted({b[2] for b in bs}), "connect_cpu_seconds": (int(c1) - int(c0)) / 1e6,
                  "wall_seconds": float(t1) - float(t0)}))
'
results=()
for codec in $codecs; do
  echo "== $codec"
  cfg=$(python3 -c "import json;c=json.load(open('connectors/$NAME.json'))['config'];c['producer.override.compression.type']='$codec';c.update(json.loads('${EXTRA:-{\}}'));print(json.dumps(c))")
  curl -fsS -X PUT -H 'Content-Type: application/json' --data "$cfg" $CONNECT/connectors/$NAME/config >/dev/null
  sleep 8
  until curl -fs $CONNECT/connectors/$NAME/status | grep -q '"tasks":\[{"id":0,"state":"RUNNING"'; do sleep 2; done
  start=$(end_offset); cpu0=$(connect_cpu); t0=$(python3 -c 'import time;print(time.time())')
  ./scripts/generate-changes.sh realistic "$changes" >/dev/null
  # wait until Debezium has caught up: offset stops moving for 6 s
  last=-1; while :; do cur=$(end_offset); [[ "$cur" == "$last" && "$cur" -gt "$start" ]] && break; last=$cur; sleep 6; done
  cpu1=$(connect_cpu); t1=$(python3 -c 'import time;print(time.time())')
  # read every batch written since $start straight from the broker's segment files
  r=$(dc kafka bash -c "/opt/kafka/bin/kafka-dump-log.sh --files \$(ls $LOGDIR/*.log | paste -sd,) 2>/dev/null | grep '^baseOffset'" |
      python3 -c "$PARSE" "$codec" "$start" "$cur" "$cpu0" "$cpu1" "$t0" "$t1")
  echo "$r"
  results+=("$r")
done
python3 -c "import json,sys;json.dump({'changes':int(sys.argv[1]),'connector':'$NAME','results':[json.loads(x) for x in sys.argv[2:]]},open('${OUT:-docs/debezium-compression-results.json}','w'),indent=2)" "$changes" "${results[@]}"
echo "Wrote ${OUT:-docs/debezium-compression-results.json}"
