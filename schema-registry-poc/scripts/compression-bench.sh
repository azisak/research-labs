#!/usr/bin/env bash
# Producer compression benchmark on real CDC messages, using Debezium's own Kafka client and codec jars.
#   ./scripts/compression-bench.sh <since_ms> [runs=3] [repeat=5] [formats="apicurio_avro ccompat_jsonschema"]
# For each format x batching profile x codec: produce the real records (repeated <repeat> times) with
# Kafka Connect's producer defaults, read broker CPU before/after, read the size on disk, consume them back.
# Writes docs/compression-results.json.
set -euo pipefail
cd "$(dirname "$0")/.."
since=${1:?usage: compression-bench.sh <since_ms> [runs] [repeat] [formats]}
runs=${2:-3}
repeat=${3:-5}
formats=${4:-"apicurio_avro ccompat_jsonschema"}
# codec:level  ("-" = Kafka's default level: lz4 9, zstd 3; snappy has no level)
codecs=${CODECS:-"none:- snappy:- lz4:- lz4:1 zstd:- zstd:1"}
# name:batch.size:linger.ms  (connect = Kafka Connect defaults seen in the worker log)
profiles=${PROFILES:-"connect:16384:5 large:262144:50"}

BS=kafka:29092
dc() { docker compose exec -T "$@"; }
kt() { dc kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 "$@" >/dev/null 2>&1 || true; }
bench() { dc connect java -Xmx2g -cp "/tmp/bench/classes:/kafka/libs/*" Bench "$@" 2>/dev/null | grep '^RESULT ' | sed 's/^RESULT //'; }
broker_cpu() { dc kafka awk '/^usage_usec/{print $2}' /sys/fs/cgroup/cpu.stat; }

echo "Compiling Bench.java in the connect container"
dc connect mkdir -p /tmp/bench/classes
docker compose cp bench/Bench.java connect:/tmp/bench/Bench.java >/dev/null 2>&1
dc connect bash -c 'cd /tmp/bench && java -m jdk.compiler/com.sun.tools.javac.Main -nowarn -cp "$(ls /kafka/libs/*.jar | paste -sd:)" -d classes Bench.java'

out=docs/compression-results.jsonl
: > "$out"
for fmt in $formats; do
  echo "Exporting real records from $fmt.inventory.orders"
  dc connect java -cp "/tmp/bench/classes:/kafka/libs/*" Bench export $BS "$fmt.inventory.orders" "$since" "/tmp/bench/$fmt.bin" 2>/dev/null | grep '^exported'
  for prof in $profiles; do
    IFS=: read -r pname bsize linger <<<"$prof"
    for c in $codecs; do
      IFS=: read -r codec level <<<"$c"
      for run in $(seq 1 "$runs"); do
        topic="cbench.$fmt.$pname.$codec${level/-/}.r$run"
        kt --delete --topic "$topic"; kt --delete --topic "$topic.warm"
        c0=$(broker_cpu)
        p=$(bench produce $BS "/tmp/bench/$fmt.bin" "$topic" "$codec" "$level" "$bsize" "$linger" "$repeat")
        c1=$(broker_cpu)
        n=$(python3 -c "import json,sys;print(json.loads(sys.argv[1])['records'])" "$p")
        r=$(bench consume $BS "$topic" "$n")
        python3 - "$fmt" "$pname" "$bsize" "$linger" "$codec" "$level" "$run" "$p" "$r" "$c0" "$c1" >>"$out" <<'EOF'
import json, sys
fmt, prof, bsize, linger, codec, level, run, p, r, c0, c1 = sys.argv[1:]
p, r = json.loads(p), json.loads(r)
print(json.dumps({"format": fmt, "profile": prof, "batch_size": int(bsize), "linger_ms": int(linger),
                  "codec": codec, "level": None if level == "-" else int(level), "run": int(run),
                  "produce": p, "consume": r, "broker_cpu_seconds": (int(c1) - int(c0)) / 1e6}))
EOF
        tail -1 "$out" | python3 -c "
import json,sys; d=json.load(sys.stdin); p=d['produce']; c=d['consume']
print(f\"{d['format']:20} {d['profile']:8} {d['codec']}{'' if d['level'] is None else ':'+str(d['level']):6} r{d['run']}  \"
      f\"produce {p['records']/p['seconds']/1e3:7.0f}K msg/s  cpu {p['cpu_seconds']:5.2f}s  broker {d['broker_cpu_seconds']:5.2f}s  \"
      f\"disk {p['disk_bytes']/1e6:7.1f}MB  batch {p['batch_size_avg']:7.0f}B  consume {c['records']/c['seconds']/1e3:7.0f}K msg/s  cpu {c['cpu_seconds']:5.2f}s\")"
        kt --delete --topic "$topic"; kt --delete --topic "$topic.warm"
      done
    done
  done
done
echo "Wrote $out"
