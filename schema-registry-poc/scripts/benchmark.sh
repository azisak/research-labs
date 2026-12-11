#!/usr/bin/env bash
# Run the format benchmark and collect the broker's on-disk size per format x codec.
#   ./scripts/benchmark.sh <since_ms> [table] [runs] [scale]
# Writes docs/benchmark-results.json.
set -euo pipefail
cd "$(dirname "$0")/.."
since=${1:?usage: benchmark.sh <since_ms> [table] [runs]}
table=${2:-orders}
runs=${3:-5}
scale=${4:-10}
kt() { docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 "$@"; }

echo "Deleting old bench.* topics"
old=$(kt --list | grep '^bench\.' || true)
for t in $old; do kt --delete --topic "$t"; done
sleep 3

echo "Running Spark benchmark (this takes a few minutes)"
out=$(./scripts/run-spark.sh benchmark_formats.py "$since" "$table" "$runs" "$scale")
echo "$out" | grep -v RESULT_JSON
json=$(echo "$out" | grep '^RESULT_JSON:' | sed 's/^RESULT_JSON://')

echo "Reading on-disk sizes from the broker"
sleep 5
topics=$(kt --list | grep '^bench\.' | paste -sd, -)
dirs=$(docker compose exec -T kafka /opt/kafka/bin/kafka-log-dirs.sh --bootstrap-server localhost:29092 \
        --describe --topic-list "$topics" | grep '^{')

python3 - "$json" "$dirs" <<'EOF'
import json, sys
res = json.loads(sys.argv[1]); dirs = json.loads(sys.argv[2])
sizes = {}
for broker in dirs["brokers"]:
    for d in broker["logDirs"]:
        for p in d["partitions"]:
            topic = p["partition"].rsplit("-", 1)[0]
            sizes[topic] = sizes.get(topic, 0) + p["size"]
for fmt, r in res["formats"].items():
    r["disk_bytes"] = {t.split(".")[2]: s for t, s in sizes.items() if t.split(".")[1] == fmt}
json.dump(res, open("docs/benchmark-results.json", "w"), indent=2)
print(f"\n{'format':<22}" + "".join(f"{c:>10}" for c in ["none", "gzip", "snappy", "lz4", "zstd"]) + "   (MB on disk)")
for fmt, r in res["formats"].items():
    print(f"{fmt:<22}" + "".join(f"{r['disk_bytes'].get(c, 0) / 1e6:>10.2f}" for c in ["none", "gzip", "snappy", "lz4", "zstd"]))
print("\nwrote docs/benchmark-results.json")
EOF
