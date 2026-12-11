#!/usr/bin/env bash
# Create (or update) every connector in ./connectors against Kafka Connect.
set -euo pipefail
cd "$(dirname "$0")/.."
CONNECT_URL=${CONNECT_URL:-http://localhost:8083}

echo "Waiting for Kafka Connect at $CONNECT_URL ..."
until curl -fs "$CONNECT_URL/connectors" >/dev/null 2>&1; do sleep 3; done

for f in connectors/*.json; do
  name=$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["name"])' "$f")
  config=$(python3 -c 'import json,sys;print(json.dumps(json.load(open(sys.argv[1]))["config"]))' "$f")
  echo "-> $name"
  curl -fsS -X PUT -H 'Content-Type: application/json' \
    --data "$config" "$CONNECT_URL/connectors/$name/config" >/dev/null
done

sleep 5
for f in connectors/*.json; do
  name=$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["name"])' "$f")
  curl -fsS "$CONNECT_URL/connectors/$name/status" |
    python3 -c 'import json,sys;s=json.load(sys.stdin);print(s["name"], s["connector"]["state"], [t["state"] for t in s["tasks"]])'
done
