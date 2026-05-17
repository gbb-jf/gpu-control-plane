#!/usr/bin/env bash
set -euo pipefail

TOTAL=${1:-500}
BASE_URL=${BASE_URL:-http://localhost:8080}

tmp_codes="$(mktemp)"
trap 'rm -f "$tmp_codes"' EXIT

for i in $(seq 1 "$TOTAL"); do
  curl -s -o /dev/null \
    -w "%{http_code}\n" \
    -X PUT "$BASE_URL/clusters/training-a" \
    -H "Content-Type: application/json" \
    -d '{
      "num_controller_replicas": 1,
      "num_login_replicas": 1,
      "worker_groups": [
        {"name": "gpu-h100", "replicas": 4, "gpus_per_worker": 8}
      ],
      "has_shared_storage": true,
      "accounting_enabled": true
    }' >> "$tmp_codes" &
done

wait

echo "HTTP status summary:"
sort "$tmp_codes" | uniq -c | sort -nr

echo
echo "Metrics:"
curl -s "$BASE_URL/metrics" | jq .
