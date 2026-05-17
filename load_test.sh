#!/usr/bin/env bash
set -euo pipefail

TOTAL=${1:-1000}
CONCURRENCY=${2:-50}
BASE_URL=${BASE_URL:-http://localhost:8080}

tmp_codes="$(mktemp)"
trap 'rm -f "$tmp_codes"' EXIT

submit_cluster() {
  local i="$1"

  curl -s -o /dev/null \
    -w "%{http_code}\n" \
    -X PUT "$BASE_URL/clusters/training-$i" \
    -H "Content-Type: application/json" \
    -H "Idempotency-Key: training-$i-v1" \
    -d '{
      "num_controller_replicas": 1,
      "num_login_replicas": 1,
      "worker_groups": [
        {"name": "gpu-h100", "replicas": 4, "gpus_per_worker": 8}
      ],
      "has_shared_storage": true,
      "accounting_enabled": true
    }'
}

echo "Submitting $TOTAL clusters to $BASE_URL with concurrency $CONCURRENCY..."
started_at="$(date +%s)"

for i in $(seq 1 "$TOTAL"); do
  submit_cluster "$i" >> "$tmp_codes" &

  if (( i % CONCURRENCY == 0 )); then
    wait
  fi
done

wait
finished_at="$(date +%s)"
elapsed=$((finished_at - started_at))

echo
echo "HTTP status summary:"
sort "$tmp_codes" | uniq -c | sort -nr

echo
echo "Submitted $TOTAL requests in ${elapsed}s"
if (( elapsed > 0 )); then
  echo "Approx throughput: $((TOTAL / elapsed)) req/s"
fi

echo
echo "Metrics:"
if command -v jq >/dev/null 2>&1; then
  curl -s "$BASE_URL/metrics" | jq .
else
  curl -s "$BASE_URL/metrics"
  echo
fi
