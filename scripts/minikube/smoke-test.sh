#!/usr/bin/env bash
set -euo pipefail

TEST_PAYLOAD="pipeline-smoke-$(date +%s)"
MINIKUBE_IP="$(minikube ip)"

kubectl_cmd() {
  if command -v kubectl >/dev/null 2>&1; then
    kubectl "$@"
  else
    minikube kubectl -- "$@"
  fi
}

echo "Sending payload to tcp-ingress NodePort: ${TEST_PAYLOAD}"
python3 - <<'PY' "$MINIKUBE_IP" "$TEST_PAYLOAD"
import socket
import sys

host = sys.argv[1]
payload = sys.argv[2]

with socket.create_connection((host, 30900), timeout=5) as sock:
    sock.sendall((payload + "\n").encode("utf-8"))
    sock.recv(64)
PY

echo "Waiting stream-processing consume and persist"
sleep 12

echo "Querying OceanBase for inserted payload"
QUERY_RESULT="$(kubectl_cmd run mysql-client-check \
  --namespace data-pipeline \
  --image=mysql:8.4 \
  --restart=Never \
  --rm -i --command -- \
  mysql -h oceanbase -P 2881 -uroot -Nse \
  "SELECT COUNT(*) FROM test.processed_data WHERE payload LIKE '${TEST_PAYLOAD}%'" 2>/dev/null | tr -d '\r' | grep -E '^[0-9]+$' | tail -1)"

if [[ "$QUERY_RESULT" =~ ^[1-9][0-9]*$ ]]; then
  echo "SUCCESS: payload persisted into OceanBase, count=${QUERY_RESULT}"
else
  echo "FAILED: payload not found in OceanBase"
  exit 1
fi
