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
if command -v nc >/dev/null 2>&1; then
  printf "%s\n" "$TEST_PAYLOAD" | nc "$MINIKUBE_IP" 30900
else
  exec 3<>"/dev/tcp/${MINIKUBE_IP}/30900"
  printf "%s\n" "$TEST_PAYLOAD" >&3
  exec 3>&-
fi

echo "Waiting stream-processing consume and persist"
sleep 12

echo "Querying OceanBase for inserted payload"
QUERY_RESULT="$(kubectl_cmd run mysql-client-check \
  --namespace data-pipeline \
  --image=mysql:8.4 \
  --restart=Never \
  --rm -i --command -- \
  mysql -h oceanbase -P 2881 -uroot -Nse \
  "SELECT COUNT(*) FROM test.processed_data WHERE payload LIKE '${TEST_PAYLOAD}%'" 2>/dev/null | tail -1 | tr -d '\r')"

if [[ "$QUERY_RESULT" =~ ^[1-9][0-9]*$ ]]; then
  echo "SUCCESS: payload persisted into OceanBase, count=${QUERY_RESULT}"
else
  echo "FAILED: payload not found in OceanBase"
  exit 1
fi
