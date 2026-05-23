#!/usr/bin/env bash
set -euo pipefail

TEST_PAYLOAD="pipeline-smoke-$(date +%s)"
MINIKUBE_IP="$(minikube ip)"

echo "Sending payload to tcp-ingress NodePort: ${TEST_PAYLOAD}"
printf "%s\n" "$TEST_PAYLOAD" | nc "$MINIKUBE_IP" 30900

echo "Waiting stream-processing consume and persist"
sleep 8

echo "Querying OceanBase for inserted payload"
QUERY_RESULT="$(kubectl run mysql-client-check \
  --namespace data-pipeline \
  --image=mysql:8.4 \
  --restart=Never \
  --rm -i --command -- \
  mysql -h oceanbase -P 2881 -u root -Nse \
  "SELECT COUNT(*) FROM test.processed_data WHERE payload='${TEST_PAYLOAD}'" | tr -d '\r')"

if [[ "$QUERY_RESULT" =~ ^[1-9][0-9]*$ ]]; then
  echo "SUCCESS: payload persisted into OceanBase, count=${QUERY_RESULT}"
else
  echo "FAILED: payload not found in OceanBase"
  exit 1
fi
