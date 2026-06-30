#!/usr/bin/env bash
set -euo pipefail

TEST_PAYLOAD="pipeline-smoke-$(date +%s)"
K3S_NODE_IP="${1:-}"

# 自动获取 k3s 节点 IP
if [[ -z "$K3S_NODE_IP" ]]; then
  K3S_NODE_IP="$(kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}' 2>/dev/null || echo "")"
fi
if [[ -z "$K3S_NODE_IP" ]]; then
  K3S_NODE_IP="$(hostname -I 2>/dev/null | awk '{print $1}' || echo "127.0.0.1")"
fi

log() { echo "[$(date +%H:%M:%S)] $*"; }

log "向 tcp-ingress NodePort 发送测试消息：${TEST_PAYLOAD}"
log "目标节点 IP: ${K3S_NODE_IP}:30900"

python3 - <<'PY' "$K3S_NODE_IP" "$TEST_PAYLOAD"
import socket
import sys

host = sys.argv[1]
payload = sys.argv[2]

with socket.create_connection((host, 30900), timeout=5) as sock:
    sock.sendall((payload + "\n").encode("utf-8"))
    response = sock.recv(64)
    print(f"收到响应: {response.decode('utf-8', errors='replace').strip()}")
PY

log "等待 stream-processing 消费并落库 (15s)"
sleep 15

log "查询 OceanBase 中的落库结果"
QUERY_RESULT="$(kubectl run mysql-client-check \
  --namespace data-pipeline \
  --image=mysql:8.4 \
  --restart=Never \
  --rm -i --command -- \
  mysql -h oceanbase -P 2881 -uroot -Nse \
  "SELECT COUNT(*) FROM test.processed_data WHERE payload LIKE '${TEST_PAYLOAD}%'" 2>/dev/null | tr -d '\r' | grep -E '^[0-9]+$' | tail -1)"

if [[ "$QUERY_RESULT" =~ ^[1-9][0-9]*$ ]]; then
  log "成功：消息已写入 OceanBase，count=${QUERY_RESULT}"
else
  log "失败：OceanBase 中未找到测试消息"
  exit 1
fi
