#!/usr/bin/env bash
set -euo pipefail

NAMESPACE="${NAMESPACE:-data-pipeline}"

kubectl_cmd() {
  if command -v kubectl >/dev/null 2>&1; then
    kubectl "$@"
  else
    minikube kubectl -- "$@"
  fi
}

get_pod_ip() {
  local app="$1"
  kubectl_cmd get pod -n "$NAMESPACE" -l "app=${app}" -o jsonpath='{.items[0].status.podIP}'
}

check_java_opts() {
  local deploy="$1"
  local opts
  opts="$(kubectl_cmd exec -n "$NAMESPACE" "deployment/${deploy}" -- printenv JAVA_TOOL_OPTIONS || true)"
  echo "- ${deploy} JAVA_TOOL_OPTIONS: ${opts}"
  if [[ "$opts" == *"csp.sentinel.dashboard.server"* && "$opts" == *"csp.sentinel.api.port"* ]]; then
    echo "  -> Sentinel 参数已配置"
  else
    echo "  -> Sentinel 参数缺失"
    return 1
  fi
}

check_tree_endpoint() {
  local app="$1"
  local port="$2"
  local pod_ip
  pod_ip="$(get_pod_ip "$app")"
  local bytes
  bytes="$(kubectl_cmd exec -n "$NAMESPACE" deployment/sentinel-dashboard -- sh -c "wget -qO- 'http://${pod_ip}:${port}/tree?type=root' | wc -c")"
  echo "- ${app} tree 接口返回字节数: ${bytes}"
  if [[ "$bytes" -gt 20 ]]; then
    echo "  -> Sentinel 控制台可访问该客户端"
  else
    echo "  -> 返回内容异常，可能无数据"
    return 1
  fi
}

check_metric_file() {
  local deploy="$1"
  local file_prefix="$2"
  local file
  file="$(kubectl_cmd exec -n "$NAMESPACE" "deployment/${deploy}" -- sh -c "ls /root/logs/csp/${file_prefix}-metrics.log.* 2>/dev/null | head -n 1" || true)"
  if [[ -z "$file" ]]; then
    echo "- ${deploy} 未找到 Sentinel metrics 文件"
    return 1
  fi
  local size
  size="$(kubectl_cmd exec -n "$NAMESPACE" "deployment/${deploy}" -- sh -c "wc -c < '${file}'")"
  echo "- ${deploy} metrics 文件: ${file} (字节数=${size})"
  if [[ "$size" -gt 0 ]]; then
    echo "  -> 指标文件存在且非空"
  else
    echo "  -> 指标文件为空"
    return 1
  fi
}

echo "[1/4] 检查 Pod 状态"
kubectl_cmd get pods -n "$NAMESPACE" -l app=sentinel-dashboard
kubectl_cmd get pods -n "$NAMESPACE" -l app=tcp-ingress
kubectl_cmd get pods -n "$NAMESPACE" -l app=stream-processing

echo "[2/4] 检查 Sentinel JVM 参数"
check_java_opts tcp-ingress
check_java_opts stream-processing

echo "[3/4] 检查 Sentinel 控制台到客户端连通性"
check_tree_endpoint tcp-ingress 18771
check_tree_endpoint stream-processing 18772

echo "[4/4] 检查客户端 metrics 文件"
check_metric_file tcp-ingress tcp-ingress
check_metric_file stream-processing stream-processing

echo "诊断完成：Sentinel 客户端连接与指标采集链路正常。"
echo "如控制台仍无数据，请先执行 scripts/minikube/smoke-test.sh 产生新流量，再刷新 Sentinel 实时监控页面。"
