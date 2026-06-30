#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
K3S_DIR="$ROOT_DIR/k8s/k3s"
DAOCLOUD_PROXY="docker.m.daocloud.io"

log()  { echo "[$(date +%H:%M:%S)] $*"; }
warn() { echo "[$(date +%H:%M:%S)] ⚠️  $*"; }

# ============================================================
# 镜像导入工具函数
# ============================================================

k3s_import() {
  local local_image="$1"
  log "导入镜像至 k3s: $local_image"
  if docker image inspect "$local_image" >/dev/null 2>&1; then
    docker save "$local_image" | k3s ctr images import -
  else
    echo "错误：本地 Docker 中未找到镜像 $local_image"
    return 1
  fi
}

# 拉取公有镜像：先直拉，失败则从 DaoCloud 拉取并打 tag
pull_public_image() {
  local image="$1"
  if docker image inspect "$image" >/dev/null 2>&1; then
    log "镜像已存在: $image"
    return 0
  fi
  if docker pull "$image" 2>/dev/null; then
    return 0
  fi
  warn "直拉 $image 失败，尝试 DaoCloud 代理: $DAOCLOUD_PROXY/$image"
  docker pull "$DAOCLOUD_PROXY/$image" && docker tag "$DAOCLOUD_PROXY/$image" "$image"
}

# ============================================================
# 前置检查
# ============================================================

command -v docker  >/dev/null 2>&1 || { echo "请先安装 Docker";   exit 1; }
command -v kubectl >/dev/null 2>&1 || { echo "请先安装 kubectl";  exit 1; }
command -v k3s     >/dev/null 2>&1 || { echo "请先安装 k3s";      exit 1; }

# 检查 k3s 运行状态
if ! systemctl is-active --quiet k3s 2>/dev/null && ! systemctl is-active --quiet k3s-agent 2>/dev/null; then
  log "k3s 服务未检测到，尝试 k3s ctr..."
  k3s ctr images ls >/dev/null 2>&1 || { echo "k3s ctr 不可用，请确认 k3s 已正确安装并运行"; exit 1; }
fi

# ============================================================
echo
log "============================================"
log "  K3s 部署: Flink-Kafka-OceanBase Pipeline"
log "============================================"

# [1/6] 构建项目 JAR
echo
log "[1/6] 构建项目 JAR 包"
mvn -DskipTests package -f "$ROOT_DIR/pom.xml" -q

# [2/6] 预热公有镜像并导入 k3s
echo
log "[2/6] 预热公有镜像 & 导入 k3s containerd"

PUBLIC_IMAGES=(
  "redpandadata/redpanda:v24.1.7"
  "nacos/nacos-server:v2.4.2"
  "bladex/sentinel-dashboard:1.8.6"
  "oceanbase/oceanbase-ce:latest"
  "mysql:8.4"
)

for img in "${PUBLIC_IMAGES[@]}"; do
  log "处理镜像: $img"
  pull_public_image "$img" || warn "跳过 $img (可稍后手动处理)"
  k3s_import "$img" || warn "导入 $img 失败，Pod 启动时 k3s 将自行拉取"
done

BASE_IMAGES=("eclipse-temurin:21-jdk" "eclipse-temurin:21-jre")
for img in "${BASE_IMAGES[@]}"; do
  log "处理基础镜像: $img"
  if ! docker image inspect "$img" >/dev/null 2>&1; then
    docker pull "$img" 2>/dev/null \
      || { docker pull "$DAOCLOUD_PROXY/$img" && docker tag "$DAOCLOUD_PROXY/$img" "$img"; } \
      || warn "无法拉取基础镜像 $img"
  fi
done

# [3/6] 构建业务镜像并导入 k3s
echo
log "[3/6] 构建本地业务镜像 & 导入 k3s"

log "构建 tcp-ingress:local"
docker build -t tcp-ingress:local "$ROOT_DIR/tcp-ingress"
k3s_import "tcp-ingress:local"

log "构建 stream-processing:local"
docker build -t stream-processing:local "$ROOT_DIR/stream-processing"
k3s_import "stream-processing:local"

# [4/6] 部署中间件
echo
log "[4/6] 部署中间件 (Kafka / Nacos / Sentinel / OceanBase)"

kubectl apply -f "$K3S_DIR/00-namespace.yaml"
kubectl apply -f "$K3S_DIR/10-kafka.yaml"
kubectl apply -f "$K3S_DIR/15-nacos.yaml"
kubectl apply -f "$K3S_DIR/16-sentinel-dashboard.yaml"
kubectl apply -f "$K3S_DIR/20-oceanbase.yaml"

log "等待中间件就绪..."
kubectl rollout status deployment/kafka             -n data-pipeline --timeout=300s
kubectl rollout status deployment/nacos             -n data-pipeline --timeout=300s
kubectl rollout status deployment/sentinel-dashboard -n data-pipeline --timeout=300s
kubectl wait --for=condition=Available deployment/oceanbase -n data-pipeline --timeout=1200s

# [5/6] Kafka 主题 + DB 初始化
echo
log "[5/6] 创建 Kafka 主题 & 初始化数据库"

if ! kubectl exec -n data-pipeline deployment/kafka -- rpk topic create remote-raw-data -p 8 2>/dev/null; then
  log "主题 remote-raw-data 可能已存在，继续"
fi

kubectl delete job oceanbase-init -n data-pipeline --ignore-not-found 2>/dev/null
kubectl apply -f "$K3S_DIR/30-init-db-job.yaml"
kubectl wait --for=condition=complete job/oceanbase-init -n data-pipeline --timeout=300s

# [6/6] 部署业务服务
echo
log "[6/6] 部署业务服务 (tcp-ingress / stream-processing)"

kubectl apply -f "$K3S_DIR/50-tcp-ingress.yaml"
kubectl apply -f "$K3S_DIR/60-stream-processing.yaml"

kubectl rollout restart deployment/tcp-ingress       -n data-pipeline
kubectl rollout restart deployment/stream-processing  -n data-pipeline

kubectl rollout status deployment/tcp-ingress       -n data-pipeline --timeout=120s
kubectl rollout status deployment/stream-processing  -n data-pipeline --timeout=120s

echo
log "============================================"
log "  部署完成！"
log "============================================"
echo
kubectl get pods -n data-pipeline -o wide
echo
log "NodePort 列表："
kubectl get svc -n data-pipeline -o custom-columns='NAME:.metadata.name,TYPE:.spec.type,NODE-PORT:.spec.ports[*].nodePort,PORT:.spec.ports[*].port' 2>/dev/null || kubectl get svc -n data-pipeline
echo
log "下一步: 执行 scripts/k3s/smoke-test.sh 验证链路"
