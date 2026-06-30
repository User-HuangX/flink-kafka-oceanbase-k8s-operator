#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"


echo "[1/7] 构建项目 Jar 包"
mvn -DskipTests package -f "$ROOT_DIR/pom.xml"

echo "[2/7] 切换到 Minikube Docker 环境"
eval "$(minikube docker-env)"

echo "[3/7] 预热基础镜像 + 构建本地镜像"
# 预拉取基础镜像（国内网络兜底：加速器失败则从 DaoCloud 镜像仓库直拉）
# shellcheck disable=SC2043
for base in "eclipse-temurin:21-jdk" "eclipse-temurin:21-jre"; do
  if ! docker image inspect "$base" > /dev/null 2>&1; then
    docker pull "$base" 2>/dev/null ||
      { docker pull "docker.m.daocloud.io/$base" && docker tag "docker.m.daocloud.io/$base" "$base"; } ||
      echo "  ⚠️  无法拉取 $base，构建可能失败"
  fi
done
docker build -t tcp-ingress:local "$ROOT_DIR/tcp-ingress"
docker build -t stream-processing:local "$ROOT_DIR/stream-processing"

echo "[4/7] 应用 Kubernetes 资源清单"
minikube kubectl --  apply -f "$ROOT_DIR/k8s/minikube/00-namespace.yaml"
minikube kubectl --  apply -f "$ROOT_DIR/k8s/minikube/10-kafka.yaml"
minikube kubectl --  apply -f "$ROOT_DIR/k8s/minikube/15-nacos.yaml"
minikube kubectl --  apply -f "$ROOT_DIR/k8s/minikube/16-sentinel-dashboard.yaml"
minikube kubectl --  apply -f "$ROOT_DIR/k8s/minikube/20-oceanbase.yaml"

echo "[5/7] 等待中间件就绪"
minikube kubectl --  rollout status deployment/kafka -n data-pipeline --timeout=300s
minikube kubectl --  rollout status deployment/nacos -n data-pipeline --timeout=300s
minikube kubectl --  rollout status deployment/sentinel-dashboard -n data-pipeline --timeout=300s
minikube kubectl --  wait --for=condition=Available deployment/oceanbase -n data-pipeline --timeout=1200s

echo "[6/7] 创建 Kafka 主题（8 分区）"
if ! minikube kubectl --  exec -n data-pipeline deployment/kafka -- rpk topic create remote-raw-data -p 8; then
  echo "主题 remote-raw-data 可能已存在，继续部署"
fi

echo "[7/7] 初始化数据库并部署业务服务"
minikube kubectl --  delete job oceanbase-init -n data-pipeline --ignore-not-found
minikube kubectl --  apply -f "$ROOT_DIR/k8s/minikube/30-init-db-job.yaml"
minikube kubectl --  wait --for=condition=complete job/oceanbase-init -n data-pipeline --timeout=300s
minikube kubectl --  apply -f "$ROOT_DIR/k8s/minikube/50-tcp-ingress.yaml"
minikube kubectl --  apply -f "$ROOT_DIR/k8s/minikube/60-stream-processing.yaml"

minikube kubectl --  rollout restart deployment/tcp-ingress -n data-pipeline
minikube kubectl --  rollout restart deployment/stream-processing -n data-pipeline

echo "部署完成。可执行 scripts/minikube/smoke-test.sh 验证链路。"
